package com.dwolla.smithy4s.aws.eventstream

import EventStreamEncodingFailure.*
import HeaderValue.*
import cats.syntax.all.*
import fs2.{Chunk, Pipe, RaiseThrowable, Stream}
import scodec.bits.ByteVector
import scodec.bits.crc.crc32

import java.nio.CharBuffer
import java.nio.charset.{CharacterCodingException, CodingErrorAction, StandardCharsets}

/** Encodes [[Frame]]s as `application/vnd.amazon.eventstream` messages. Header names and string values are encoded
  * as UTF-8, so one that contains an unpaired UTF-16 surrogate is rejected rather than silently altered.
  */
object EventStreamEncoder {

  /** Encodes one frame, or reports the limit it exceeds or the header name or string value that contains an unpaired
    * UTF-16 surrogate and so has no UTF-8 encoding.
    */
  def encode(frame: Frame): Either[EventStreamEncodingFailure, ByteVector] =
    for {
      headerBlocks <- frame.headers.traverse(encodeHeader)
      headers = headerBlocks.foldLeft(ByteVector.empty)(_ ++ _)
      _ <- Either.cond(headers.size <= Limits.MaxHeadersBytes, (), new HeadersTooLarge(headers.size))
      _ <- Either.cond(frame.payload.size <= Limits.MaxPayloadBytes, (), new PayloadTooLarge(frame.payload.size))
    } yield {
      val totalLength = Limits.MinMessageBytes + headers.size.toInt + frame.payload.size.toInt
      val prelude = ByteVector.fromInt(totalLength) ++ ByteVector.fromInt(headers.size.toInt)
      val beforeMessageCrc = prelude ++ checksum(prelude) ++ headers ++ frame.payload
      beforeMessageCrc ++ checksum(beforeMessageCrc)
    }

  /** Encodes each frame in turn, failing the stream with the [[EventStreamEncodingFailure]] if one can't be encoded.
    */
  def pipe[F[_]: RaiseThrowable]: Pipe[F, Frame, Byte] =
    _.flatMap(frame => Stream.fromEither[F](encode(frame)).flatMap(bytes => Stream.chunk(Chunk.byteVector(bytes))))

  private def checksum(bytes: ByteVector): ByteVector = crc32(bytes.bits).bytes

  /** `String.getBytes` silently turns an unpaired surrogate into `?`; reporting it instead keeps a header from
    * changing in transit.
    */
  private def utf8(s: String): Either[CharacterCodingException, ByteVector] =
    Either.catchOnly[CharacterCodingException](
      ByteVector.view(
        StandardCharsets.UTF_8
          .newEncoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .encode(CharBuffer.wrap(s))
      )
    )

  private def encodeHeader(header: Header): Either[EventStreamEncodingFailure, ByteVector] = {
    val name = utf8(header.name).leftMap(_ => new HeaderNameUnpairedSurrogate(header.name))

    def lengthPrefixed(wireType: Int, data: ByteVector) =
      Either.cond(
        data.size <= Limits.MaxHeaderValueBytes,
        ByteVector.fromByte(wireType.toByte) ++ ByteVector.fromShort(data.size.toShort) ++ data,
        new HeaderValueTooLong(header.name, data.size),
      )

    val value: Either[EventStreamEncodingFailure, ByteVector] = header.value match {
      case BooleanValue(true)  => ByteVector(0).asRight
      case BooleanValue(false) => ByteVector(1).asRight
      case ByteValue(b)        => (ByteVector(2) ++ ByteVector.fromByte(b)).asRight
      case ShortValue(s)       => (ByteVector(3) ++ ByteVector.fromShort(s)).asRight
      case IntValue(i)         => (ByteVector(4) ++ ByteVector.fromInt(i)).asRight
      case LongValue(l)        => (ByteVector(5) ++ ByteVector.fromLong(l)).asRight
      case BytesValue(bytes)   => lengthPrefixed(6, bytes)
      case StringValue(s)      =>
        utf8(s).leftMap(_ => new HeaderValueUnpairedSurrogate(header.name)).flatMap(lengthPrefixed(7, _))
      case TimestampValue(millis) => (ByteVector(8) ++ ByteVector.fromLong(millis)).asRight
      case UuidValue(uuid)        =>
        (ByteVector(9) ++ ByteVector.fromLong(uuid.getMostSignificantBits) ++ ByteVector.fromLong(
          uuid.getLeastSignificantBits
        )).asRight
    }

    for {
      name <- name
      _ <- Either.cond(name.size <= Limits.MaxHeaderNameBytes, (), new HeaderNameTooLong(header.name))
      v <- value
    } yield ByteVector.fromByte(name.size.toByte) ++ name ++ v
  }
}
