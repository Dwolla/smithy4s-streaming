package com.dwolla.smithy4s.aws.eventstream

import EventStreamDecodingFailure.*
import HeaderValue.*
import cats.syntax.all.*
import fs2.{Pipe, Pull, RaiseThrowable, Stream}
import scodec.bits.ByteVector
import scodec.bits.crc.crc32

import java.util.UUID
import scala.annotation.tailrec

/** Decodes `application/vnd.amazon.eventstream` messages into [[Frame]]s.
  */
object EventStreamDecoder {

  /** Decodes the bytes into frames, failing the stream with an [[EventStreamDecodingFailure]] if they are not valid messages.
    *
    * The prelude is validated as soon as its 12 bytes arrive, before any of the message body is requested, and no more than
    * the declared length of one message plus one incoming chunk is ever buffered.
    *
    * A stream that ends exactly between two messages completes normally; one that ends inside a message fails with
    * [[EventStreamDecodingFailure.TruncatedStream]]. The format has no terminal message, so a caller whose protocol defines
    * a final event must check for it itself.
    */
  def pipe[F[_]: RaiseThrowable]: Pipe[F, Byte, Frame] = { in =>
    def go(rest: Stream[F, Byte], buffer: ByteVector, pending: Option[Prelude]): Pull[F, Frame, Unit] =
      pending match {
        case None if buffer.size >= Limits.PreludeBytes =>
          readPrelude(buffer) match {
            case Right(prelude) => go(rest, buffer, prelude.some)
            case Left(failure)  => Pull.raiseError[F](failure)
          }
        case Some(prelude) if buffer.size >= prelude.totalLength =>
          val (message, remaining) = buffer.splitAt(prelude.totalLength)
          readFrame(message, prelude) match {
            case Right(frame)  => Pull.output1(frame) >> go(rest, remaining, none)
            case Left(failure) => Pull.raiseError[F](failure)
          }
        case _ =>
          rest.pull.uncons.flatMap {
            case Some((chunk, tail))    => go(tail, buffer ++ chunk.toByteVector, pending)
            case None if buffer.isEmpty => Pull.done
            case None                   => Pull.raiseError[F](new TruncatedStream(buffer.size))
          }
      }

    go(in, ByteVector.empty, none).stream
  }

  private final case class Prelude(totalLength: Long, headersLength: Long)

  private def checksum(bytes: ByteVector): Long = crc32(bytes.bits).bytes.toLong(signed = false)

  private def readPrelude(buffer: ByteVector): Either[EventStreamDecodingFailure, Prelude] = {
    val lengths = buffer.take(8)
    val expected = buffer.slice(8, Limits.PreludeBytes.toLong).toLong(signed = false)
    val actual = checksum(lengths)
    val total = lengths.take(4).toLong(signed = false)
    val headers = lengths.drop(4).toLong(signed = false)

    for {
      _ <- Either.cond(expected == actual, (), new PreludeChecksumMismatch(expected, actual))
      _ <- Either.cond(total >= Limits.MinMessageBytes, (), new InvalidTotalLength(total))
      _ <- Either.cond(total <= Limits.MaxMessageBytes, (), new InvalidTotalLength(total))
      _ <- Either.cond(headers <= Limits.MaxHeadersBytes, (), new InvalidHeadersLength(headers))
      _ <- Either.cond(headers <= total - Limits.MinMessageBytes, (), new InvalidHeadersLength(headers))
    } yield Prelude(total, headers)
  }

  private def readFrame(message: ByteVector, prelude: Prelude): Either[EventStreamDecodingFailure, Frame] = {
    val (beforeMessageCrc, trailer) = message.splitAt(prelude.totalLength - Limits.TrailerBytes)
    val expected = trailer.toLong(signed = false)
    val actual = checksum(beforeMessageCrc)
    val headersEnd = Limits.PreludeBytes + prelude.headersLength

    for {
      _ <- Either.cond(expected == actual, (), new MessageChecksumMismatch(expected, actual))
      headers <- readHeaders(beforeMessageCrc.slice(Limits.PreludeBytes.toLong, headersEnd))
    } yield Frame(headers, beforeMessageCrc.drop(headersEnd))
  }

  private def readHeaders(block: ByteVector): Either[EventStreamDecodingFailure, Vector[Header]] = {
    @tailrec
    def loop(remaining: ByteVector, acc: Vector[Header]): Either[EventStreamDecodingFailure, Vector[Header]] =
      if (remaining.isEmpty) acc.asRight
      else
        readHeader(remaining) match {
          case Right((header, rest)) => loop(rest, acc :+ header)
          case Left(failure)         => failure.asLeft
        }

    loop(block, Vector.empty)
  }

  private def malformed(reason: String): Either[EventStreamDecodingFailure, Nothing] = new MalformedHeaders(
    reason
  ).asLeft

  private def readHeader(bytes: ByteVector): Either[EventStreamDecodingFailure, (Header, ByteVector)] = {
    def take(from: ByteVector, n: Long, what: String): Either[EventStreamDecodingFailure, (ByteVector, ByteVector)] =
      if (from.size >= n) from.splitAt(n).asRight
      else malformed(s"$what runs past the end of the headers block")

    def fixed(from: ByteVector, n: Long, what: String)(f: ByteVector => HeaderValue) =
      take(from, n, what).map { case (data, rest) => (f(data), rest) }

    def lengthPrefixed(from: ByteVector, what: String)
                      (f: ByteVector => Either[EventStreamDecodingFailure, HeaderValue]) =
      for {
        lengthAndRest <- take(from, 2, s"$what length")
        (length, afterLength) = lengthAndRest
        dataAndRest <- take(afterLength, length.toLong(signed = false), what)
        (data, rest) = dataAndRest
        value <- f(data)
      } yield (value, rest)

    def utf8(data: ByteVector, what: String) =
      data.decodeUtf8.leftMap(_ => new MalformedHeaders(s"$what is not valid UTF-8"))

    for {
      nameLengthAndRest <- take(bytes, 1, "header name length")
      (nameLength, afterNameLength) = nameLengthAndRest
      nameAndRest <- take(afterNameLength, nameLength.toLong(signed = false), "header name")
      (nameBytes, afterName) = nameAndRest
      name <- utf8(nameBytes, "header name")
      typeAndRest <- take(afterName, 1, s"type of header '$name'")
      (typeBytes, afterType) = typeAndRest
      typeByte = typeBytes.toInt(signed = false)
      valueAndRest <- typeByte match {
        case 0 => (BooleanValue(true), afterType).asRight
        case 1 => (BooleanValue(false), afterType).asRight
        case 2 => fixed(afterType, 1, s"value of header '$name'")(d => ByteValue(d.toByte()))
        case 3 => fixed(afterType, 2, s"value of header '$name'")(d => ShortValue(d.toShort()))
        case 4 => fixed(afterType, 4, s"value of header '$name'")(d => IntValue(d.toInt()))
        case 5 => fixed(afterType, 8, s"value of header '$name'")(d => LongValue(d.toLong()))
        case 6 => lengthPrefixed(afterType, s"value of header '$name'")(d => BytesValue(d).asRight)
        case 7 =>
          lengthPrefixed(afterType, s"value of header '$name'")(d =>
            utf8(d, s"value of header '$name'").map(StringValue(_))
          )
        case 8 => fixed(afterType, 8, s"value of header '$name'")(d => TimestampValue(d.toLong()))
        case 9 =>
          fixed(afterType, 16, s"value of header '$name'")(d =>
            UuidValue(new UUID(d.take(8).toLong(), d.drop(8).toLong()))
          )
        case other => new UnknownHeaderType(other).asLeft
      }
      (value, rest) = valueAndRest
    } yield (Header(name, value), rest)
  }
}
