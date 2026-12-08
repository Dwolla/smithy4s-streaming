package com.dwolla.smithy4s.aws.eventstream

import EventStreamDecodingFailure.*
import fs2.{Chunk, Fallible, Stream}
import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Prop}
import org.scalacheck.Prop.forAll
import scodec.bits.ByteVector
import scodec.bits.crc.crc32

class EventStreamDecoderSuite extends ScalaCheckSuite {
  private def encode(frame: Frame): ByteVector = EventStreamEncoder.encode(frame).fold(throw _, identity)

  private def decode(bytes: ByteVector): Either[Throwable, List[Frame]] =
    Stream.chunk(Chunk.byteVector(bytes)).through(EventStreamDecoder.pipe[Fallible]).compile.toList

  private def decodeChunked(bytes: ByteVector, sizes: List[Int]): Either[Throwable, List[Frame]] = {
    val cycle = if (sizes.isEmpty) List(bytes.size.toInt.max(1)) else sizes
    val chunks = List.unfold((bytes, LazyList.continually(cycle).flatten)) { case (rest, sizes) =>
      Option.when(rest.nonEmpty) {
        val (chunk, remaining) = rest.splitAt(sizes.head.toLong.max(1L))
        (chunk, (remaining, sizes.tail))
      }
    }
    Stream
      .emits(chunks)
      .flatMap(c => Stream.chunk(Chunk.byteVector(c)))
      .through(EventStreamDecoder.pipe[Fallible])
      .compile
      .toList
  }

  private def checksum(bytes: ByteVector): ByteVector = crc32(bytes.bits).bytes

  private def prelude(total: Int, headers: Int): ByteVector = {
    val lengths = ByteVector.fromInt(total) ++ ByteVector.fromInt(headers)
    lengths ++ checksum(lengths)
  }

  /** A message with correct CRCs around arbitrary header bytes, so tests can reach the header parser.
    */
  private def messageWithRawHeaders(headers: ByteVector): ByteVector = {
    val beforeMessageCrc = prelude(16 + headers.size.toInt, headers.size.toInt) ++ headers
    beforeMessageCrc ++ checksum(beforeMessageCrc)
  }

  test("decodes every AWS positive vector") {
    AwsTestVectors.positive.foreach { case (name, bytes, frame) =>
      assertEquals(decode(bytes), Right(List(frame)), name)
    }
  }

  test("every AWS negative vector fails with its expected message") {
    AwsTestVectors.negative.foreach { case (name, bytes, expected) =>
      val result = decode(bytes)
      assert(clue(result).left.exists(_.getMessage.startsWith(expected)), name)
    }
  }

  property("round-trips arbitrary frames") {
    forAll(Gen.listOf(Generators.genFrame)) { frames =>
      decode(frames.map(encode).foldLeft(ByteVector.empty)(_ ++ _)) == Right(frames)
    }
  }

  property("is independent of chunking") {
    forAll(Gen.listOf(Generators.genFrame), Gen.listOf(Gen.choose(1, 64))) { (frames, sizes) =>
      val bytes = frames.map(encode).foldLeft(ByteVector.empty)(_ ++ _)
      decodeChunked(bytes, sizes) == Right(frames) && decodeChunked(bytes, List(1)) == Right(frames)
    }
  }

  property("detects corruption at every byte position") {
    forAll(Generators.genFrame) { frame =>
      val bytes = encode(frame)
      (0 until bytes.size.toInt).forall { i =>
        val corrupted = bytes.update(i.toLong, (bytes(i.toLong) ^ 1).toByte)
        decode(corrupted) match {
          case Left(_: PreludeChecksumMismatch) => i < 12
          case Left(_: MessageChecksumMismatch) => i >= 12
          case _                                => false
        }
      }
    }
  }

  property("a body ending on a frame boundary completes normally") {
    forAll(Generators.genFrame, Generators.genFrame) { (first, second) =>
      decode(encode(first) ++ encode(second)) == Right(List(first, second))
    }
  }

  test("an empty body completes normally with no frames") {
    assertEquals(decode(ByteVector.empty), Right(Nil))
  }

  property("a body cut mid-frame raises TruncatedStream") {
    forAll(Generators.genFrame, Generators.genFrame) { (first, second) =>
      val secondBytes = encode(second)
      Prop.forAll(Gen.choose(1, secondBytes.size.toInt - 1)) { cut =>
        decode(encode(first) ++ secondBytes.take(cut.toLong)) match {
          case Left(e: TruncatedStream) => e.bytesBuffered == cut.toLong
          case _                        => false
        }
      }
    }
  }

  test("rejects a prelude declaring headers > 128 KiB with a valid prelude CRC, without buffering the body") {
    val headersLength = Limits.MaxHeadersBytes + 1
    val body = Stream.chunk(Chunk.byteVector(prelude(Limits.MaxMessageBytes, headersLength))) ++
      Stream.raiseError[Fallible](new IllegalStateException("pulled bytes past the prelude"))
    val result = body.through(EventStreamDecoder.pipe[Fallible]).compile.toList
    result match {
      case Left(e: InvalidHeadersLength) =>
        assertEquals(e.length, headersLength.toLong)
        assertEquals(e.getMessage, s"invalid headers length: $headersLength")
      case other => fail(s"expected InvalidHeadersLength, got $other")
    }
  }

  test("rejects headers longer than the message leaves room for") {
    val result = decode(prelude(20, 5))
    assert(clue(result).left.exists {
      case _: InvalidHeadersLength => true
      case _                       => false
    })
  }

  test("rejects total length > max with a valid prelude CRC") {
    val total = Limits.MaxMessageBytes + 1
    decode(prelude(total, 0)) match {
      case Left(e: InvalidTotalLength) =>
        assertEquals(e.length, total.toLong)
        assertEquals(e.getMessage, s"invalid total length: $total")
      case other => fail(s"expected InvalidTotalLength, got $other")
    }
  }

  test("rejects total length < 16 with a valid prelude CRC") {
    assert(clue(decode(prelude(15, 0))).left.exists {
      case e: InvalidTotalLength => e.length == 15L
      case _                     => false
    })
  }

  test("rejects header type byte 10 with UnknownHeaderType(10)") {
    val headers = ByteVector.fromByte(1) ++ ByteVector("h".getBytes("UTF-8")) ++ ByteVector.fromByte(10)
    decode(messageWithRawHeaders(headers)) match {
      case Left(e: UnknownHeaderType) => assertEquals(e.typeByte, 10)
      case other                      => fail(s"expected UnknownHeaderType, got $other")
    }
  }

  test("rejects a header whose value runs past the headers block") {
    val headers =
      ByteVector.fromByte(1) ++ ByteVector("h".getBytes("UTF-8")) ++ ByteVector.fromByte(4) ++ ByteVector.fromShort(1)
    assert(clue(decode(messageWithRawHeaders(headers))).left.exists(_.isInstanceOf[MalformedHeaders]))
  }

  test("rejects a header name that is not UTF-8") {
    val headers = ByteVector.fromByte(1) ++ ByteVector(0xff) ++ ByteVector.fromByte(0)
    assert(clue(decode(messageWithRawHeaders(headers))).left.exists(_.isInstanceOf[MalformedHeaders]))
  }

  test("checksum failure messages start with the AWS wording") {
    assert(new PreludeChecksumMismatch(1L, 2L).getMessage.startsWith("Prelude checksum mismatch"))
    assert(new MessageChecksumMismatch(1L, 2L).getMessage.startsWith("Message checksum mismatch"))
  }
}
