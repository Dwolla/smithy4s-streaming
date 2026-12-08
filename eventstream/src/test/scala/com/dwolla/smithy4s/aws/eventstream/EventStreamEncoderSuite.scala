package com.dwolla.smithy4s.aws.eventstream

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import scodec.bits.ByteVector

class EventStreamEncoderSuite extends ScalaCheckSuite {
  test("encodes every AWS positive vector byte-for-byte") {
    AwsTestVectors.positive.foreach { case (name, bytes, frame) =>
      assertEquals(EventStreamEncoder.encode(frame), Right(bytes), name)
    }
  }

  test("rejects a header name over 255 bytes") {
    val frame = Frame(Vector(Header("a" * 256, HeaderValue.BooleanValue(true))), ByteVector.empty)
    assert(
      clue(EventStreamEncoder.encode(frame)).left.exists(_.isInstanceOf[EventStreamEncodingFailure.HeaderNameTooLong])
    )
  }

  test("accepts a header name of exactly 255 bytes") {
    val frame = Frame(Vector(Header("a" * 255, HeaderValue.BooleanValue(true))), ByteVector.empty)
    assert(EventStreamEncoder.encode(frame).isRight)
  }

  test("rejects a string value over 32767 bytes") {
    val frame = Frame(Vector(Header("h", HeaderValue.StringValue("a" * 32768))), ByteVector.empty)
    assert(
      clue(EventStreamEncoder.encode(frame)).left.exists(_.isInstanceOf[EventStreamEncodingFailure.HeaderValueTooLong])
    )
  }

  test("rejects a bytes value over 32767 bytes") {
    val frame = Frame(Vector(Header("h", HeaderValue.BytesValue(ByteVector.fill(32768)(0)))), ByteVector.empty)
    assert(
      clue(EventStreamEncoder.encode(frame)).left.exists(_.isInstanceOf[EventStreamEncodingFailure.HeaderValueTooLong])
    )
  }

  test("measures a string value in UTF-8 bytes, not characters") {
    val frame = Frame(Vector(Header("h", HeaderValue.StringValue("é" * 16384))), ByteVector.empty)
    assert(
      clue(EventStreamEncoder.encode(frame)).left.exists(_.isInstanceOf[EventStreamEncodingFailure.HeaderValueTooLong])
    )
  }

  private val genLoneSurrogate: Gen[Char] = Gen.oneOf(Gen.choose('\uD800', '\uDBFF'), Gen.choose('\uDC00', '\uDFFF'))

  // A lone surrogate is never followed by a low surrogate (for a high one) or preceded by a high one (for a low one),
  // so surrounding it with ASCII keeps it unpaired.
  private val genStringWithLoneSurrogate: Gen[String] =
    for {
      before <- Gen.alphaNumStr
      surrogate <- genLoneSurrogate
      after <- Gen.alphaNumStr
    } yield s"$before$surrogate$after"

  property("rejects a header name containing an unpaired surrogate, naming the header") {
    forAll(genStringWithLoneSurrogate) { name =>
      val frame = Frame(Vector(Header(name, HeaderValue.BooleanValue(true))), ByteVector.empty)
      EventStreamEncoder.encode(frame) match {
        case Left(e: EventStreamEncodingFailure.HeaderNameUnpairedSurrogate) => assertEquals(e.name, name)
        case other => fail(s"expected HeaderNameUnpairedSurrogate but got $other")
      }
    }
  }

  property("rejects a string value containing an unpaired surrogate, naming the header") {
    forAll(genStringWithLoneSurrogate) { value =>
      val frame = Frame(Vector(Header("h", HeaderValue.StringValue(value))), ByteVector.empty)
      EventStreamEncoder.encode(frame) match {
        case Left(e: EventStreamEncodingFailure.HeaderValueUnpairedSurrogate) => assertEquals(e.name, "h")
        case other => fail(s"expected HeaderValueUnpairedSurrogate but got $other")
      }
    }
  }

  test("rejects an unpaired high surrogate in a header name and in a string value") {
    val name = Frame(Vector(Header("\uD800", HeaderValue.BooleanValue(true))), ByteVector.empty)
    val value = Frame(Vector(Header("h", HeaderValue.StringValue("a\uD800b"))), ByteVector.empty)
    assertEquals(
      EventStreamEncoder.encode(name).left.map(_.getMessage),
      Left("header name '\\uD800' contains an unpaired surrogate, so it has no UTF-8 encoding"),
    )
    assertEquals(
      EventStreamEncoder.encode(value).left.map(_.getMessage),
      Left("string value of header 'h' contains an unpaired surrogate, so it has no UTF-8 encoding"),
    )
    assert(
      clue(EventStreamEncoder.encode(name)).left
        .exists(_.isInstanceOf[EventStreamEncodingFailure.HeaderNameUnpairedSurrogate])
    )
    assert(
      clue(EventStreamEncoder.encode(value)).left
        .exists(_.isInstanceOf[EventStreamEncodingFailure.HeaderValueUnpairedSurrogate])
    )
  }

  test("accepts a correctly paired surrogate (a supplementary character)") {
    val frame = Frame(Vector(Header("\uD83D\uDE00", HeaderValue.StringValue("\uD83D\uDE00"))), ByteVector.empty)
    assert(EventStreamEncoder.encode(frame).isRight)
  }

  test("rejects headers over 131072 bytes") {
    val header = Header("h", HeaderValue.BytesValue(ByteVector.fill(32767)(0)))
    val frame = Frame(Vector.fill(5)(header), ByteVector.empty)
    assert(
      clue(EventStreamEncoder.encode(frame)).left.exists(_.isInstanceOf[EventStreamEncodingFailure.HeadersTooLarge])
    )
  }

  test("reports a header name's length in UTF-8 bytes") {
    val frame = Frame(Vector(Header("é" * 128, HeaderValue.BooleanValue(true))), ByteVector.empty)
    val message = EventStreamEncoder.encode(frame).left.map(_.getMessage)
    assertEquals(message, Left("header name is 256 bytes, over the limit of 255"))
  }

  test("accepts a string or bytes value of exactly 32767 bytes") {
    val string = Frame(Vector(Header("h", HeaderValue.StringValue("a" * 32767))), ByteVector.empty)
    val bytes = Frame(Vector(Header("h", HeaderValue.BytesValue(ByteVector.fill(32767)(0)))), ByteVector.empty)
    assert(clue(EventStreamEncoder.encode(string)).isRight)
    assert(clue(EventStreamEncoder.encode(bytes)).isRight)
  }

  test("accepts headers of exactly 131072 bytes") {
    // Each header costs 5 bytes (name length, one-character name, type, value length) plus its value.
    def header(valueBytes: Int) = Header("h", HeaderValue.BytesValue(ByteVector.fill(valueBytes.toLong)(0)))
    val frame = Frame(Vector.fill(3)(header(32767)) :+ header(32751), ByteVector.empty)
    val encoded = EventStreamEncoder.encode(frame).fold(throw _, identity)
    assertEquals(encoded.drop(4).take(4).toInt(), 131072)
  }

  test("rejects a payload over 16777216 bytes") {
    val frame = Frame(Vector.empty, ByteVector.fill(16777217)(0))
    assert(
      clue(EventStreamEncoder.encode(frame)).left.exists(_.isInstanceOf[EventStreamEncodingFailure.PayloadTooLarge])
    )
  }

  test("accepts a payload of exactly 16777216 bytes") {
    val frame = Frame(Vector.empty, ByteVector.fill(16777216)(0))
    assert(EventStreamEncoder.encode(frame).isRight)
  }

  property("an encoded frame states its own total and headers lengths") {
    org.scalacheck.Prop.forAll(Generators.genFrame) { frame =>
      val bytes = EventStreamEncoder.encode(frame).fold(throw _, identity)
      assertEquals(bytes.take(4).toInt(), bytes.size.toInt)
      assertEquals(bytes.drop(4).take(4).toInt(), bytes.size.toInt - 16 - frame.payload.size.toInt)
    }
  }

  test("pipe emits the encoded bytes of each frame in order") {
    val frames = AwsTestVectors.positive.map(_._3)
    val expected = AwsTestVectors.positive.map(_._2).foldLeft(ByteVector.empty)(_ ++ _)
    val out = fs2.Stream.emits(frames).through(EventStreamEncoder.pipe[fs2.Fallible]).compile.to(ByteVector)
    assertEquals(out, Right(expected))
  }

  test("pipe raises an encoding failure") {
    val frame = Frame(Vector.empty, ByteVector.fill(16777217)(0))
    val out = fs2.Stream.emit(frame).through(EventStreamEncoder.pipe[fs2.Fallible]).compile.toVector
    assert(clue(out).left.exists(_.isInstanceOf[EventStreamEncodingFailure.PayloadTooLarge]))
  }
}
