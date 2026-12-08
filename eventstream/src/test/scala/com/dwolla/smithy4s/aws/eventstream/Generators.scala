package com.dwolla.smithy4s.aws.eventstream

import org.scalacheck.{Arbitrary, Gen}
import scodec.bits.ByteVector

object Generators {
  // Mixes ASCII with 2-, 3-, and 4-byte UTF-8 sequences; 40 pieces of up to 4 bytes stay under the 255-byte limit.
  private val genNamePiece: Gen[String] =
    Gen.frequency(
      4 -> Gen.alphaNumChar.map(_.toString),
      1 -> Gen.oneOf("é", "日本", "\uD83D\uDE00"),
    )
  private val genName: Gen[String] = Gen.choose(1, 40).flatMap(Gen.listOfN(_, genNamePiece)).map(_.mkString)
  private val genBytes: Gen[ByteVector] =
    Gen.choose(0, 200).flatMap(n => Gen.listOfN(n, Arbitrary.arbByte.arbitrary)).map(ByteVector(_))

  val genHeaderValue: Gen[HeaderValue] = Gen.oneOf(
    Arbitrary.arbBool.arbitrary.map(HeaderValue.BooleanValue(_)),
    Arbitrary.arbByte.arbitrary.map(HeaderValue.ByteValue(_)),
    Arbitrary.arbShort.arbitrary.map(HeaderValue.ShortValue(_)),
    Arbitrary.arbInt.arbitrary.map(HeaderValue.IntValue(_)),
    Arbitrary.arbLong.arbitrary.map(HeaderValue.LongValue(_)),
    genBytes.map(HeaderValue.BytesValue(_)),
    Gen
      .choose(0, 100)
      .flatMap(Gen.stringOfN(_, Arbitrary.arbChar.arbitrary))
      .map(s => HeaderValue.StringValue(sanitize(s))),
    Arbitrary.arbLong.arbitrary.map(HeaderValue.TimestampValue(_)),
    Gen.uuid.map(HeaderValue.UuidValue(_)),
  )

  val genHeader: Gen[Header] = for {
    name <- genName
    value <- genHeaderValue
  } yield Header(name, value)

  /** A frame well inside every limit, with at most 20 headers and a payload of up to a few hundred bytes.
    */
  val genFrame: Gen[Frame] = for {
    headers <- Gen.choose(0, 20).flatMap(Gen.listOfN(_, genHeader)).map(_.toVector)
    payload <- genBytes
  } yield Frame(headers, payload)

  // Lone surrogates are not valid UTF-8; replacing them keeps a string round-trippable.
  private def sanitize(s: String): String = new String(s.getBytes("UTF-8"), "UTF-8")
}
