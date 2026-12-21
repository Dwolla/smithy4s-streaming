package com.dwolla.smithy4s.aws.eventstream

import io.circe.{Decoder, Json}
import io.circe.parser.parse
import scodec.bits.ByteVector

import java.net.URL
import java.nio.file.{Files, Paths}
import java.util.UUID
import scala.io.Source
import scala.util.Using

/** The vendored aws-sdk-go event-stream test vectors, loaded from the test classpath.
  */
object AwsTestVectors {
  private val root = "/aws-sdk-go-eventstream"

  private val positiveNames =
    List("all_headers", "empty_message", "int32_header", "payload_no_headers", "payload_one_str_header")
  private val negativeNames = List("corrupted_header_len", "corrupted_headers", "corrupted_length", "corrupted_payload")

  /** The name, the encoded bytes, and the frame those bytes decode to.
    */
  val positive: List[(String, ByteVector, Frame)] =
    positiveNames.map(name => (name, encoded("positive", name), decodedFrame(text(s"decoded/positive/$name"))))

  /** The name, the encoded bytes, and the error message a decoder must report for them.
    */
  val negative: List[(String, ByteVector, String)] =
    negativeNames.map(name => (name, encoded("negative", name), text(s"decoded/negative/$name").trim))

  private def resource(path: String): URL =
    Option(getClass.getResource(s"$root/$path"))
      .getOrElse(throw new IllegalStateException(s"missing test resource $root/$path"))

  private def encoded(kind: String, name: String): ByteVector =
    ByteVector.view(Files.readAllBytes(Paths.get(resource(s"encoded/$kind/$name").toURI)))

  private def text(path: String): String =
    Using.resource(Source.fromURL(resource(path), "UTF-8"))(_.mkString)

  private def base64(s: String): ByteVector =
    ByteVector.fromBase64(s).getOrElse(throw new IllegalStateException(s"bad base64: $s"))

  private def fail[A](message: String, json: Json): A = throw new IllegalStateException(s"$message: $json")

  private def headerValue(tpe: Int, value: Json): HeaderValue = {
    def number[A](f: Decoder[A]): A = f.decodeJson(value).fold(e => fail(e.getMessage, value), identity)
    def string: String = number(Decoder[String])

    tpe match {
      case 0 => HeaderValue.BooleanValue(true)
      case 1 => HeaderValue.BooleanValue(false)
      case 2 => HeaderValue.ByteValue(number(Decoder[Byte]))
      case 3 => HeaderValue.ShortValue(number(Decoder[Short]))
      case 4 => HeaderValue.IntValue(number(Decoder[Int]))
      case 5 => HeaderValue.LongValue(number(Decoder[Long]))
      case 6 => HeaderValue.BytesValue(base64(string))
      case 7 => HeaderValue.StringValue(new String(base64(string).toArray, "UTF-8"))
      case 8 => HeaderValue.TimestampValue(number(Decoder[Long]))
      case 9 =>
        val bytes = base64(string)
        HeaderValue.UuidValue(new UUID(bytes.take(8).toLong(), bytes.drop(8).toLong()))
      case other => fail(s"unknown header type $other", value)
    }
  }

  private def decodedFrame(raw: String): Frame = {
    val json = parse(raw).fold(e => throw e, identity)
    val cursor = json.hcursor
    val headers = cursor.downField("headers").as[Vector[Json]].fold(throw _, identity).map { h =>
      val c = h.hcursor
      Header(
        c.get[String]("name").fold(throw _, identity),
        headerValue(
          c.get[Int]("type").fold(throw _, identity),
          c.downField("value").focus.getOrElse(fail("no value", h))
        ),
      )
    }
    val payload =
      cursor.get[Option[String]]("payload").fold(throw _, identity).filter(_.nonEmpty).fold(ByteVector.empty)(base64)
    Frame(headers, payload)
  }
}
