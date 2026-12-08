package com.dwolla.smithy4s.aws.streaming

import cats.Id
import org.scalacheck.Prop.forAll
import smithy4s.Blob
import smithy4s.Document
import smithy4s.json.Json
import smithy4s.http.{CaseInsensitive, HttpDiscriminator, HttpResponse}

class RestJsonErrorDiscriminatorSuite extends munit.ScalaCheckSuite {
  private def response(headers: Map[String, String], body: String): HttpResponse[Blob] =
    HttpResponse(400, headers.map { case (k, v) => CaseInsensitive(k) -> Seq(v) }, Blob(body))

  private def discriminate(headers: Map[String, String], body: String): HttpDiscriminator =
    RestJsonErrorDiscriminator[Id](response(headers, body))

  test("uses X-Amzn-Errortype, stripping everything after ':'") {
    val header = "ValidationException:http://internal.amazon.com/coral/com.amazon.coral.validate/"
    assertEquals(discriminate(Map("X-Amzn-Errortype" -> header), ""), HttpDiscriminator.NameOnly("ValidationException"))
  }

  test("strips a namespace before '#'") {
    assertEquals(
      discriminate(Map("X-Amzn-Errortype" -> "aws.protocoltests.restjson#FooError"), ""),
      HttpDiscriminator.NameOnly("FooError"),
    )
  }

  test("falls back to __type in the body") {
    assertEquals(
      discriminate(Map.empty, """{"__type":"com.amazonaws.bedrock#ThrottlingException","message":"x"}"""),
      HttpDiscriminator.NameOnly("ThrottlingException"),
    )
  }

  test("falls back to code in the body") {
    assertEquals(discriminate(Map.empty, """{"code":"NotFound"}"""), HttpDiscriminator.NameOnly("NotFound"))
  }

  test("the header wins over the body") {
    assertEquals(
      discriminate(Map("X-Amzn-Errortype" -> "FromHeader"), """{"__type":"FromBody","code":"FromCode"}"""),
      HttpDiscriminator.NameOnly("FromHeader"),
    )
  }

  test("__type wins over code in the body") {
    assertEquals(
      discriminate(Map.empty, """{"__type":"FromType","code":"FromCode"}"""),
      HttpDiscriminator.NameOnly("FromType"),
    )
  }

  test("a non-JSON body gives Undetermined") {
    assertEquals(discriminate(Map.empty, "<html>503</html>"), HttpDiscriminator.Undetermined)
  }

  test("an empty body gives Undetermined") {
    assertEquals(discriminate(Map.empty, ""), HttpDiscriminator.Undetermined)
  }

  test("a JSON body that is not an object gives Undetermined") {
    assertEquals(discriminate(Map.empty, "[]"), HttpDiscriminator.Undetermined)
  }

  test("a JSON object without a type gives Undetermined") {
    assertEquals(discriminate(Map.empty, """{"message":"x"}"""), HttpDiscriminator.Undetermined)
  }

  test("the header name matches case-insensitively") {
    assertEquals(discriminate(Map("x-amzn-errortype" -> "Lower"), ""), HttpDiscriminator.NameOnly("Lower"))
  }

  test("a header that is only '#' characters gives Undetermined") {
    assertEquals(discriminate(Map("X-Amzn-Errortype" -> "##"), ""), HttpDiscriminator.Undetermined)
  }

  test("a header ending in '#' gives Undetermined") {
    assertEquals(discriminate(Map("X-Amzn-Errortype" -> "Foo#"), ""), HttpDiscriminator.Undetermined)
  }

  test("an unusable header falls through to the body") {
    assertEquals(
      discriminate(Map("X-Amzn-Errortype" -> "#"), """{"code":"FromCode"}"""),
      HttpDiscriminator.NameOnly("FromCode"),
    )
  }

  test("an empty __type falls through to code") {
    assertEquals(discriminate(Map.empty, """{"__type":"","code":"FromCode"}"""), HttpDiscriminator.NameOnly("FromCode"))
  }

  property("never throws, whatever the header or __type holds") {
    forAll { (header: String, errorType: String) =>
      val body = Document.obj("__type" -> Document.fromString(errorType))
      val bodyJson = Json.writeDocumentAsBlob(body).toUTF8String
      List(discriminate(Map("X-Amzn-Errortype" -> header), ""), discriminate(Map.empty, bodyJson))
        .forall {
          case HttpDiscriminator.NameOnly(name) => name.nonEmpty && !name.contains('#') && !name.contains(':')
          case _                                => true
        }
    }
  }
}
