package com.dwolla.smithy4s.aws.streaming

import cats.effect.IO
import cats.syntax.all.*
import com.dwolla.smithy4s.aws.streaming.fixture.*
import munit.CatsEffectSuite
import org.http4s.Method
import org.typelevel.ci.*
import smithy4s.Blob
import smithy4s.http.*

class RestJsonStreamingCodecsSuite extends CatsEffectSuite {
  private val baseUri =
    HttpUri(HttpUriScheme.Https, "fixture.us-west-2.amazonaws.com", None, IndexedSeq.empty, Map.empty, None)
  private val codecs = RestJsonStreamingCodecs.make[IO](baseUri).apply(FixtureOperation.StreamThings.schema)

  private def response(status: Int, headers: Map[String, String], body: String): HttpResponse[Blob] =
    HttpResponse(status, headers.map { case (k, v) => CaseInsensitive(k) -> Seq(v) }, Blob(body))

  test("encodes the input as a POST with the label path-encoded exactly once") {
    codecs.inputEncoder(StreamThingsInput("a/b", "fast".some, "hi".some)).map { request =>
      assertEquals(request.method, Method.POST)
      assertEquals(request.uri.renderString, "https://fixture.us-west-2.amazonaws.com/things/a%2Fb")
    }
  }

  test("sets the metadata header and the JSON content type") {
    codecs.inputEncoder(StreamThingsInput("a", "fast".some, "hi".some)).map { request =>
      assertEquals(request.headers.get(ci"x-fixture-mode").map(_.head.value), "fast".some)
      assertEquals(
        request.headers.get(ci"Content-Type").map(_.head.value),
        "application/json".some
      )
    }
  }

  test("asks for an event stream response") {
    codecs.inputEncoder(StreamThingsInput("a", None, None)).map { request =>
      assertEquals(
        request.headers.get(ci"Accept").map(_.head.value),
        "application/vnd.amazon.eventstream".some
      )
    }
  }

  test("encodes the body members as JSON") {
    codecs
      .inputEncoder(StreamThingsInput("a", None, "hi".some))
      .flatMap(_.as[String])
      .map(assertEquals(_, """{"note":"hi"}"""))
  }

  test("encodes an all-empty body member set as {}") {
    codecs.inputEncoder(StreamThingsInput("a", None, None)).flatMap(_.as[String]).map(assertEquals(_, "{}"))
  }

  test("decodes a modeled error using the X-Amzn-Errortype header") {
    codecs.errorDecoder(response(404, Map("X-Amzn-Errortype" -> "NotFound"), """{"message":"gone"}""")).map {
      assertEquals(_, NotFound("gone".some): Throwable)
    }
  }

  test("decodes a non-JSON 503 as an unknown error response carrying the status code") {
    codecs.errorDecoder(response(503, Map.empty, "<html>503</html>")).attempt.map {
      case Left(UnknownErrorResponse(code, _, _)) => assertEquals(code, 503)
      case other                                  => fail(s"expected UnknownErrorResponse but got $other")
    }
  }
}
