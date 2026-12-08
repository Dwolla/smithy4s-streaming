package com.dwolla.smithy4s.aws.streaming

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.dwolla.smithy4s.aws.eventstream.HeaderValue.StringValue
import com.dwolla.smithy4s.aws.eventstream.{Frame, Header}
import com.amazonaws.bedrockruntime.BedrockRuntime
import com.dwolla.smithy4s.streaming.StreamingError.*
import com.dwolla.smithy4s.aws.streaming.fixture.*
import fs2.{Chunk, Stream}
import munit.CatsEffectSuite
import org.http4s.client.Client
import org.http4s.headers.`Content-Type`
import org.http4s.syntax.literals.*
import org.http4s.{Headers, MediaType, Status}
import scodec.bits.ByteVector
import org.typelevel.ci.*
import smithy4s.{Endpoint, Hints, Timestamp}
import smithy4s.aws.{AwsCredentials, AwsEnvironment, AwsRegion}

class AwsStreamingClientSuite extends CatsEffectSuite {
  private val eventStreamHeaders =
    Headers(`Content-Type`(mediaType"application/vnd.amazon.eventstream"), "x-request-id" -> "r1")

  private val staticCredentials: IO[AwsCredentials] =
    AwsCredentials.Default("AKIDEXAMPLE", "secret", "token".some).pure[IO]

  private def environment(
                           server: FakeEventStreamServer,
                           region: String = "us-west-2",
                           credentials: IO[AwsCredentials] = staticCredentials,
  ): AwsEnvironment[IO] =
    AwsEnvironment
      .make[IO](Client.fromHttpApp(server.httpApp), AwsRegion(region).pure[IO], credentials, Timestamp(0, 0).pure[IO])

  private def thingCreated(id: String): Frame =
    Frame(
      Vector(Header(":message-type", StringValue("event")), Header(":event-type", StringValue("thingCreated"))),
      ByteVector.view(s"""{"id":"$id","size":3}""".getBytes("UTF-8")),
    )

  private def eventServer(frames: Frame*): IO[FakeEventStreamServer] =
    FakeEventStreamServer.app(Status.Ok, eventStreamHeaders, Stream.emits(frames), IO.unit)

  private def idleServer: IO[FakeEventStreamServer] = eventServer()

  private def failure[A](result: IO[A]): IO[Throwable] =
    result.attempt.map(_.left.getOrElse(fail("expected a failure")))

  test("streamed operations stream through the algebra") {
    for {
      server <- eventServer(thingCreated("a"), thingCreated("b"))
      events <- AwsStreamingClient(Fixture, environment(server)).flatMap(_.streamThings("t1", note = "hi".some)).use {
        response =>
          response.events.compile.toList.map(events => (response.output.requestId, events))
      }
    } yield assertEquals(
      events,
      (
        "r1".some,
        List(
          ThingEvents.ThingCreatedCase(ThingCreated("a".some, 3.some)),
          ThingEvents.ThingCreatedCase(ThingCreated("b".some, 3.some)),
        ),
      ),
    )
  }

  test("requests go to the service's regional endpoint") {
    for {
      server <- eventServer()
      _ <- AwsStreamingClient(Fixture, environment(server)).flatMap(_.streamThings("t1")).use(_.events.compile.drain)
      request <- server.lastRequest
    } yield assertEquals(request.flatMap(_.uri.host).map(_.value), "fixture.us-west-2.amazonaws.com".some)
  }

  test("unary operations delegate to the stock AwsClient") {
    for {
      server <- FakeEventStreamServer.bytes(
        Status.Ok,
        Headers(`Content-Type`(MediaType.application.json)),
        Stream.chunk(Chunk.array("""{"name":"widget"}""".getBytes("UTF-8"))),
        IO.unit,
      )
      result <- AwsStreamingClient(Fixture, environment(server)).flatMap(_.getThing("t1")).use { response =>
        (response.events: Stream[IO, Any]).compile.toList.map(_.isEmpty).map(noEvents => (response.output, noEvents))
      }
    } yield assertEquals(result, (GetThingOutput("widget".some), true))
  }

  test("a streaming-blob output fails at call time") {
    for {
      server <- idleServer
      error <- failure(AwsStreamingClient(Fixture, environment(server)).flatMap(_.downloadThing("t1")).use(IO.pure))
    } yield error match {
      case unsupported: UnsupportedOperation =>
        assertEquals(unsupported.operation, FixtureOperation.DownloadThing.id)
        assertEquals(unsupported.reason, "streaming blob output")
      case other => fail(s"expected UnsupportedOperation but got $other")
    }
  }

  test("event-stream input fails at call time") {
    for {
      server <- idleServer
      error <- failure(AwsStreamingClient(Fixture, environment(server)).flatMap(_.uploadThings()).use(IO.pure))
    } yield error match {
      case unsupported: UnsupportedOperation =>
        assertEquals(unsupported.operation, FixtureOperation.UploadThings.id)
        assertEquals(unsupported.reason, "event-stream input")
      case other => fail(s"expected UnsupportedOperation but got $other")
    }
  }

  test("construction rejects list-valued headers and unsupported event traits, reporting every problem") {
    for {
      server <- idleServer
      error <- failure(AwsStreamingClient(UnsupportedFeatures, environment(server)).use(IO.pure))
    } yield error match {
      case unsupported: UnsupportedModel =>
        val problems = unsupported.problems.toChain.toList
        assertEquals(problems.length, 4, problems.toString)
        List("StreamWithListHeader", "StreamWithEventHeader", "StreamWithEventPayload").foreach { operation =>
          assert(problems.exists(_.contains(operation)), s"no problem names $operation in $problems")
        }
        assert(
          problems.forall(problem =>
            List("StreamWithListHeader", "StreamWithEventHeader", "StreamWithEventPayload").exists(problem.contains)
          ),
          problems.toString
        )
      case other => fail(s"expected UnsupportedModel but got $other")
    }
  }

  test("construction rejects a service that isn't restJson1") {
    for {
      server <- idleServer
      error <- failure(AwsStreamingClient(JsonFixture, environment(server)).use(IO.pure))
    } yield error match {
      case unsupported: UnsupportedModel =>
        assert(unsupported.problems.toChain.toList.exists(_.contains("restJson1")), unsupported.getMessage)
      case other => fail(s"expected UnsupportedModel but got $other")
    }
  }

  test("construction rejects a service without the sigv4 trait") {
    for {
      server <- idleServer
      error <- failure(AwsStreamingClient(UnsignedFixture, environment(server)).use(IO.pure))
    } yield error match {
      case unsupported: UnsupportedModel =>
        assert(unsupported.problems.toChain.toList.exists(_.contains("sigv4")), unsupported.getMessage)
      case other => fail(s"expected UnsupportedModel but got $other")
    }
  }

  test("a region the signing library doesn't list is signed for and addressed") {
    for {
      server <- eventServer()
      _ <- AwsStreamingClient(Fixture, environment(server, region = "ca-west-1"))
        .flatMap(_.streamThings("t1"))
        .use(_.events.compile.drain)
      request <- server.lastRequest.map(_.getOrElse(fail("no request")))
    } yield {
      assertEquals(request.uri.host.map(_.value), "fixture.ca-west-1.amazonaws.com".some)
      val authorization =
        request.headers.get(ci"Authorization").map(_.head.value).getOrElse(fail("no Authorization header"))
      assert(authorization.contains("/ca-west-1/fixture/aws4_request"), authorization)
    }
  }

  test("requests are signed at the environment's timestamp") {
    for {
      server <- eventServer()
      _ <- AwsStreamingClient(Fixture, environment(server)).flatMap(_.streamThings("t1")).use(_.events.compile.drain)
      request <- server.lastRequest.map(_.getOrElse(fail("no request")))
    } yield {
      assertEquals(request.headers.get(ci"X-Amz-Date").map(_.head.value), "19700101T000000Z".some)
      val authorization =
        request.headers.get(ci"Authorization").map(_.head.value).getOrElse(fail("no Authorization header"))
      assert(authorization.contains("/19700101/us-west-2/fixture/aws4_request"), authorization)
    }
  }

  test("the environment's endpoint middleware applies to streamed operations") {
    val addHeader = new Endpoint.Middleware.Simple[Client[IO]] {
      def prepareWithHints(serviceHints: Hints, endpointHints: Hints): Client[IO] => Client[IO] =
        client => Client(request => client.run(request.putHeaders("x-test-middleware" -> "seen")))
    }
    for {
      server <- eventServer()
      _ <- AwsStreamingClient(Fixture, environment(server).withMiddleware(addHeader))
        .flatMap(_.streamThings("t1"))
        .use(_.events.compile.drain)
      request <- server.lastRequest.map(_.getOrElse(fail("no request")))
    } yield assertEquals(request.headers.get(ci"x-test-middleware").map(_.head.value), "seen".some)
  }

  test("Bedrock Runtime, which has a bidirectional operation, constructs offline") {
    idleServer.flatMap(server => AwsStreamingClient(BedrockRuntime, environment(server)).use_)
  }

  test("credentials are evaluated for each call, not at construction") {
    for {
      calls <- Ref.of[IO, Int](0)
      server <- eventServer()
      client = AwsStreamingClient(Fixture, environment(server, credentials = calls.update(_ + 1) *> staticCredentials))
      afterConstruction <- client.use(_ => calls.get)
      afterTwoCalls <- client.use { algebra =>
        algebra.streamThings("t1").use(_.events.compile.drain) *>
          algebra.streamThings("t2").use(_.events.compile.drain) *>
          calls.get
      }
    } yield {
      assertEquals(afterConstruction, 0)
      assertEquals(afterTwoCalls, 2)
    }
  }
}
