package com.dwolla.smithy4s.aws.streaming

import cats.syntax.all.*
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import com.dwolla.smithy4s.aws.eventstream.EventStreamDecodingFailure.TruncatedStream
import com.dwolla.smithy4s.aws.eventstream.HeaderValue.StringValue
import com.dwolla.smithy4s.aws.eventstream.{EventStreamEncoder, Frame, Header}
import com.dwolla.smithy4s.streaming.StreamingError.{UnexpectedContentType, UnknownExceptionType}
import com.dwolla.smithy4s.streaming.{EventUnionDecoder, StreamingOperation}
import com.dwolla.smithy4s.aws.streaming.fixture.*
import com.magine.aws.Region
import com.magine.http4s.aws.{AwsServiceName, AwsSigningClient}
import fs2.{Chunk, Stream}
import munit.CatsEffectSuite
import org.http4s.client.Client
import org.http4s.headers.`Content-Type`
import org.http4s.syntax.literals.*
import org.http4s.{Headers, MediaType, Status}
import org.typelevel.ci.*
import scodec.bits.ByteVector
import smithy4s.aws.{AwsCredentials, AwsEnvironment, AwsRegion}
import smithy4s.http.{HttpUri, HttpUriScheme, UnknownErrorResponse}
import smithy4s.Timestamp

class StreamingOperationSuite extends CatsEffectSuite {
  private val baseUri =
    HttpUri(HttpUriScheme.Https, "fixture.us-west-2.amazonaws.com", None, IndexedSeq.empty, Map.empty, None)
  private val eventStreamHeaders =
    Headers(`Content-Type`(mediaType"application/vnd.amazon.eventstream"), "x-request-id" -> "r1")
  private val input = StreamThingsInput("t1", None, "hi".some)

  private val operation =
    new StreamingOperation(
      RestJsonStreamingCodecs.make[IO](baseUri).apply(FixtureOperation.StreamThings.schema),
      EventUnionDecoder.compile(
        EventUnionDecoder.unionOf(ThingEvents.schema).get,
        RestJsonStreamingCodecs.restJsonPayloadCodecs.decoders
      ),
    )

  private def frame(messageType: String, typeHeader: String, typeName: String, payload: String): Frame =
    Frame(
      Vector(Header(":message-type", StringValue(messageType)), Header(typeHeader, StringValue(typeName))),
      ByteVector.view(payload.getBytes("UTF-8")),
    )

  private val thingCreated = frame("event", ":event-type", "thingCreated", """{"id":"t1","size":3}""")
  private val thingDeleted = frame("event", ":event-type", "thingDeleted", """{"id":"t1"}""")
  private val slowDown = frame("exception", ":exception-type", "slowDown", """{"message":"easy"}""")

  private val created = ThingEvents.ThingCreatedCase(ThingCreated("t1".some, 3.some))
  private val deleted = ThingEvents.ThingDeletedCase(ThingDeleted("t1".some))

  private def environment(credentials: IO[AwsCredentials]): AwsEnvironment[IO] =
    AwsEnvironment.make[IO](
      Client.fromHttpApp(org.http4s.HttpApp.notFound[IO]),
      AwsRegion.US_WEST_2.pure[IO],
      credentials,
      Timestamp(0, 0).pure[IO]
    )

  private val staticCredentials: IO[AwsCredentials] =
    AwsCredentials.Default("AKIDEXAMPLE", "secret", "token".some).pure[IO]

  private def signedClient
    (server: FakeEventStreamServer, credentials: IO[AwsCredentials] = staticCredentials): Client[IO] =
    signedOver(Client.fromHttpApp(server.httpApp), credentials)

  private def signedOver(underlying: Client[IO], credentials: IO[AwsCredentials]): Client[IO] =
    AwsSigningClient(CredentialsAdapter(environment(credentials)), Region.US_WEST_2, AwsServiceName("fixture"))(
      underlying
    )

  private def serverOf(frames: Frame*): IO[FakeEventStreamServer] =
    FakeEventStreamServer.app(Status.Ok, eventStreamHeaders, Stream.emits(frames), IO.unit)

  test("emits decoded events in order and the initial output from headers") {
    serverOf(thingCreated, thingDeleted).flatMap { server =>
      operation(signedClient(server), input).use { response =>
        response.events.compile.toList.map { events =>
          assertEquals(response.output.requestId, "r1".some)
          assertEquals(events, List(created, deleted))
        }
      }
    }
  }

  test("the request is SigV4-signed for the service's signing name") {
    for {
      server <- serverOf()
      _ <- operation(signedClient(server), input).use(_.events.compile.drain)
      request <- server.lastRequest
    } yield {
      val authorization =
        request.flatMap(_.headers.get(ci"Authorization")).map(_.head.value).getOrElse(fail("no Authorization header"))
      assert(authorization.startsWith("AWS4-HMAC-SHA256"), authorization)
      assert(authorization.contains("/us-west-2/fixture/aws4_request"), authorization)
    }
  }

  test("a 404 before the stream decodes to the operation's error") {
    for {
      server <- FakeEventStreamServer.bytes(
        Status.NotFound,
        Headers("X-Amzn-Errortype" -> "NotFound"),
        Stream.chunk(Chunk.array("""{"message":"gone"}""".getBytes("UTF-8"))),
        IO.unit,
      )
      result <- operation(signedClient(server), input).use(IO.pure).attempt
    } yield assertEquals(result.left.toOption, NotFound("gone".some).some)
  }

  test("a 503 with an HTML body raises UnknownErrorResponse with status 503") {
    for {
      server <- FakeEventStreamServer.bytes(
        Status.ServiceUnavailable,
        Headers(`Content-Type`(MediaType.text.html)),
        Stream.chunk(Chunk.array("<html>503</html>".getBytes("UTF-8"))),
        IO.unit
      )
      result <- operation(signedClient(server), input).use(IO.pure).attempt
    } yield result match {
      case Left(UnknownErrorResponse(code, _, _)) => assertEquals(code, 503)
      case other                                  => fail(s"expected UnknownErrorResponse but got $other")
    }
  }

  test("a 200 with Content-Type application/json raises UnexpectedContentType") {
    for {
      server <- FakeEventStreamServer.bytes(
        Status.Ok,
        Headers(`Content-Type`(MediaType.application.json)),
        Stream.chunk(Chunk.array("{}".getBytes("UTF-8"))),
        IO.unit
      )
      result <- operation(signedClient(server), input).use(IO.pure).attempt
    } yield result match {
      case Left(error: UnexpectedContentType) => assertEquals(error.contentType, "application/json".some)
      case other                              => fail(s"expected UnexpectedContentType but got $other")
    }
  }

  test("an event of a type the model doesn't know is skipped and the stream continues") {
    val unknown = frame("event", ":event-type", "thingExploded", "{}")
    serverOf(thingCreated, unknown, thingDeleted).flatMap { server =>
      operation(signedClient(server), input)
        .use(_.events.attempt.compile.toList)
        .map(assertEquals(_, List(Right(created), Right(deleted))))
    }
  }

  test("an exception frame of a type the model doesn't know fails the stream after the earlier events") {
    val unknown = frame("exception", ":exception-type", "meltdown", "{}")
    serverOf(thingCreated, unknown, thingDeleted).flatMap { server =>
      operation(signedClient(server), input).use(_.events.attempt.compile.toList).map {
        case List(Right(event), Left(error: UnknownExceptionType)) =>
          assertEquals(event, created)
          assertEquals(error.exceptionType, "meltdown")
        case other => fail(s"expected the event and then UnknownExceptionType but got $other")
      }
    }
  }

  test("an exception frame mid-stream raises the modeled error after the earlier events") {
    serverOf(thingCreated, slowDown).flatMap { server =>
      operation(signedClient(server), input).use(_.events.attempt.compile.toList).map {
        case List(Right(event), Left(error: SlowDown)) =>
          assertEquals(event, created)
          assertEquals(error.message, "easy".some)
        case other => fail(s"expected the event and then SlowDown but got $other")
      }
    }
  }

  test("a body cut mid-frame raises TruncatedStream after the complete frames") {
    for {
      encoded <- Stream.emits(List(thingCreated, thingDeleted)).through(EventStreamEncoder.pipe[IO]).compile.to(Chunk)
      server <- FakeEventStreamServer.bytes(Status.Ok, eventStreamHeaders, Stream.chunk(encoded.dropRight(3)), IO.unit)
      events <- operation(signedClient(server), input).use(_.events.attempt.compile.toList)
    } yield events match {
      case List(Right(event), Left(_: TruncatedStream)) => assertEquals(event, created)
      case other => fail(s"expected the first event and then TruncatedStream but got $other")
    }
  }

  test("a body that ends on a frame boundary completes normally") {
    serverOf(thingCreated).flatMap { server =>
      operation(signedClient(server), input)
        .use(_.events.attempt.compile.toList)
        .map(assertEquals(_, List(Right(created))))
    }
  }

  // Runs `scenario` against a signing client whose underlying response Resource reports its release, then requires the
  // release to have happened. TestControl turns a release that never comes into a non-termination failure, not a hang.
  // Client.fromHttpApp is not used because it drains an infinite body on release, which would never finish.
  private def assertResponseReleased(scenario: Client[IO] => IO[Unit]): IO[Unit] =
    TestControl.executeEmbed {
      for {
        released <- Deferred[IO, Unit]
        server <- FakeEventStreamServer.app(
          Status.Ok,
          eventStreamHeaders,
          Stream.repeatEval(thingCreated.pure[IO]),
          IO.unit
        )
        underlying = Client[IO](request => Resource.make(server.httpApp.run(request))(_ => released.complete(()).void))
        _ <- scenario(signedOver(underlying, staticCredentials))
        _ <- released.get
      } yield ()
    }

  test("releasing the Resource without reading any events releases the response") {
    assertResponseReleased(client => operation(client, input).use(_ => IO.unit))
  }

  test("releasing the Resource after reading some events releases the response") {
    assertResponseReleased(client => operation(client, input).use(_.events.take(1).compile.drain))
  }

  test("cancelling while events are being read releases the response") {
    assertResponseReleased { client =>
      for {
        started <- Deferred[IO, Unit]
        fiber <- operation(client, input)
          .use(_.events.evalTap(_ => started.complete(()).void).compile.drain *> IO.never)
          .start
        _ <- started.get
        _ <- fiber.cancel
      } yield ()
    }
  }

  test("each request uses freshly evaluated credentials") {
    for {
      calls <- Ref.of[IO, Int](0)
      server <- serverOf()
      client = signedClient(server, calls.update(_ + 1) *> staticCredentials)
      _ <- operation(client, input).use(_.events.compile.drain)
      _ <- operation(client, input).use(_.events.compile.drain)
      count <- calls.get
    } yield assertEquals(count, 2)
  }
}
