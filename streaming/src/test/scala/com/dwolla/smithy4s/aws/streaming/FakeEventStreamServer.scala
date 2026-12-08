package com.dwolla.smithy4s.aws.streaming

import cats.syntax.all.*
import cats.effect.{IO, Ref}
import com.dwolla.smithy4s.aws.eventstream.{EventStreamEncoder, Frame}
import fs2.Stream
import org.http4s.{Headers, HttpApp, Request, Response, Status}

/** An in-memory service that answers every request with a canned response and remembers the last
  * request it received. Event-stream bodies are produced by the real [[EventStreamEncoder]].
  */
final class FakeEventStreamServer private (val httpApp: HttpApp[IO], recorded: Ref[IO, Option[Request[IO]]]) {
  def lastRequest: IO[Option[Request[IO]]] = recorded.get
}

object FakeEventStreamServer {

  /** Responds with `frames` encoded as an event stream. `onBodyFinalized` runs when the response body stream is finalized.
    */
  def app(
           status: Status,
           headers: Headers,
           frames: Stream[IO, Frame],
           onBodyFinalized: IO[Unit]
  ): IO[FakeEventStreamServer] =
    bytes(status, headers, frames.through(EventStreamEncoder.pipe[IO]), onBodyFinalized)

  /** Responds with exactly `body`, for responses that aren't (or aren't well-formed) event streams.
    */
  def bytes
    (status: Status, headers: Headers, body: Stream[IO, Byte], onBodyFinalized: IO[Unit]): IO[FakeEventStreamServer] =
    Ref.of[IO, Option[Request[IO]]](None).map { recorded =>
      new FakeEventStreamServer(
        HttpApp[IO] { request =>
          recorded
            .set(request.some)
            .as(Response[IO](status, headers = headers, body = body.onFinalize(onBodyFinalized)))
        },
        recorded,
      )
    }
}
