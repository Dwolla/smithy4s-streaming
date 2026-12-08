package com.dwolla.smithy4s.streaming

import fs2.Stream

/** The result of a streamed-output call: the operation's initial output (the members that travel in
  * the response's status and headers) and the stream of events that follows.
  *
  * `events` reads the response body, so it is only valid while the `Resource` that produced this
  * response is open, and it can be run once. It fails with the operation's modeled error when an
  * `exception` frame arrives, and with a [[StreamingError]] when a frame can't be understood.
  * An `event` frame whose type the operation's model doesn't know is skipped, so a service that adds
  * event types doesn't break a client built from an older model.
  *
  * The stream completes normally when the body ends exactly on a frame boundary. The event-stream
  * format has no terminal message, so a protocol that defines a final event (for example a "stop"
  * or "metadata" event) must be checked for by the caller: a connection that is closed cleanly
  * before that event looks the same as one that finished. A body that ends inside a frame fails
  * with `EventStreamDecodingFailure.TruncatedStream` instead. Malformed bytes fail the stream with an
  * `EventStreamDecodingFailure` from the eventstream module (a CRC mismatch, an invalid length,
  * malformed headers, an unknown header type, or truncation), which is not a [[StreamingError]].
  */
sealed abstract class StreamingResponse[F[_], O, SO] {
  def output: O
  def events: Stream[F, SO]
}

object StreamingResponse {
  private[smithy4s] def apply[F[_], O, SO](output: O, events: Stream[F, SO]): StreamingResponse[F, O, SO] =
    new Impl(output, events)

  private final class Impl[F[_], O, SO](val output: O, val events: Stream[F, SO]) extends StreamingResponse[F, O, SO]
}
