package com.dwolla.smithy4s.streaming

import cats.effect.syntax.all.*
import cats.effect.{Concurrent, Resource}
import cats.syntax.all.*
import com.dwolla.smithy4s.aws.eventstream.{EventStreamDecoder, Frame}
import com.dwolla.smithy4s.streaming.StreamingError.UnexpectedContentType
import fs2.Stream
import org.http4s.client.Client
import org.http4s.syntax.literals.*
import org.http4s.{Request, Response}
import org.typelevel.ci.*
import smithy4s.Blob
import smithy4s.client.UnaryClientCodecs
import smithy4s.http.HttpResponse
import smithy4s.http4s.kernel.toSmithy4sHttpResponse

/** Runs one streamed-output operation: encodes the input, sends it with the given (signing) client,
  * and decodes the response as the initial output plus a stream of events. A non-2xx response is
  * decoded to the operation's error and raised when the `Resource` is acquired. The `Resource`
  * holds the response open, so releasing it releases the connection.
  *
  * @param codecs
  *   encode the input and decode the initial output and errors
  * @param decodeEvent
  *   turns a frame into an event, into `None` to skip it, or into the error to raise for it
  */
private[smithy4s] final class StreamingOperation[F[_]: Concurrent, I, E, O, SO]
  (
      codecs: UnaryClientCodecs[F, Request[F], HttpResponse[Blob], I, E, O],
      decodeEvent: Frame => Either[Throwable, Option[SO]],
  ) {
  def apply(client: Client[F], input: I): Resource[F, StreamingResponse[F, O, SO]] =
    for {
      request <- codecs.inputEncoder(input).toResource
      response <- client.run(request)
      result <-
        (if (response.status.isSuccess) streamingResponse(response) else decodeErrorResponse(response)).toResource
    } yield result

  private def decodeErrorResponse(response: Response[F]): F[StreamingResponse[F, O, SO]] =
    toSmithy4sHttpResponse(response)
      .flatMap(codecs.errorDecoder)
      .flatMap(_.raiseError[F, StreamingResponse[F, O, SO]])

  private def streamingResponse(response: Response[F]): F[StreamingResponse[F, O, SO]] =
    if (isEventStream(response))
      // The stream member lives in the body, not in O, so the initial output is decoded from the status and headers alone.
      toSmithy4sHttpResponse(response.withBodyStream(Stream.empty))
        .flatMap(codecs.outputDecoder)
        .map(StreamingResponse(_, events(response)))
    else
      new UnexpectedContentType(contentType(response)).raiseError[F, StreamingResponse[F, O, SO]]

  private def events(response: Response[F]): Stream[F, SO] =
    response.body.through(EventStreamDecoder.pipe[F]).evalMapFilter(decodeEvent(_).liftTo[F])

  private def contentType(response: Response[F]): Option[String] =
    response.headers.get(ci"Content-Type").map(_.head.value)

  private def isEventStream(response: Response[F]): Boolean =
    response.contentType.exists(_.mediaType.satisfies(mediaType"application/vnd.amazon.eventstream"))
}
