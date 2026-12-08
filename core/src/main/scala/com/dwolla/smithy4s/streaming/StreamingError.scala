package com.dwolla.smithy4s.streaming

import cats.data.NonEmptyChain
import cats.syntax.all.*
import com.dwolla.smithy4s.aws.eventstream.HeaderValue
import smithy4s.ShapeId
import smithy4s.codecs.PayloadError

/** A failure of the streaming client that is not an error the operation's model declares: a frame
  * the event union can't make sense of, a response that isn't an event stream, or a service the
  * client can't call. The set of cases may grow in later releases, so a match on it should have a
  * default case.
  */
abstract class StreamingError private[smithy4s] (message: String, cause: Option[Throwable] = None)
    extends Exception(message, cause.orNull)

object StreamingError {

  /** A frame lacks the control header `header`. `messageType` is the frame's `:message-type`, or `None` when even that is missing.
    */
  final class MissingHeader private[smithy4s] (val messageType: Option[String], val header: String)
      extends StreamingError(s"${messageType.fold("a frame")(t => s"$t frame")} is missing the $header header")

  /** The control header `header`, which must be a string, carries the value `actual` instead.
    */
  final class WrongHeaderType private[smithy4s] (val header: String, val actual: HeaderValue)
      extends StreamingError(s"the $header header must be a string value, but is $actual")

  /** The `:message-type` header is none of `event`, `exception`, or `error`.
    */
  final class UnknownMessageType private[smithy4s] (val messageType: String)
      extends StreamingError(s"unknown message type '$messageType'")

  /** An `exception` frame names a member the operation's event union doesn't have.
    */
  final class UnknownExceptionType private[smithy4s] (val exceptionType: String)
      extends StreamingError(s"unknown exception type '$exceptionType'")

  /** An `exception` frame names a member of the event union that is an event, not an error.
    */
  final class NotAnErrorMember private[smithy4s] (val exceptionType: String)
      extends StreamingError(s"'$exceptionType' is not an error member of the event union")

  /** The payload of an `event` or `exception` frame doesn't decode as the member the frame names.
    */
  final class UndecodableEvent private[smithy4s] (val eventType: String, val payloadError: PayloadError)
      extends StreamingError(
        s"can't decode the payload of '$eventType': ${payloadError.getMessage}",
        payloadError.some
      )

  /** The service ended the stream with an `error` frame, which carries an error code and message but no modeled error.
    */
  final class StreamError private[smithy4s] (val errorCode: String, val errorMessage: Option[String])
      extends StreamingError(s"the stream failed with $errorCode${errorMessage.fold("")(m => s": $m")}")

  /** A successful response whose content type is not an event stream.
    */
  final class UnexpectedContentType private[smithy4s] (val contentType: Option[String])
      extends StreamingError(
        s"expected an event stream response but the content type is ${contentType.getOrElse("missing")}"
      )

  /** The operation uses a feature the client doesn't support.
    */
  final class UnsupportedOperation private[smithy4s] (val operation: ShapeId, val reason: String)
      extends StreamingError(s"${operation.show} is not supported: $reason")

  /** The service model has problems that make the client unable to work with it.
    */
  final class UnsupportedModel private[smithy4s] (val problems: NonEmptyChain[String])
      extends StreamingError(s"unsupported model: ${problems.toChain.toList.mkString("; ")}")
}
