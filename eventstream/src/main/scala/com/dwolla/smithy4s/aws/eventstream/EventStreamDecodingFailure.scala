package com.dwolla.smithy4s.aws.eventstream

/** A byte stream that is not a valid sequence of `application/vnd.amazon.eventstream` messages.
  */
sealed abstract class EventStreamDecodingFailure(message: String) extends Exception(message)

object EventStreamDecodingFailure {

  /** The CRC-32 of the prelude does not match. `expected` is the checksum the message carries; `actual` is computed from its bytes.
    */
  final class PreludeChecksumMismatch private[eventstream] (val expected: Long, val actual: Long)
      extends EventStreamDecodingFailure(s"Prelude checksum mismatch: expected $expected, actual $actual")

  /** The CRC-32 of the whole message does not match. `expected` is the checksum the message carries; `actual` is computed from its bytes.
    */
  final class MessageChecksumMismatch private[eventstream] (val expected: Long, val actual: Long)
      extends EventStreamDecodingFailure(s"Message checksum mismatch: expected $expected, actual $actual")

  /** The prelude declares a total message length that AWS's limits rule out.
    */
  final class InvalidTotalLength private[eventstream] (val length: Long)
      extends EventStreamDecodingFailure(s"invalid total length: $length")

  /** The prelude declares a headers length that AWS's limits or the message's own size rule out.
    */
  final class InvalidHeadersLength private[eventstream] (val length: Long)
      extends EventStreamDecodingFailure(s"invalid headers length: $length")

  /** A header carries a value-type byte that is not one of the AWS-defined types (0 to 9); `typeByte` is that byte.
    */
  final class UnknownHeaderType private[eventstream] (val typeByte: Int)
      extends EventStreamDecodingFailure(s"unknown header type $typeByte")

  /** The headers block can't be parsed, for example because a header runs past its end or a name is not UTF-8.
    */
  final class MalformedHeaders private[eventstream] (val reason: String)
      extends EventStreamDecodingFailure(s"malformed headers: $reason")

  /** The stream ended in the middle of a message, with `bytesBuffered` bytes of it received.
    */
  final class TruncatedStream private[eventstream] (val bytesBuffered: Long)
      extends EventStreamDecodingFailure(s"stream ended in the middle of a message, after $bytesBuffered bytes of it")
}
