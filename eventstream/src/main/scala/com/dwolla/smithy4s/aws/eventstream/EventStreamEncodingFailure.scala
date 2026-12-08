package com.dwolla.smithy4s.aws.eventstream

/** A frame that cannot be encoded because it exceeds an AWS event-stream limit or holds text that has no UTF-8 encoding.
  */
sealed abstract class EventStreamEncodingFailure(message: String) extends Exception(message)

object EventStreamEncodingFailure {

  /** The header name contains an unpaired UTF-16 surrogate, so it has no UTF-8 encoding. The message shows non-ASCII
    * characters as `\\uXXXX`, because an unpaired surrogate can't be printed.
    */
  final class HeaderNameUnpairedSurrogate private[eventstream] (val name: String)
      extends EventStreamEncodingFailure(
        s"header name '${escapeNonAscii(name)}' contains an unpaired surrogate, so it has no UTF-8 encoding"
      )

  /** The string value of header `name` contains an unpaired UTF-16 surrogate, so it has no UTF-8 encoding.
    */
  final class HeaderValueUnpairedSurrogate private[eventstream] (val name: String)
      extends EventStreamEncodingFailure(
        s"string value of header '$name' contains an unpaired surrogate, so it has no UTF-8 encoding"
      )

  final class HeaderNameTooLong private[eventstream] (val name: String)
      extends EventStreamEncodingFailure(
        s"header name is ${name.getBytes("UTF-8").length} bytes, over the limit of ${Limits.MaxHeaderNameBytes}"
      )

  final class HeaderValueTooLong private[eventstream] (val name: String, val length: Long)
      extends EventStreamEncodingFailure(
        s"value of header '$name' is $length bytes, over the limit of ${Limits.MaxHeaderValueBytes}"
      )

  final class HeadersTooLarge private[eventstream] (val length: Long)
      extends EventStreamEncodingFailure(s"headers are $length bytes, over the limit of ${Limits.MaxHeadersBytes}")

  final class PayloadTooLarge private[eventstream] (val length: Long)
      extends EventStreamEncodingFailure(s"payload is $length bytes, over the limit of ${Limits.MaxPayloadBytes}")

  private def escapeNonAscii(s: String): String =
    s.flatMap(c => if (c < 128) c.toString else "\\u" + "%04X".format(c.toInt))
}
