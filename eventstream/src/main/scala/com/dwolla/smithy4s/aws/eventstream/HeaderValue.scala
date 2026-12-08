package com.dwolla.smithy4s.aws.eventstream

import scodec.bits.ByteVector

import java.time.Instant
import java.util.UUID

/** A typed event-stream header value. The set of types is fixed by the AWS wire format.
  */
sealed abstract class HeaderValue extends Product with Serializable

object HeaderValue {
  final case class BooleanValue(value: Boolean) extends HeaderValue
  final case class ByteValue(value: Byte) extends HeaderValue
  final case class ShortValue(value: Short) extends HeaderValue
  final case class IntValue(value: Int) extends HeaderValue
  final case class LongValue(value: Long) extends HeaderValue
  final case class BytesValue(value: ByteVector) extends HeaderValue

  /** Encoded as UTF-8, so a string with an unpaired UTF-16 surrogate can't be encoded and is rejected.
    */
  final case class StringValue(value: String) extends HeaderValue

  /** Stored as epoch milliseconds, the wire representation, so that encoding is lossless.
    */
  final case class TimestampValue(epochMillis: Long) extends HeaderValue {
    def toInstant: Instant = Instant.ofEpochMilli(epochMillis)
  }

  final case class UuidValue(value: UUID) extends HeaderValue
}
