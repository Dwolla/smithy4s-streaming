package com.dwolla.smithy4s.aws.eventstream

/** The size limits AWS imposes on an event-stream message.
  */
private[eventstream] object Limits {
  val MaxPayloadBytes: Int = 16 * 1024 * 1024
  val MaxHeadersBytes: Int = 128 * 1024
  val PreludeBytes: Int = 12
  val TrailerBytes: Int = 4
  val MinMessageBytes: Int = PreludeBytes + TrailerBytes
  val MaxMessageBytes: Int = MinMessageBytes + MaxHeadersBytes + MaxPayloadBytes
  val MaxHeaderNameBytes: Int = 255
  val MaxHeaderValueBytes: Int = 32767
}
