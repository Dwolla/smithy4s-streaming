package com.dwolla.smithy4s.aws.eventstream

import scodec.bits.ByteVector

/** One event-stream message: its headers, in wire order, and its payload. Equality is by headers and payload.
  */
sealed abstract class Frame {
  def headers: Vector[Header]
  def payload: ByteVector

  /** The value of the first header with the given name.
    */
  def header(name: String): Option[HeaderValue] = headers.collectFirst { case h if h.name == name => h.value }

  override def equals(obj: Any): Boolean = obj match {
    case that: Frame => headers == that.headers && payload == that.payload
    case _           => false
  }

  override def hashCode(): Int = (headers, payload).##

  override def toString: String = s"Frame($headers, ${payload.size} payload bytes)"
}

object Frame {
  def apply(headers: Vector[Header], payload: ByteVector): Frame = new Impl(headers, payload)

  private final class Impl(val headers: Vector[Header], val payload: ByteVector) extends Frame
}
