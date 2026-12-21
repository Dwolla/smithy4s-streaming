package com.dwolla.smithy4s.aws.eventstream

/** A named event-stream header. Equality is by name and value. The name is encoded as UTF-8, at most 255 bytes, so
  * a name with an unpaired UTF-16 surrogate can't be encoded.
  */
sealed abstract class Header {
  def name: String
  def value: HeaderValue

  override def equals(obj: Any): Boolean = obj match {
    case that: Header => name == that.name && value == that.value
    case _            => false
  }

  override def hashCode(): Int = (name, value).##

  override def toString: String = s"Header($name, $value)"
}

object Header {
  def apply(name: String, value: HeaderValue): Header = new Impl(name, value)

  private final class Impl(val name: String, val value: HeaderValue) extends Header
}
