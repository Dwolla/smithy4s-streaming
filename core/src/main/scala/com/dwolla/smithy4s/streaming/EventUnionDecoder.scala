package com.dwolla.smithy4s.streaming

import cats.syntax.all.*
import com.dwolla.smithy4s.aws.eventstream.{Frame, HeaderValue}
import com.dwolla.smithy4s.streaming.StreamingError.*
import smithy4s.Blob
import smithy4s.json.Json
import smithy4s.codecs.{PayloadDecoder, PayloadError, PayloadPath}
import smithy4s.schema.{Alt, CachedSchemaCompiler, Schema}
import smithy4s.schema.Schema.*

import scala.annotation.tailrec

/** Turns event-stream frames into values of an operation's streaming output union. An `event` frame
  * becomes the union member its `:event-type` names. An `exception` frame becomes the modeled
  * error its `:exception-type` names, returned as that error itself. An `error` frame becomes a
  * [[StreamingError.StreamError]]. An `event` frame whose type isn't a member of the union is
  * skipped, because a service can add event types that a client built from an older model doesn't
  * know. Any other frame that fits none of these is a [[StreamingError]], never skipped and
  * never passed through as an event.
  */
private[smithy4s] object EventUnionDecoder {

  /** Members of the union, by the name a frame refers to them with, each with its payload decoder.
    */
  private final case class Members[U](
                                       events: Map[String, Blob => Either[PayloadError, U]],
                                       errors: Map[String, Blob => Either[PayloadError, Throwable]],
  )

  /** The function's `Left` is an error to raise for that frame, and its `None` is a frame to skip.
    * `payloadDecoders` decode the payloads of the union's members, so the caller's protocol decides
    * how an event's body is read.
    */
  def compile[SO](
                   union: UnionSchema[SO],
                   payloadDecoders: CachedSchemaCompiler[PayloadDecoder]
  ): Frame => Either[Throwable, Option[SO]] =
    decode(members(union, payloadDecoders))

  /** What the event stream decoder would silently mishandle in the union's members. Empty when the
    * union is supported.
    */
  def unsupportedFeatures(schema: Schema[?]): List[String] =
    unionOf(schema).toList
      .flatMap(_.alternatives)
      .flatMap(alt => unsupportedTraitProblems(alt.label, underlying(alt.schema)))

  private def unsupportedTraitProblems(member: String, schema: Schema[?]): List[String] =
    schema match {
      case StructSchema(_, _, fields, _) =>
        fields.toList.flatMap { field =>
          List(
            "@eventHeader" -> field.hints.has(smithy.api.EventHeader),
            "@eventPayload" -> field.hints.has(smithy.api.EventPayload),
          ).collect { case (trait_, true) => s"member '$member' binds '${field.label}' with $trait_" }
        }
      case _ => Nil
    }

  @tailrec private[smithy4s] def unionOf[A](schema: Schema[A]): Option[UnionSchema[A]] =
    schema match {
      case union: UnionSchema[A @unchecked] => union.some
      case LazySchema(suspend)              => unionOf(suspend.value)
      case _                                => None
    }

  @tailrec private[smithy4s] def underlying(schema: Schema[?]): Schema[?] =
    schema match {
      case LazySchema(suspend)        => underlying(suspend.value)
      case BijectionSchema(inner, _)  => underlying(inner)
      case RefinementSchema(inner, _) => underlying(inner)
      case other                      => other
    }

  private def members[U](union: UnionSchema[U], payloadDecoders: CachedSchemaCompiler[PayloadDecoder]): Members[U] =
    union.alternatives.foldLeft(Members[U](Map.empty, Map.empty))(addMember(_, _, payloadDecoders))

  private def addMember[U, A]
    (members: Members[U], alt: Alt[U, A], payloadDecoders: CachedSchemaCompiler[PayloadDecoder]): Members[U] = {
    val inner = underlying(alt.schema)
    if (inner.hints.has(smithy.api.Error))
      members.copy(errors = members.errors.updated(alt.label, throwableDecoder(inner, payloadDecoders)))
    else {
      val decoder = payloadDecoders.fromSchema(alt.schema)
      members.copy(events = members.events.updated(alt.label, blob => decoder.decode(blob).map(alt.inject)))
    }
  }

  private def throwableDecoder[B](
                                   schema: Schema[B],
                                   payloadDecoders: CachedSchemaCompiler[PayloadDecoder]
  ): Blob => Either[PayloadError, Throwable] = {
    val decoder = payloadDecoders.fromSchema(schema)
    blob =>
      decoder.decode(blob).flatMap {
        case throwable: Throwable => throwable.asRight
        case other                =>
          PayloadError(
            PayloadPath.root,
            "Throwable",
            s"error member decoded to a non-throwable ${other.getClass.getName}"
          ).asLeft
      }
  }

  private def decode[SO](members: Members[SO]): Frame => Either[Throwable, Option[SO]] = { frame =>
    stringHeader(frame, ":message-type", none).flatMap {
      case "event" =>
        stringHeader(frame, ":event-type", "event".some).flatMap { eventType =>
          members.events.get(eventType).traverse(decodePayload(eventType, frame, _))
        }
      case "exception" =>
        stringHeader(frame, ":exception-type", "exception".some).flatMap { exceptionType =>
          members.errors.get(exceptionType) match {
            case Some(decoder) => decodePayload(exceptionType, frame, decoder).flatMap(_.asLeft[Option[SO]])
            case None if members.events.contains(exceptionType) => new NotAnErrorMember(exceptionType).asLeft
            case None                                           => new UnknownExceptionType(exceptionType).asLeft
          }
        }
      case "error" =>
        (stringHeader(frame, ":error-code", "error".some), optionalStringHeader(frame, ":error-message"))
          .mapN(new StreamError(_, _))
          .flatMap(_.asLeft[Option[SO]])
      case other => new UnknownMessageType(other).asLeft
    }
  }

  private def decodePayload[A]
    (memberName: String, frame: Frame, decoder: Blob => Either[PayloadError, A]): Either[StreamingError, A] =
    decoder(payloadBlob(frame)).leftMap(new UndecodableEvent(memberName, _))

  // An event with no body members carries zero bytes, which JSON can't represent, so it reads as the empty object.
  private def payloadBlob(frame: Frame): Blob =
    if (frame.payload.isEmpty) Json.EmptyObjectBlob else Blob(frame.payload.toArray)

  private def stringHeader(frame: Frame, name: String, messageType: Option[String]): Either[StreamingError, String] =
    optionalStringHeader(frame, name).flatMap(_.toRight(new MissingHeader(messageType, name)))

  private def optionalStringHeader(frame: Frame, name: String): Either[StreamingError, Option[String]] =
    frame.header(name).traverse {
      case HeaderValue.StringValue(value) => value.asRight
      case other                          => new WrongHeaderType(name, other).asLeft
    }
}
