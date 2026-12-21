package com.dwolla.smithy4s.streaming

import cats.syntax.all.*
import com.amazonaws.bedrockruntime.BedrockRuntimeOperation.ConverseStream
import com.amazonaws.bedrockruntime.{
  ContentBlockDelta,
  ContentBlockDeltaEvent,
  ConverseStreamOutput,
  NonNegativeInteger,
  ThrottlingException
}
import com.dwolla.smithy4s.aws.eventstream.HeaderValue.*
import com.dwolla.smithy4s.aws.eventstream.{Frame, Generators, Header, HeaderValue}
import com.dwolla.smithy4s.streaming.StreamingError.*
import com.dwolla.smithy4s.aws.streaming.fixture.*
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import scodec.bits.ByteVector
import smithy4s.Schema
import smithy4s.codecs.BlobDecoder
import smithy4s.json.Json

class EventUnionDecoderSuite extends ScalaCheckSuite {
  private def frame(headers: (String, HeaderValue)*)(payload: String = ""): Frame =
    Frame(
      headers.map { case (name, value) => Header(name, value) }.toVector,
      ByteVector.view(payload.getBytes("UTF-8"))
    )

  private def event(eventType: String, payload: String): Frame =
    frame(":message-type" -> StringValue("event"), ":event-type" -> StringValue(eventType))(payload)

  private def compiledDecoder[A](schema: Schema[A]): Frame => Either[Throwable, Option[A]] =
    EventUnionDecoder
      .unionOf(schema)
      .map(EventUnionDecoder.compile(_, Json.payloadCodecs.decoders))
      .getOrElse(fail("the schema is not a union"))

  private val thingEvents: Frame => Either[Throwable, Option[ThingEvents]] =
    compiledDecoder(ThingEvents.schema)

  private val memberNames: Set[String] =
    EventUnionDecoder.unionOf(ThingEvents.schema).toList.flatMap(_.alternatives.map(_.label)).toSet

  test("the union has members, so the unknown-event property is not vacuous") {
    assert(memberNames.contains("thingCreated"), clue(memberNames))
  }

  test("a known event is decoded with the payload decoders it was compiled with") {
    // BlobDecoder.noop fails every payload, so a decoder that ignored its argument would decode this valid event.
    val compiled = EventUnionDecoder
      .unionOf(ThingEvents.schema)
      .map(EventUnionDecoder.compile(_, BlobDecoder.noop))
      .getOrElse(fail("the schema is not a union"))

    compiled(event("thingCreated", """{"id":"t1","size":3}""")) match {
      case Left(error: UndecodableEvent) => assertEquals(error.eventType, "thingCreated")
      case other                         => fail(s"expected UndecodableEvent but got $other")
    }
  }

  test("event decodes the named member") {
    assertEquals(
      thingEvents(event("thingCreated", """{"id":"t1","size":3}""")),
      Right(ThingEvents.ThingCreatedCase(ThingCreated("t1".some, 3.some)).some),
    )
  }

  test("exception decodes and returns the modeled error") {
    val result = thingEvents(
      frame(":message-type" -> StringValue("exception"), ":exception-type" -> StringValue("slowDown"))(
        """{"message":"easy"}"""
      )
    )

    result match {
      case Left(error: SlowDown) => assertEquals(error.message, "easy".some)
      case other                 => fail(s"expected SlowDown but got $other")
    }
  }

  test("error frame gives StreamError") {
    val result = thingEvents(
      frame(
        ":message-type" -> StringValue("error"),
        ":error-code" -> StringValue("InternalFailure"),
        ":error-message" -> StringValue("boom")
      )()
    )

    result match {
      case Left(error: StreamError) =>
        assertEquals(error.errorCode, "InternalFailure")
        assertEquals(error.errorMessage, "boom".some)
      case other => fail(s"expected StreamError but got $other")
    }
  }

  test("error frame without a message gives StreamError with no message") {
    thingEvents(
      frame(":message-type" -> StringValue("error"), ":error-code" -> StringValue("InternalFailure"))()
    ) match {
      case Left(error: StreamError) => assertEquals(error.errorMessage, None)
      case other                    => fail(s"expected StreamError but got $other")
    }
  }

  property("an event type that is not a member of the union is skipped") {
    forAll(Gen.alphaNumStr.suchThat(!memberNames.contains(_))) { eventType =>
      assertEquals(thingEvents(event(eventType, "{}")), Right(None))
    }
  }

  test("unknown exception type is an error") {
    thingEvents(
      frame(":message-type" -> StringValue("exception"), ":exception-type" -> StringValue("meltdown"))("{}")
    ) match {
      case Left(error: UnknownExceptionType) => assertEquals(error.exceptionType, "meltdown")
      case other                             => fail(s"expected UnknownExceptionType but got $other")
    }
  }

  test("a missing :message-type gives MissingHeader") {
    thingEvents(frame(":event-type" -> StringValue("thingCreated"))("{}")) match {
      case Left(error: MissingHeader) =>
        assertEquals(error.header, ":message-type")
        assertEquals(error.messageType, None)
        assertEquals(error.getMessage, "a frame is missing the :message-type header")
      case other => fail(s"expected MissingHeader but got $other")
    }
  }

  test("a missing :event-type gives MissingHeader naming the frame type") {
    thingEvents(frame(":message-type" -> StringValue("event"))("{}")) match {
      case Left(error: MissingHeader) =>
        assertEquals(error.header, ":event-type")
        assertEquals(error.messageType, "event".some)
        assertEquals(error.getMessage, "event frame is missing the :event-type header")
      case other => fail(s"expected MissingHeader but got $other")
    }
  }

  test("a missing :error-code gives MissingHeader") {
    thingEvents(frame(":message-type" -> StringValue("error"))()) match {
      case Left(error: MissingHeader) => assertEquals(error.header, ":error-code")
      case other                      => fail(s"expected MissingHeader but got $other")
    }
  }

  property(":event-type with any value that is not a string gives WrongHeaderType") {
    forAll(Generators.genHeaderValue.suchThat(!_.isInstanceOf[StringValue])) { actual =>
      thingEvents(frame(":message-type" -> StringValue("event"), ":event-type" -> actual)("{}")) match {
        case Left(error: WrongHeaderType) =>
          assertEquals(error.header, ":event-type")
          assertEquals(error.actual, actual)
          assert(error.getMessage.contains("must be a string value"), clue(error.getMessage))
        case other => fail(s"expected WrongHeaderType but got $other")
      }
    }
  }

  test(":exception-type naming an event member gives NotAnErrorMember") {
    thingEvents(
      frame(":message-type" -> StringValue("exception"), ":exception-type" -> StringValue("thingCreated"))("{}")
    ) match {
      case Left(error: NotAnErrorMember) => assertEquals(error.exceptionType, "thingCreated")
      case other                         => fail(s"expected NotAnErrorMember but got $other")
    }
  }

  property("a :message-type other than event, exception, or error gives UnknownMessageType") {
    forAll(Gen.alphaNumStr.suchThat(!Set("event", "exception", "error").contains(_))) { messageType =>
      thingEvents(frame(":message-type" -> StringValue(messageType))()) match {
        case Left(error: UnknownMessageType) => assertEquals(error.messageType, messageType)
        case other                           => fail(s"expected UnknownMessageType but got $other")
      }
    }
  }

  test("invalid JSON payload gives UndecodableEvent") {
    thingEvents(event("thingCreated", "not json")) match {
      case Left(error: UndecodableEvent) => assertEquals(error.eventType, "thingCreated")
      case other                         => fail(s"expected UndecodableEvent but got $other")
    }
  }

  test("compiles the real ConverseStreamOutput schema and decodes a contentBlockDelta") {
    val compiled = compiledDecoder(ConverseStream.streamedOutput.get.schema)

    val decoded = compiled(event("contentBlockDelta", """{"contentBlockIndex":0,"delta":{"text":"hi"}}"""))

    decoded match {
      case Right(Some(ConverseStreamOutput.ContentBlockDeltaCase(ContentBlockDeltaEvent(delta, index)))) =>
        assertEquals(delta, ContentBlockDelta.TextCase("hi"): ContentBlockDelta)
        assertEquals(index, NonNegativeInteger(0))
      case other => fail(s"expected a ContentBlockDeltaCase but got $other")
    }
  }

  test("a known event holding an unknown member of a nested union is an UndecodableEvent, not skipped") {
    val compiled = compiledDecoder(ConverseStream.streamedOutput.get.schema)

    compiled(event("contentBlockDelta", """{"contentBlockIndex":0,"delta":{"somethingNew":{}}}""")) match {
      case Left(error: UndecodableEvent) => assertEquals(error.eventType, "contentBlockDelta")
      case other                         => fail(s"expected UndecodableEvent but got $other")
    }
  }

  test("a modeled Bedrock exception is returned as the generated error") {
    val compiled = compiledDecoder(ConverseStream.streamedOutput.get.schema)

    val result = compiled(
      frame(":message-type" -> StringValue("exception"), ":exception-type" -> StringValue("throttlingException"))(
        """{"message":"slow"}"""
      )
    )

    assertEquals(result.left.map(_.getMessage), Left("slow"): Either[String, Option[ConverseStreamOutput]])
    assert(result.left.exists(_.isInstanceOf[ThrottlingException]), clue(result))
  }

  test("a non-union streaming schema has no union to compile") {
    assert(EventUnionDecoder.unionOf(Schema.bytes).isEmpty)
  }

  test("unsupportedFeatures reports @eventHeader and names the member") {
    val problems = EventUnionDecoder.unsupportedFeatures(HeaderedEvents.schema)

    assert(problems.exists(p => p.contains("headered") && p.contains("@eventHeader")), clue(problems))
  }

  test("unsupportedFeatures reports @eventPayload and names the member") {
    val problems = EventUnionDecoder.unsupportedFeatures(PayloadEvents.schema)

    assertEquals(problems.size, 1)
    assert(problems.head.contains("payloaded") && problems.head.contains("@eventPayload"), clue(problems))
  }

  test("a member with both traits reports both") {
    assertEquals(EventUnionDecoder.unsupportedFeatures(HeaderedEvents.schema).size, 2)
  }

  test("an empty event payload decodes as the empty object") {
    assertEquals(thingEvents(event("thingDeleted", "")), Right(ThingEvents.ThingDeletedCase(ThingDeleted(None)).some))
  }

  test("an empty exception payload decodes as the empty error") {
    thingEvents(
      frame(":message-type" -> StringValue("exception"), ":exception-type" -> StringValue("slowDown"))()
    ) match {
      case Left(error: SlowDown) => assertEquals(error.message, None)
      case other                 => fail(s"expected SlowDown but got $other")
    }
  }

  test("unsupportedFeatures is empty for supported unions") {
    assertEquals(EventUnionDecoder.unsupportedFeatures(ThingEvents.schema), Nil)
    assertEquals(EventUnionDecoder.unsupportedFeatures(ConverseStream.streamedOutput.get.schema), Nil)
  }
}
