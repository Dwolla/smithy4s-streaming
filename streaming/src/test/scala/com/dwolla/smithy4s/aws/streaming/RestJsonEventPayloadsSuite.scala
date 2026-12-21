package com.dwolla.smithy4s.aws.streaming

import com.amazonaws.bedrockruntime.BedrockRuntimeOperation.ConverseStream
import com.dwolla.smithy4s.aws.eventstream.HeaderValue.StringValue
import com.dwolla.smithy4s.aws.eventstream.{Frame, Header}
import com.dwolla.smithy4s.streaming.EventUnionDecoder
import munit.FunSuite
import scodec.bits.ByteVector

class RestJsonEventPayloadsSuite extends FunSuite {
  test(
    "event payloads decode with the shared rest-JSON configuration, which tolerates null tagged-union alternatives"
  ) {
    val compiled =
      EventUnionDecoder
        .unionOf(ConverseStream.streamedOutput.get.schema)
        .map(EventUnionDecoder.compile(_, RestJsonStreamingCodecs.restJsonPayloadCodecs.decoders))
        .getOrElse(fail("the schema is not a union"))

    val decoded = compiled(
      Frame(
        Vector(Header(":message-type", StringValue("event")), Header(":event-type", StringValue("contentBlockDelta"))),
        ByteVector.view("""{"contentBlockIndex":0,"delta":{"text":"hi","toolUse":null}}""".getBytes("UTF-8"))
      )
    )

    assert(decoded.isRight, clue(decoded))
  }
}
