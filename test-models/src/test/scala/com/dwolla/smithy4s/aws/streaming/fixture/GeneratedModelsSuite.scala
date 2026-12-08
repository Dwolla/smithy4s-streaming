package com.dwolla.smithy4s.aws.streaming.fixture

import com.amazonaws.bedrockruntime.BedrockRuntime
import munit.FunSuite

class GeneratedModelsSuite extends FunSuite {
  test("Bedrock Runtime ConverseStream has a streamed output") {
    assert(BedrockRuntime.endpoints.exists(e => e.name == "ConverseStream" && e.streamedOutput.isDefined))
  }

  // smithy4s strips the "Service" suffix, so the FixtureService shape generates the Fixture object.
  test("Fixture is signed with SigV4 under the fixture name") {
    assert(Fixture.hints.get(aws.auth.Sigv4).map(_.name).contains("fixture"))
  }

  test("Fixture.StreamThings has a streamed output") {
    assert(Fixture.endpoints.find(_.name == "StreamThings").flatMap(_.streamedOutput).isDefined)
  }

  test("Fixture.UploadThings has a streamed input") {
    assert(Fixture.endpoints.find(_.name == "UploadThings").flatMap(_.streamedInput).isDefined)
  }
}
