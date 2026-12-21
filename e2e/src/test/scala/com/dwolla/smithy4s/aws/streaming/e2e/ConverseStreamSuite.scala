package com.dwolla.smithy4s.aws.streaming.e2e

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.amazonaws.bedrockruntime.*
import com.dwolla.smithy4s.aws.streaming.AwsStreamingClient
import munit.CatsEffectSuite
import org.http4s.ember.client.EmberClientBuilder
import smithy4s.aws.{AwsEnvironment, AwsRegion}

import scala.concurrent.duration.*

/** Calls the real Bedrock Runtime `ConverseStream`. Needs `AWS_REGION`, `BEDROCK_MODEL_ID`, and AWS
  * credentials the default provider chain can find. Missing configuration fails every test rather
  * than skipping it.
  */
class ConverseStreamSuite extends CatsEffectSuite {
  override def munitIOTimeout: FiniteDuration = 2.minutes

  private def requiredEnv(name: String): IO[String] =
    IO.delay(sys.env.get(name).filter(_.nonEmpty)).flatMap {
      _.liftTo[IO](
        new IllegalStateException(s"Set the $name environment variable to run the end-to-end tests; see the README.")
      )
    }

  private def bedrock: Resource[IO, BedrockRuntimeGen[AwsStreamingClient.AwsStreamingCall[IO]#Kind5]] =
    for {
      region <- requiredEnv("AWS_REGION").toResource
      client <- EmberClientBuilder.default[IO].build
      env <- AwsEnvironment.default(client, AwsRegion(region))
      bedrock <- AwsStreamingClient(BedrockRuntime, env)
    } yield bedrock

  private def pingPrompt(modelId: String) =
    ConversationalModelId(modelId) -> List(
      Message(ConversationRole.USER, List(ContentBlock.text("Reply with exactly the word: pong")))
    )

  private def deltaText(event: ConverseStreamOutput): Option[String] =
    event.project.contentBlockDelta.flatMap(_.delta.project.text)

  test("streams a short reply") {
    requiredEnv("BEDROCK_MODEL_ID").flatMap { modelId =>
      val (model, messages) = pingPrompt(modelId)
      bedrock.flatMap(_.converseStream(model, messages = messages.some)).use(_.events.compile.toList).map { events =>
        val text = events.flatMap(deltaText(_).toList)
        assert(text.nonEmpty, s"expected at least one text delta in $events")
        assert(
          text.mkString.toLowerCase.contains("pong"),
          s"expected the reply to contain 'pong', got ${text.mkString}"
        )
        assert(events.exists(_.project.messageStop.isDefined), s"expected a MessageStop event in $events")
      }
    }
  }

  test("an invalid model ID raises the operation's ValidationException before the stream starts") {
    bedrock
      .flatMap(_.converseStream(ConversationalModelId("not-a-model!"), messages = pingPrompt("x")._2.some))
      .use(_ => IO.unit)
      .attempt
      .map {
        case Left(_: ValidationException) => ()
        case other                        => fail(s"expected a ValidationException, got $other")
      }
  }

  test("a request that stops reading after the first delta releases cleanly") {
    requiredEnv("BEDROCK_MODEL_ID").flatMap { modelId =>
      val (model, messages) = pingPrompt(modelId)
      bedrock
        .flatMap(_.converseStream(model, messages = messages.some))
        .use { response =>
          response.events.mapFilter(deltaText).take(1).compile.toList
        }
        .map(firstDelta => assertEquals(firstDelta.size, 1))
    }
  }
}
