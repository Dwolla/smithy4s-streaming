# smithy4s-streaming

AWS event-stream support for [smithy4s](https://disneystreaming.github.io/smithy4s/) clients. Call AWS operations
whose responses are `application/vnd.amazon.eventstream` streams (Bedrock Runtime's `ConverseStream`, for example)
and consume the events as an fs2 `Stream`. smithy4s's own AWS client doesn't support these operations; this library
adds them, and delegates every other operation of the service to the stock smithy4s client.

Work in progress; not yet published.

## Modules

| Artifact | Contents |
| --- | --- |
| `com.dwolla::smithy4s-aws-eventstream` | The `application/vnd.amazon.eventstream` binary framing as fs2 pipes. Depends only on fs2 and scodec-bits. |
| `com.dwolla::smithy4s-streaming-core` | Protocol-neutral failure types, streamed response, and event decoding shared by event-stream clients. Frames come from the eventstream module, and event payloads are JSON (smithy4s-json). |
| `com.dwolla::smithy4s-aws-streaming` | `AwsStreamingClient`, which turns a smithy4s AWS service into an algebra whose streamed operations return their events. |

All three are built for Scala 2.13 and 3 (JVM only). The coordinates above are the planned ones; the first release has
not been published yet.

## Usage

The example below uses the Ember client, so it needs `org.http4s::http4s-ember-client` on the classpath. Any other
http4s client works the same way.

```scala
import cats.effect.IO
import cats.syntax.all.*
import com.amazonaws.bedrockruntime.*
import com.dwolla.smithy4s.aws.streaming.AwsStreamingClient
import org.http4s.ember.client.EmberClientBuilder
import smithy4s.aws.{AwsEnvironment, AwsRegion}

val bedrock =
  for {
    client <- EmberClientBuilder.default[IO].build
    env <- AwsEnvironment.default(client, AwsRegion.US_WEST_2)
    bedrock <- AwsStreamingClient(BedrockRuntime, env)
  } yield bedrock

val prompt = List(Message(ConversationRole.USER, List(ContentBlock.text("Say hello"))))

val reply: IO[String] =
  bedrock
    .flatMap(_.converseStream(ConversationalModelId("<model-id>"), messages = Some(prompt)))
    .use { response =>
      response.events
        .mapFilter(_.project.contentBlockDelta.flatMap(_.delta.project.text))
        .compile
        .string
    }
```

`AwsStreamingClient(service, awsEnv)` returns a `Resource` of the service algebra. Each operation returns a
`Resource[F, StreamingResponse[F, O, SO]]`, where `output` holds the members that travel in the response status
and headers and `events` is the stream of events.

- The `Resource` holds the HTTP response open. Consume `events` inside `use`; releasing the `Resource`, whether by
  completing, failing, or being cancelled, releases the connection. `events` can be run once.
- The event-stream format has no end-of-stream message. `events` completes normally when the body ends on a frame
  boundary, so a protocol that defines a final event (Bedrock's `MessageStop` and `Metadata`, for example) has to be
  checked for by the caller. A body cut inside a frame fails with `EventStreamDecodingFailure.TruncatedStream`
  (from the `smithy4s-aws-eventstream` module). Other malformed bytes (a CRC mismatch, an invalid length, malformed
  headers, an unknown header type) fail the stream with an `EventStreamDecodingFailure` from that module too, which
  is not a `StreamingError`.
- `events` skips an event whose type the operation's model doesn't know, because a service can add event types that
  a client built from an older model can't decode. Everything else that can't be understood still fails the stream: an
  unknown exception type, an unknown message type, a missing or wrongly typed header, and a known event whose payload
  doesn't decode.
- Modeled errors that arrive as `exception` frames fail `events` with the operation's error; errors that arrive as
  the HTTP response fail the `Resource` before the stream starts.
- Operations without a streamed output are delegated to smithy4s's `AwsClient`; their `events` stream is empty.
- The `AwsEnvironment`'s `httpClient` is used as given, plus SigV4 signing, so you control logging and tracing
  middleware. Its `endpointMiddleware` is applied to streamed operations as it is to the others, requests are signed
  at its `timestamp`, and its `credentials` are evaluated for every request, so rotating credentials work.
- Any region id is accepted.
- `F` needs `Async` and `Compression`, because the stock smithy4s client that handles the other operations requires
  them.

## Generating the client

This repository publishes no generated clients. Run smithy4s's codegen in your own build against the service's
Smithy model. For Bedrock Runtime, that is the AWS model jar. The jar's transitive dependencies pull in a newer Smithy
than the smithy4s codegen uses, which crashes the codegen, so make the model jar `intransitive()` and pin the Smithy
trait jars it needs to the Smithy version the codegen depends on (check the version with the codegen plugin's own
dependencies). `smithy.rules` must be in `smithy4sAllowedNamespaces`, because the generated Bedrock Runtime code
references the endpoint-rules classes.

```scala
libraryDependencies ++= Seq(
  "software.amazon.api.models" % "bedrock-runtime" % "1.0.23" % Smithy4s intransitive(),
  "software.amazon.smithy" % "smithy-aws-traits" % "1.74.0" % Smithy4s,
  "software.amazon.smithy" % "smithy-rules-engine" % "1.74.0" % Smithy4s,
  "software.amazon.smithy" % "smithy-aws-endpoints" % "1.74.0" % Smithy4s,
  "software.amazon.smithy" % "smithy-aws-smoke-test-model" % "1.74.0" % Smithy4s,
  "software.amazon.smithy" % "smithy-smoke-test-traits" % "1.74.0" % Smithy4s,
),
smithy4sAllowedNamespaces := List("com.amazonaws.bedrockruntime", "smithy.rules"),
```

The `testModels` project in [`build.sbt`](build.sbt) is a working example.

## What is supported

Supported: restJson1 services, with operations whose output is an event stream. Zero-byte event payloads decode as
`{}`.

Not supported:

- Other protocols. Construction fails with `StreamingError.UnsupportedModel` for a service that isn't restJson1 or
  has no `@sigv4` trait; smithy4s's own `AwsClientInitialisationError` covers non-AWS services and protocols it
  doesn't know.
- `@eventHeader` and `@eventPayload` members in the event union, and list-valued `@httpHeader` bindings on a streamed
  operation's input or output. Construction fails with `UnsupportedModel`, listing every problem found.
- Event-stream input, and streaming blobs (input or output). Building the client still succeeds, so a service that
  has such an operation (Bedrock Runtime's bidirectional stream, for example) can be used; calling that operation
  fails with `StreamingError.UnsupportedOperation`.

## End-to-end tests

The `e2e` project runs `ConverseStream` against the real Bedrock Runtime. It isn't aggregated by the root project,
so `sbt test` never runs it; CI only compiles it (`sbt e2e/Test/compile`). Running it needs an AWS account where
the model you pick is enabled, and credentials that smithy4s's default credentials provider
(`AwsEnvironment.default`) can find, such as the standard AWS environment variables:

```sh
AWS_REGION=<region> BEDROCK_MODEL_ID=<model-id> sbt e2e/test
```

Missing `AWS_REGION` or `BEDROCK_MODEL_ID` fails the suite with a message saying what to set.

## Test vectors and attribution

The event-stream decoder's tests use test vectors copied byte-for-byte from the
[aws-sdk-go](https://github.com/aws/aws-sdk-go) repository (archived), which is licensed under the Apache License,
Version 2.0. They live in `eventstream/src/test/resources/aws-sdk-go-eventstream/`, with a `NOTICE.md` and a copy of
the license.

## License

MIT; see [LICENSE](LICENSE).
