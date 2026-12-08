package com.dwolla.smithy4s.aws.streaming

import cats.MonadThrow
import cats.data.{NonEmptyChain, Validated, ValidatedNec}
import cats.effect.syntax.all.*
import cats.effect.{Async, Concurrent, MonadCancelThrow, Resource}
import cats.syntax.all.*
import com.dwolla.smithy4s.streaming.StreamingError.*
import com.dwolla.smithy4s.streaming.{EventUnionDecoder, StreamingOperation, StreamingResponse}
import com.magine.aws.Region
import com.magine.http4s.aws.headers.`X-Amz-Date`
import com.magine.http4s.aws.{AwsServiceName, AwsSigningClient}
import fs2.Stream
import fs2.compression.Compression
import fs2.hashing.Hashing
import org.http4s.client.Client
import smithy4s.aws.{AwsClient, AwsEnvironment}
import smithy4s.http.{HttpUri, HttpUriScheme}
import smithy4s.kinds.PolyFunction5
import smithy4s.schema.{Schema, StreamingSchema}
import smithy4s.{Endpoint, Service, Timestamp}

import java.time.Instant
import scala.annotation.tailrec

/** Calls AWS operations whose responses are event streams, alongside the service's ordinary
  * operations, through one smithy4s algebra value.
  */
object AwsStreamingClient {

  /** What every operation of the algebra returns: a `Resource` holding the response open. For an
    * operation without a streamed output, `events` is empty.
    */
  type AwsStreamingCall[F[_]] = {
    type Kind5[I, E, O, SI, SO] = Resource[F, StreamingResponse[F, O, SO]]
  }

  /** Builds the algebra for a restJson1 AWS service.
    *
    *  - '''Operations.''' An operation whose output is an event stream runs through this library:
    *    it is SigV4-signed and its response is decoded frame by frame into the operation's event
    *    union. Every other operation is delegated to smithy4s's stock `AwsClient`, so a single value
    *    serves the whole service. An operation with an event-stream or streaming-blob input, or a
    *    streaming-blob output, can't be run: calling it raises
    *    [[com.dwolla.smithy4s.streaming.StreamingError.UnsupportedOperation]], so a service that has such an operation
    *    (Bedrock Runtime's bidirectional stream, for example) can still be built.
    *  - '''Construction.''' The `Resource` fails with smithy4s's own `AwsClientInitialisationError`
    *    when the service isn't an AWS service or uses a protocol smithy4s doesn't know. It fails with
    *    [[com.dwolla.smithy4s.streaming.StreamingError.UnsupportedModel]], carrying every problem found, when the service lacks
    *    the `sigv4` trait, isn't restJson1, or has a streamed-output operation that binds a
    *    list-valued `@httpHeader`, `@eventHeader`, or `@eventPayload` member, which would otherwise
    *    be mishandled. The region is read once, at construction, because signing uses a fixed region.
    *    Any region id is accepted, including ones newer than the library.
    *  - '''Credentials.''' `awsEnv.credentials` is evaluated again for every request, so credentials
    *    that rotate are picked up. Nothing is evaluated at construction.
    *  - '''Response lifetime.''' The `Resource` an operation returns holds the HTTP response open.
    *    Releasing it, whether by completing, failing, or being cancelled, releases the connection.
    *    `events` reads the response body, so it must be consumed inside `use`, and it can be run
    *    once.
    *  - '''Terminal events.''' `events` completes normally when the body ends on a frame boundary.
    *    The event-stream format has no end-of-stream message, so a protocol that defines a final
    *    event must be checked for by the caller: a connection closed cleanly before that event looks
    *    the same as a finished stream. A body cut inside a frame fails with `TruncatedStream`.
    *  - '''HTTP client.''' `awsEnv.httpClient` is used as given, with SigV4 signing added and nothing
    *    else, so callers control logging and tracing middleware. `awsEnv.endpointMiddleware` is applied
    *    to streamed operations as it is to the others, and requests are signed at `awsEnv.timestamp`.
    *  - '''Type classes.''' `Async` and `Compression` are required because the stock `AwsClient` that
    *    handles the other operations requires them. Signing needs `Hashing`, which is derived from
    *    `Async`.
    */
  def apply[Alg[_[_, _, _, _, _]], F[_]: Async: Compression]
    (service: Service[Alg], awsEnv: AwsEnvironment[F]): Resource[F, Alg[AwsStreamingCall[F]#Kind5]] =
    for {
      stock <- AwsClient(service, awsEnv)
      region <- awsEnv.region.map(awsRegion => Region(awsRegion.value)).toResource
      model <- validate[Alg, F](service, region).leftMap(new UnsupportedModel(_)).liftTo[F].toResource
    } yield {
      implicit val hashing: Hashing[F] = Hashing.forSync[F]
      val signingClient = signedAt(
        awsEnv.timestamp,
        AwsSigningClient(CredentialsAdapter(awsEnv), region, model.signingName)(awsEnv.httpClient)
      )
      algebra[Alg, F](service, stock, prepare(service, awsEnv, signingClient, model.streaming))
    }

  private type Streaming[F[_]] = Vector[Option[StreamingOperation[F, ?, ?, ?, ?]]]

  private final case class Model[F[_]](signingName: AwsServiceName, streaming: Streaming[F])

  /** A streaming operation, with the client it runs on: the signing client wrapped in the environment's endpoint middleware, as the stock client does.
    */
  private final case class Prepared[F[_], I, E, O, SO](operation: StreamingOperation[F, I, E, O, SO], client: Client[F])

  private def prepare[Alg[_[_, _, _, _, _]], F[_]](
                                                    service: Service[Alg],
                                                    awsEnv: AwsEnvironment[F],
                                                    signingClient: Client[F],
                                                    streaming: Streaming[F],
  ): Vector[Option[Prepared[F, ?, ?, ?, ?]]] =
    streaming.zip(service.endpoints).map { case (operation, endpoint) =>
      operation.map(preparedWith(_, awsEnv.endpointMiddleware.prepare(service)(endpoint)(signingClient)))
    }

  private def preparedWith[F[_], I, E, O, SO]
    (operation: StreamingOperation[F, I, E, O, SO], client: Client[F]): Prepared[F, I, E, O, SO] =
    Prepared(operation, client)

  /** http4s-aws takes the signing time from the request's `X-Amz-Date` header, when it has one.
    */
  private def signedAt[F[_]: MonadCancelThrow](timestamp: F[Timestamp], signing: Client[F]): Client[F] =
    Client { request =>
      timestamp.toResource.flatMap { now =>
        signing.run(request.putHeaders(`X-Amz-Date`(Instant.ofEpochSecond(now.epochSecond, now.nano.toLong))))
      }
    }

  /** Every problem with the service, so a caller fixes them all at once.
    */
  private def validate[Alg[_[_, _, _, _, _]], F[_]: Concurrent]
    (service: Service[Alg], region: Region): Either[NonEmptyChain[String], Model[F]] = {
    // The stock client, built first, has already rejected a service without the aws.api#service trait.
    val endpointPrefix = service.hints.get(_root_.aws.api.Service).flatMap(_.endpointPrefix)

    val signingName =
      service.hints
        .get(_root_.aws.auth.Sigv4)
        .map(sigv4 => AwsServiceName(sigv4.name))
        .toValidNec("the service has no aws.auth#sigv4 trait")
    val isRestJson1 =
      Validated.condNec(
        service.hints.has(_root_.aws.protocols.RestJson1),
        (),
        "the service is not restJson1, the only protocol supported"
      )
    val streaming =
      service.endpoints.toVector.traverse(new StreamingOperations[F](region, endpointPrefix).compile(_))

    (signingName, isRestJson1, streaming).mapN((name, _, operations) => Model(name, operations)).toEither
  }

  private final class StreamingOperations[F[_]: Concurrent](region: Region, endpointPrefix: Option[String]) {
    def compile[Op[_, _, _, _, _], I, E, O, SI, SO]
      (endpoint: Endpoint[Op, I, E, O, SI, SO]): ValidatedNec[String, Option[StreamingOperation[F, ?, ?, ?, ?]]] =
      endpoint.streamedOutput match {
        case Some(streamedOutput) if endpoint.streamedInput.isEmpty =>
          val eventSchema = streamedOutput.schema
          EventUnionDecoder.unionOf(eventSchema) match {
            case None        => None.validNec // a streaming blob: calling the operation fails instead
            case Some(union) =>
              val decodeEvent = EventUnionDecoder.compile(union, RestJsonStreamingCodecs.restJsonPayloadCodecs.decoders)
              val problems =
                (listHeaderProblems("input", endpoint.input) ++
                  listHeaderProblems("output", endpoint.output) ++
                  EventUnionDecoder.unsupportedFeatures(eventSchema))
                  .map(problem => s"operation ${endpoint.id.name}: $problem")
              NonEmptyChain.fromSeq(problems) match {
                case Some(found) => found.invalid
                case None        =>
                  val codecs = RestJsonStreamingCodecs
                    .make[F](baseUri(region, endpointPrefix.getOrElse(endpoint.id.name)))
                    .apply(endpoint.schema)
                  new StreamingOperation[F, I, E, O, SO](codecs, decodeEvent).some.valid
              }
          }
        case _ => None.validNec
      }
  }

  /** Built the way smithy4s's stock client builds it.
    */
  private def baseUri(region: Region, endpointPrefix: String): HttpUri =
    HttpUri(HttpUriScheme.Https, s"$endpointPrefix.${region.id}.amazonaws.com", None, IndexedSeq.empty, Map.empty, None)

  /** The stream decoder can't see list-valued headers, whose splitting differs between smithy4s's metadata codecs.
    */
  private def listHeaderProblems(role: String, schema: Schema[?]): List[String] =
    EventUnionDecoder.underlying(schema) match {
      case Schema.StructSchema(_, _, fields, _) =>
        fields.toList.collect {
          case field if field.hints.has(smithy.api.HttpHeader) && isCollection(field.schema) =>
            s"$role binds list-valued @httpHeader member '${field.label}'"
        }
      case _ => Nil
    }

  @tailrec
  private def isCollection(schema: Schema[?]): Boolean =
    EventUnionDecoder.underlying(schema) match {
      case Schema.CollectionSchema(_, _, _, _) => true
      case Schema.OptionSchema(inner)          => isCollection(inner)
      case _                                   => false
    }

  private def unsupportedReason
    (streamedInput: Option[StreamingSchema[?]], streamedOutput: Option[StreamingSchema[?]]): Option[String] =
    streamedInput
      .map(input =>
        if (EventUnionDecoder.unionOf(input.schema).isDefined) "event-stream input" else "streaming blob input"
      )
      .orElse(streamedOutput.map(_ => "streaming blob output"))

  /** Dispatches each operation to its precompiled streaming operation, to a call-time failure, or to the stock client.
    */
  private def algebra[Alg[_[_, _, _, _, _]], F[_]: MonadThrow](
                                                                service: Service[Alg],
                                                                stock: Alg[smithy4s.kinds.Kind1[F]#toKind5],
                                                                streaming: Vector[Option[Prepared[F, ?, ?, ?, ?]]],
  ): Alg[AwsStreamingCall[F]#Kind5] = {
    val stockOperations = service.toPolyFunction[smithy4s.kinds.Kind1[F]#toKind5](stock)

    service.fromPolyFunction[AwsStreamingCall[F]#Kind5](
      new PolyFunction5[service.Operation, AwsStreamingCall[F]#Kind5] {
        def apply[I, E, O, SI, SO]
          (operation: service.Operation[I, E, O, SI, SO]): Resource[F, StreamingResponse[F, O, SO]] = {
          // Each entry was compiled from the endpoint at the same ordinal, so its type parameters are this operation's.
          val compiled = streaming(service.ordinal(operation)).asInstanceOf[Option[Prepared[F, I, E, O, SO]]]
          compiled match {
            case Some(prepared) => prepared.operation(prepared.client, service.input(operation))
            case None           =>
              val endpoint = service.endpoint(operation)
              unsupportedReason(endpoint.streamedInput, endpoint.streamedOutput) match {
                case Some(reason) =>
                  new UnsupportedOperation(endpoint.id, reason).raiseError[F, StreamingResponse[F, O, SO]].toResource
                case None =>
                  val output: F[O] = stockOperations(operation)
                  output.toResource.map(StreamingResponse[F, O, SO](_, Stream.empty))
              }
          }
        }
      }
    )
  }
}
