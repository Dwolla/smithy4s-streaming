package com.dwolla.smithy4s.aws.streaming

import cats.MonadThrow
import cats.syntax.all.*
import org.http4s.Request
import smithy4s.Blob
import smithy4s.client.UnaryClientCodecs
import smithy4s.codecs.Encoder
import smithy4s.http.*
import smithy4s.http4s.kernel.fromSmithy4sHttpRequest
import smithy4s.interopcats.*
import smithy4s.json.{Json, JsonPayloadCodecCompiler}

private[streaming] object RestJsonStreamingCodecs {

  /** The JSON configuration AWS rest-JSON services need, shared by request bodies, error bodies,
    * and event payloads so there is one source of truth.
    */
  val restJsonPayloadCodecs: JsonPayloadCodecCompiler =
    Json.payloadCodecs.withJsoniterCodecCompiler(
      Json.jsoniter
        .withInfinitySupport(true)
        .withFlexibleCollectionsSupport(true)
        .withHintMask(aws.protocols.RestJson1.protocol.hintMask)
        .withMaxArity(Int.MaxValue)
        .withLenientTaggedUnionDecoding
    )

  private def nullToEmptyObject(blob: Blob): Blob =
    if (blob.sameBytesAs(Json.NullBlob)) Json.EmptyObjectBlob else blob

  def make[F[_]: MonadThrow](baseUri: HttpUri): UnaryClientCodecs.Make[F, Request[F], HttpResponse[Blob]] =
    HttpUnaryClientCodecs
      .builder[F]
      .withBodyEncoders(restJsonPayloadCodecs.encoders.mapK(Encoder.andThenK(nullToEmptyObject)))
      .withSuccessBodyDecoders(restJsonPayloadCodecs.decoders)
      .withErrorBodyDecoders(restJsonPayloadCodecs.decoders)
      .withErrorDiscriminator(RestJsonErrorDiscriminator(_))
      // The public Metadata.Encoder and Decoder, not the Aws variants the stock AwsClient uses, which
      // are private to smithy4s. They differ in small ways: the Aws encoder (awsHeaderEncoding) comma-joins list
      // headers and drops empty-string headers, and the Aws decoder accepts NaN and Infinity in
      // headers. None of the streamed-output operations rely on those, so don't "clean this up"
      // into private API.
      .withMetadataDecoders(Metadata.Decoder)
      .withMetadataEncoders(Metadata.Encoder)
      .withRawStringsAndBlobsPayloads
      .withSmithyPathEncoding(true)
      .withRequestMediaType("application/json")
      // The response is an event stream, so ask for one; Bedrock Runtime accepts this value.
      .withAcceptMediaType("application/vnd.amazon.eventstream")
      .withBaseRequest(_ => HttpRequest(HttpMethod.POST, baseUri, Map.empty, Blob.empty).pure[F])
      .withRequestTransformation(fromSmithy4sHttpRequest[F](_, encodePathSegments = false).pure[F])
      .build()
}
