package com.dwolla.smithy4s.aws.streaming

import cats.Applicative
import cats.syntax.all.*
import smithy4s.{Blob, Document}
import smithy4s.http.{CaseInsensitive, HttpDiscriminator, HttpResponse}
import smithy4s.json.Json

/** Names the error in a rest-JSON error response, following AWS's documented rules: the
  * `X-Amzn-Errortype` header first, then the body's `__type`, then its `code`. Anything after a `:`
  * is dropped, and a namespace before the last `#` is dropped. A response that names no error,
  * including one whose body is not JSON, is `Undetermined`, which smithy4s turns into an unknown
  * error response carrying the status code.
  */
private[streaming] object RestJsonErrorDiscriminator {
  private val errorTypeHeader = CaseInsensitive("X-Amzn-Errortype")

  def apply[F[_]: Applicative](response: HttpResponse[Blob]): F[HttpDiscriminator] =
    errorName(response)
      .fold[HttpDiscriminator](HttpDiscriminator.Undetermined)(HttpDiscriminator.NameOnly(_))
      .pure[F]

  // A source whose value strips down to an empty name can't name an error member, so it is skipped
  // the same way a missing source is. The body is parsed at most once, and only when the header
  // names nothing.
  private def errorName(response: HttpResponse[Blob]): Option[String] =
    nonEmptyShapeName(response.headers.get(errorTypeHeader).flatMap(_.headOption))
      .orElse(bodyErrorName(response.body))

  private def bodyErrorName(body: Blob): Option[String] =
    Json
      .readDocument(body)
      .toOption
      .collect { case Document.DObject(fields) =>
        List("__type", "code").view.flatMap(field => nonEmptyShapeName(stringField(fields, field))).headOption
      }
      .flatten

  private def stringField(fields: Map[String, Document], field: String): Option[String] =
    fields.get(field).collect { case Document.DString(value) =>
      value
    }

  private def nonEmptyShapeName(errorType: Option[String]): Option[String] =
    errorType.map(shapeName).filter(_.nonEmpty)

  private def shapeName(errorType: String): String = {
    val withoutSuffix = errorType.takeWhile(_ != ':')
    withoutSuffix.substring(withoutSuffix.lastIndexOf('#') + 1)
  }
}
