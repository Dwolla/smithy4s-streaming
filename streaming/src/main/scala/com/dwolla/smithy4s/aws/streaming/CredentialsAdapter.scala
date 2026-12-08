package com.dwolla.smithy4s.aws.streaming

import cats.Functor
import cats.syntax.all.*
import com.magine.http4s.aws.Credentials.{AccessKeyId, SecretAccessKey, SessionToken}
import com.magine.http4s.aws.{Credentials, CredentialsProvider}
import smithy4s.aws.AwsEnvironment

/** Lets http4s-aws sign with the credentials of a smithy4s [[smithy4s.aws.AwsEnvironment]]. The
  * environment's credentials effect is evaluated on every request, so credentials that rotate are
  * picked up without rebuilding anything.
  */
private[streaming] object CredentialsAdapter {
  def apply[F[_]: Functor](awsEnv: AwsEnvironment[F]): CredentialsProvider[F] =
    new CredentialsProvider[F] {
      override def credentials: F[Credentials] =
        awsEnv.credentials.map { creds =>
          Credentials(
            AccessKeyId(creds.accessKeyId),
            SecretAccessKey(creds.secretAccessKey),
            creds.sessionToken.map(SessionToken(_))
          )
        }
    }
}
