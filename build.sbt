ThisBuild / organization := "com.dwolla"
ThisBuild / homepage := Option(url("https://github.com/Dwolla/smithy4s-streaming"))
ThisBuild / tlBaseVersion := "0.1"
ThisBuild / crossScalaVersions := Seq("2.13.18", "3.3.9")
ThisBuild / githubWorkflowScalaVersions := Seq("2.13", "3")
ThisBuild / githubWorkflowOSes := Seq("ubuntu-24.04")
ThisBuild / tlJdkRelease := Option(8)
ThisBuild / githubWorkflowJavaVersions := Seq(JavaSpec.temurin("17"))
ThisBuild / tlFatalWarnings := githubIsWorkflowBuild.value
ThisBuild / tlCiScalafmtCheck := true
ThisBuild / startYear := Option(2026)
ThisBuild / licenses := Seq(License.MIT)
ThisBuild / developers := List(
  Developer(
    "bpholt",
    "Brian Holt",
    "bholt+smithy4s-streaming@dwolla.com",
    url("https://dwolla.com")
  ),
)
ThisBuild / mergifyRequiredJobs ++= Seq("validate-steward")
ThisBuild / mergifyStewardConfig ~= {
  _.map {
    _.withAuthor("dwolla-oss-scala-steward[bot]")
      .withMergeMinors(true)
  }
}
ThisBuild / tlCiReleaseBranches += "main"
// Maven Central rate-limits publishing by egress IP, and Sonatype support can only investigate an
// HTTP 429 when given the IP that was blocked. The lookup must never fail the publish.
ThisBuild / githubWorkflowPublishPreamble += WorkflowStep.Run(
  List(
    "echo \"Runner egress IP: $(curl --silent --show-error --max-time 10 https://checkip.amazonaws.com || echo unknown)\""
  ),
  name = Some("Log runner egress IP"),
)

// sbt-typelevel enables neither -Wnonunit-statement nor, on Scala 3, the full -Wunused:all. Per project
// rather than ThisBuild, so scalaVersion resolves for each project under `++`.
val stricterWarnings = Seq(
  scalacOptions ++= Seq("-Wnonunit-statement") ++
    (if (scalaVersion.value.startsWith("3.")) Seq("-Wunused:all") else Nil)
)

lazy val eventstream = project
  .in(file("eventstream"))
  .settings(stricterWarnings)
  .settings(
    name := "smithy4s-aws-eventstream",
    libraryDependencies ++= Seq(
      "co.fs2" %% "fs2-core" % "3.13.0",
      "org.scodec" %% "scodec-bits" % "1.2.5",
      "org.scalameta" %% "munit" % "1.3.6" % Test,
      "org.scalameta" %% "munit-scalacheck" % "1.3.1" % Test,
      "org.typelevel" %% "munit-cats-effect" % "2.2.1" % Test,
      "io.circe" %% "circe-parser" % "0.14.17" % Test,
    ),
  )

// The version of smithy-model that smithy4s's codegen itself depends on; the Smithy trait jars below
// must match it, or the codegen crashes. A Scala Steward bump of these belongs together with a smithy4s
// bump, so .scala-steward.conf ignores them.
val smithyCodegenVersion = "1.74.0"

lazy val testModels = project
  .in(file("test-models"))
  .enablePlugins(NoPublishPlugin, Smithy4sCodegenPlugin)
  .settings(stricterWarnings)
  .settings(
    name := "smithy4s-streaming-test-models",
    // The AWS model jar's transitive dependencies pull in a newer Smithy than smithy4s's codegen
    // uses, which crashes it (NoSuchMethodError in UnstableTrait). So the model jar is intransitive,
    // and the Smithy trait jars it needs are pinned to the version the codegen itself depends on.
    // The codegen picks the model up directly from the jar on the Smithy4s configuration; no
    // smithy4sInputDirs extraction is needed. "smithy.rules" must be allowed because the generated
    // Bedrock Runtime code references the endpoint-rules classes.
    libraryDependencies ++= Seq(
      ("software.amazon.api.models" % "bedrock-runtime" % "1.0.23" % Smithy4s).intransitive(),
      "software.amazon.smithy" % "smithy-aws-traits" % smithyCodegenVersion % Smithy4s,
      "software.amazon.smithy" % "smithy-rules-engine" % smithyCodegenVersion % Smithy4s,
      "software.amazon.smithy" % "smithy-aws-endpoints" % smithyCodegenVersion % Smithy4s,
      "software.amazon.smithy" % "smithy-aws-smoke-test-model" % smithyCodegenVersion % Smithy4s,
      "software.amazon.smithy" % "smithy-smoke-test-traits" % smithyCodegenVersion % Smithy4s,
      "com.disneystreaming.smithy4s" %% "smithy4s-core" % smithy4sVersion.value,
      "com.disneystreaming.smithy4s" %% "smithy4s-aws-kernel" % smithy4sVersion.value,
      "org.scalameta" %% "munit" % "1.3.6" % Test,
    ),
    smithy4sAllowedNamespaces := List(
      "com.amazonaws.bedrockruntime",
      "smithy.rules",
      "com.dwolla.smithy4s.aws.streaming.fixture",
    ),
  )

// The protocol-neutral parts of event-stream clients: failure types, the streamed response, and event
// decoding. Nothing here may depend on AWS, so a non-AWS client or server can use it.
lazy val core = project
  .in(file("core"))
  .dependsOn(eventstream % "compile->compile;test->test", testModels % Test)
  .settings(stricterWarnings)
  .settings(
    name := "smithy4s-streaming-core",
    libraryDependencies ++= Seq(
      "com.disneystreaming.smithy4s" %% "smithy4s-http4s-kernel" % smithy4sVersion.value,
      "com.disneystreaming.smithy4s" %% "smithy4s-json" % smithy4sVersion.value,
      // Matches the http4s version the rest of the build resolves.
      "org.http4s" %% "http4s-client" % "0.23.36",
      "org.scalameta" %% "munit" % "1.3.6" % Test,
      "org.scalameta" %% "munit-scalacheck" % "1.3.1" % Test,
    ),
  )

lazy val streaming = project
  .in(file("streaming"))
  .dependsOn(core % "compile->compile;test->test", eventstream % "compile->compile;test->test", testModels % Test)
  .settings(stricterWarnings)
  .settings(
    name := "smithy4s-aws-streaming",
    libraryDependencies ++= Seq(
      "com.disneystreaming.smithy4s" %% "smithy4s-aws-http4s" % smithy4sVersion.value,
      "com.disneystreaming.smithy4s" %% "smithy4s-json" % smithy4sVersion.value,
      "com.magine" %% "http4s-aws" % "6.7.0",
      "org.scalameta" %% "munit" % "1.3.6" % Test,
      "org.scalameta" %% "munit-scalacheck" % "1.3.1" % Test,
      "org.typelevel" %% "munit-cats-effect" % "2.2.1" % Test,
      "org.typelevel" %% "cats-effect-testkit" % "3.7.1" % Test,
    ),
  )

// Calls real Bedrock, so the root does not aggregate it and CI's `test` never runs it. CI only
// compiles it (below), so it can't rot. Run it with `sbt e2e/test`; see the README.
lazy val e2e = project
  .in(file("e2e"))
  .enablePlugins(NoPublishPlugin)
  .dependsOn(streaming, testModels)
  .settings(stricterWarnings)
  .settings(
    name := "smithy4s-streaming-e2e",
    libraryDependencies ++= Seq(
      // Matches the http4s version the rest of the build resolves.
      "org.http4s" %% "http4s-ember-client" % "0.23.36" % Test,
      "org.scalameta" %% "munit" % "1.3.6" % Test,
      "org.typelevel" %% "munit-cats-effect" % "2.2.1" % Test,
    ),
  )

// The root does not aggregate e2e, so the formatting check sbt-typelevel adds does not cover it.
ThisBuild / githubWorkflowBuild ++= Seq(
  WorkflowStep.Sbt(List("e2e/scalafmtCheck", "e2e/Test/scalafmtCheck"), name = Some("Check e2e test formatting")),
  WorkflowStep.Sbt(List("e2e/Test/compile"), name = Some("Compile end-to-end tests")),
)

lazy val root = tlCrossRootProject
  .aggregate(eventstream, core, streaming, testModels)
  .settings(name := "smithy4s-streaming")
  .enablePlugins(NoPublishPlugin)
