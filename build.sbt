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

lazy val root = tlCrossRootProject
  .aggregate(eventstream)
  .settings(name := "smithy4s-streaming")
  .enablePlugins(NoPublishPlugin)
