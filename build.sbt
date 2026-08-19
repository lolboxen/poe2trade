ThisBuild / scalaVersion := "3.9.0"
ThisBuild / Compile / doc / sources := Seq.empty
ThisBuild / Compile / packageDoc / publishArtifact := false

val PekkoVersion = "2.0.0"
val PekkoHttpVersion = "2.0.1"

lazy val root = rootProject
  .enablePlugins(JavaAppPackaging)
  .settings(
    name := "poe2trade",
    Compile / mainClass := Some("poe.App"),
    libraryDependencies ++= Seq(
      "ch.qos.logback"         %  "logback-classic"      % "1.6.3",
      "org.apache.pekko"       %% "pekko-actor-typed"   % PekkoVersion,
      "org.apache.pekko"       %% "pekko-slf4j"         % PekkoVersion,
      "org.apache.pekko"       %% "pekko-stream"        % PekkoVersion,
      "org.apache.pekko"       %% "pekko-stream-typed"  % PekkoVersion,
      "org.apache.pekko"       %% "pekko-http"          % PekkoHttpVersion,
      "com.typesafe.play"      %% "play-json"            % "2.10.8",
      "net.codingwell"         %% "scala-guice"          % "7.0.0",
      "org.jline"              %  "jline-reader"         % "3.30.16",
      "org.jline"              %  "jline-terminal"       % "3.30.16",
      "org.typelevel"          %% "cats-core"            % "2.13.0"
    )
  )
