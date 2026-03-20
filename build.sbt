name := "scala-log-analyzer"
version := "0.1"
scalaVersion := "2.12.18"

val sparkVersion = "3.5.0"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"      % sparkVersion,
  "org.apache.spark" %% "spark-sql"       % sparkVersion,
  // scalatest — equivalent to Python's pytest
  "org.scalatest"    %% "scalatest"       % "3.2.17" % Test,
  // logback provides the concrete slf4j implementation (like Python's logging handlers)
  "ch.qos.logback"   %  "logback-classic" % "1.2.13",
  // Typesafe Config — reads application.conf from classpath
  // Python equivalent: pydantic-settings / dynaconf loading from .env or config files
  "com.typesafe"     %  "config"          % "1.4.3"
)

// Spark needs its own forked JVM to avoid classpath conflicts with sbt
fork := true

// Java 17 locks down internal JDK APIs that Spark 3.x still accesses.
// These flags re-open them to the unnamed (Spark) classloader.
// Without these, you get IllegalAccessError on sun.nio.ch.DirectBuffer.
// Python equivalent: there's no equivalent — this is a JVM module system concern.
val sparkJavaOpts = Seq(
  "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

javaOptions      ++= sparkJavaOpts  // applied to sbt run (forked)
Test / javaOptions ++= sparkJavaOpts  // applied to sbt test (forked)