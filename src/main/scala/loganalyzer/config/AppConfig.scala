package loganalyzer.config

import com.typesafe.config.ConfigFactory

// AppConfig loads application.conf from the classpath at startup.
// All other classes import AppConfig instead of hardcoding values.
//
// Python equivalent:
//   from pydantic_settings import BaseSettings
//   class Settings(BaseSettings):
//       logs_path: str = "src/..."
//   settings = Settings()
//
// Scala note: nested objects here are plain Scala objects (singletons),
// not case classes — they hold only vals, no mutable state.
object AppConfig {

  // ConfigFactory.load() finds application.conf on the classpath automatically.
  // You can override individual keys at runtime:
  //   sbt -Dlog-analyzer.thresholds.slow-ms=200 run
  private val config = ConfigFactory.load()

  object input {
    val logsPath     : String = config.getString("log-analyzer.input.logs-path")
    val usersPath    : String = config.getString("log-analyzer.input.users-path")
    val jsonLogsPath : String = config.getString("log-analyzer.input.json-logs-path")
  }

  object output {
    val basePath: String = config.getString("log-analyzer.output.base-path")
  }

  object thresholds {
    // getInt returns Int directly — no .toInt needed unlike reading from a string env var
    val slowMs: Int = config.getInt("log-analyzer.thresholds.slow-ms")
  }

  object spark {
    val appName  : String = config.getString("log-analyzer.spark.app-name")
    val master   : String = config.getString("log-analyzer.spark.master")
    val logLevel : String = config.getString("log-analyzer.spark.log-level")
  }
}
