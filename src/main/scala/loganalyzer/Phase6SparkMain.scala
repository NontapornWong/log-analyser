package loganalyzer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.slf4j.LoggerFactory
import loganalyzer.config.AppConfig
import loganalyzer.parsers.CsvLogLoader
import loganalyzer.transformers.LogTransformer
import loganalyzer.reporters.Reporter

// Phase 6 entry point — production-ready pipeline
// Differences from Phase 5:
//   1. All paths/settings come from AppConfig (application.conf), not hardcoded strings
//   2. CsvLogLoader splits good vs corrupt rows — corrupt rows are logged and saved
//   3. SparkSession is configured entirely from AppConfig.spark
//
// To override a setting without changing code:
//   sbt -Dlog-analyzer.thresholds.slow-ms=200 "runMain loganalyzer.Phase6SparkMain"
object Phase6SparkMain {

  private val logger = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {

    // SparkSession config from application.conf — no hardcoded strings in code
    val spark = SparkSession.builder()
      .appName(AppConfig.spark.appName)
      .master(AppConfig.spark.master)
      .getOrCreate()
    spark.sparkContext.setLogLevel(AppConfig.spark.logLevel)
    logger.info("SparkSession started")

    // ── Ingest with corrupt record handling ───────────────────────────────────
    // CsvLogLoader returns (goodDf, corruptDf) — we decide what to do with each
    val (logDf, corruptDf) = CsvLogLoader.load(spark, AppConfig.input.logsPath)

    val corruptCount = corruptDf.count()
    if (corruptCount > 0) {
      // In production: send to alerting, write to a dead-letter queue, or page oncall
      logger.warn(s"Corrupt records found: $corruptCount — writing to dead-letter path")
      Reporter.writeJson(corruptDf, s"${AppConfig.output.basePath}/corrupt-records")
    }
    logger.info(s"Valid rows: ${logDf.count()}, corrupt rows: $corruptCount")

    // ── Load user metadata ─────────────────────────────────────────────────────
    val userSchema = StructType(Seq(
      StructField("user_id", StringType, nullable = false),
      StructField("name",    StringType, nullable = true),
      StructField("plan",    StringType, nullable = true),
      StructField("region",  StringType, nullable = true)
    ))
    val userDf = spark.read
      .option("header", "true")
      .schema(userSchema)
      .csv(AppConfig.input.usersPath)  // path from config, not hardcoded

    // ── Transform ─────────────────────────────────────────────────────────────
    val enriched      = LogTransformer.enrichWithUserMetadata(logDf, userDf)
    val statusDist    = LogTransformer.statusCodeDistribution(logDf)
    val errors        = LogTransformer.errorRequests(logDf)
    val endpointRanks = LogTransformer.rankEndpointsByResponseTime(logDf)

    // threshold from config — change without recompiling
    val slowMs = AppConfig.thresholds.slowMs
    logger.info(s"Slow request threshold: ${slowMs}ms (from application.conf)")
    val slowReqs = LogTransformer.slowRequests(logDf, slowMs)

    // ── Write ─────────────────────────────────────────────────────────────────
    val base = AppConfig.output.basePath

    Reporter.writePartitionedParquet(enriched,      s"$base/enriched-logs",            "status_code")
    Reporter.writeCsv(statusDist,                   s"$base/reports/status-codes")
    Reporter.writeJson(errors,                      s"$base/reports/errors")
    Reporter.writeCsv(endpointRanks,                s"$base/reports/endpoint-rankings")
    Reporter.writeCsv(slowReqs,                     s"$base/reports/slow-requests")

    logger.info(s"All outputs written to: $base/")

    // ── Console summary ───────────────────────────────────────────────────────
    Reporter.printSummary(statusDist,    "Status Code Distribution")
    Reporter.printSummary(endpointRanks, "Endpoint Rankings (slowest first)")
    Reporter.printSummary(LogTransformer.errorsByPlan(enriched), "Errors by User Plan")

    spark.stop()
    logger.info("Done")
  }
}
