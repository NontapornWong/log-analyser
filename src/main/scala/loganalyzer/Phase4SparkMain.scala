package loganalyzer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.col
import org.slf4j.LoggerFactory
import loganalyzer.transformers.LogTransformer
import loganalyzer.reporters.Reporter

// Phase 4 entry point — window functions, joins, and UDFs
// Builds on SparkMain (Phase 2) by adding analytical transforms that answer
// real business questions from the enriched log + user metadata dataset.
object Phase4SparkMain {

  private val logger = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("LogAnalyzer-Phase4")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession started")

    // ── Load log data (same schema as Phase 2) ───────────────────────────────
    val logSchema = StructType(Seq(
      StructField("timestamp",        StringType,  nullable = false),
      StructField("status_code",      IntegerType, nullable = false),
      StructField("method",           StringType,  nullable = false),
      StructField("endpoint",         StringType,  nullable = false),
      StructField("response_time_ms", IntegerType, nullable = false),
      StructField("client_ip",        StringType,  nullable = false),
      StructField("user_id",          StringType,  nullable = true)
    ))

    val logDf = spark.read
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .schema(logSchema)
      .csv("src/main/resources/sample-logs/access.csv")

    // ── Load user metadata for join ───────────────────────────────────────────
    val userSchema = StructType(Seq(
      StructField("user_id", StringType, nullable = false),
      StructField("name",    StringType, nullable = true),
      StructField("plan",    StringType, nullable = true),
      StructField("region",  StringType, nullable = true)
    ))

    val userDf = spark.read
      .option("header", "true")
      .schema(userSchema)
      .csv("src/main/resources/sample-logs/user-metadata.csv")

    logger.info(s"Loaded ${logDf.count()} log rows, ${userDf.count()} users")

    // ── Phase 4 transforms ────────────────────────────────────────────────────

    // UDF: add a speed_class column to every log row
    val classified = logDf.withColumn("speed_class", LogTransformer.classifySpeed(col("response_time_ms")))
    Reporter.printSummary(classified.select("endpoint", "response_time_ms", "speed_class"), "Response Time Classifications")

    // Window: rank endpoints from slowest to fastest by average response time
    Reporter.printSummary(LogTransformer.rankEndpointsByResponseTime(logDf), "Endpoint Rankings (slowest first)")

    // Window: running request count per user over time
    Reporter.printSummary(LogTransformer.runningRequestCount(logDf), "Running Request Count per User")

    // Join: enrich logs with user plan + region
    val enriched = LogTransformer.enrichWithUserMetadata(logDf, userDf)
    Reporter.printSummary(
      enriched.select("timestamp", "user_id", "plan", "region", "endpoint", "status_code"),
      "Enriched Logs (with user plan)"
    )

    // Business question: which plan type generates the most errors?
    Reporter.printSummary(LogTransformer.errorsByPlan(enriched), "Errors by User Plan")

    spark.stop()
    logger.info("Done")
  }
}
