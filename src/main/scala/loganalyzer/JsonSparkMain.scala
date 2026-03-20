package loganalyzer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.slf4j.LoggerFactory
import loganalyzer.parsers.JsonLogParser
import loganalyzer.transformers.LogTransformer
import loganalyzer.reporters.Reporter

// Phase 3 entry point — JSON log ingestion pipeline
// Compare with SparkMain.scala (Phase 2):
//   Phase 2: spark.read.csv  → flat schema    → LogTransformer
//   Phase 3: spark.read.json → nested schema  → flatten → same LogTransformer
// Key insight: after flattening, LogTransformer doesn't know or care about the source format.
object JsonSparkMain {

  private val logger = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("LogAnalyzer-JSON")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession started")

    val filePath = "src/main/resources/sample-logs/api-logs.json"
    logger.info(s"Loading: $filePath")

    // JsonLogParser.load reads the NDJSON file and returns a flat DataFrame.
    // The nested request/response/client structure is transparently flattened here.
    val df = JsonLogParser.load(spark, filePath)

    val totalRows = df.count()
    logger.info(s"Loaded $totalRows JSON records")

    // These four calls are identical to SparkMain.scala — LogTransformer is reused unchanged.
    // This demonstrates the value of the DataFrame abstraction: source format doesn't matter.
    Reporter.printSummary(LogTransformer.statusCodeDistribution(df), "Status Code Distribution")
    Reporter.printSummary(LogTransformer.requestsPerEndpoint(df),    "Requests per Endpoint")
    Reporter.printSummary(LogTransformer.slowRequests(df, 500),      "Slow Requests (>500ms)")
    Reporter.printSummary(LogTransformer.errorRequests(df),          "Error Requests (4xx/5xx)")

    // Bonus: error messages by endpoint — only possible with JSON (CSV doesn't have this field)
    // filter(_.isNotNull) = Python's df[df['error'].notna()]
    Reporter.printSummary(
      df.filter(col("error").isNotNull)
        .groupBy("endpoint", "error")
        .agg(count("*").alias("count"))
        .orderBy(desc("count")),
      "Error Messages by Endpoint"
    )

    spark.stop()
    logger.info("Done")
  }
}
