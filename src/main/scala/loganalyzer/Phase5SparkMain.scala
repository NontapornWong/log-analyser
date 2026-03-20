package loganalyzer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.col
import org.slf4j.LoggerFactory
import loganalyzer.transformers.LogTransformer
import loganalyzer.reporters.Reporter

// Phase 5 entry point — end-to-end pipeline: ingest → transform → write to disk
// This is what a real production Spark job looks like:
//   read raw data → apply business logic → write clean output in a queryable format
object Phase5SparkMain {

  private val logger = LoggerFactory.getLogger(getClass)

  // All output lands under data/output/ — kept out of git via .gitignore
  private val OutputBase = "data/output"

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("LogAnalyzer-Phase5")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession started")

    // ── Ingest ────────────────────────────────────────────────────────────────
    val logSchema = StructType(Seq(
      StructField("timestamp",        StringType,  nullable = false),
      StructField("status_code",      IntegerType, nullable = false),
      StructField("method",           StringType,  nullable = false),
      StructField("endpoint",         StringType,  nullable = false),
      StructField("response_time_ms", IntegerType, nullable = false),
      StructField("client_ip",        StringType,  nullable = false),
      StructField("user_id",          StringType,  nullable = true)
    ))

    val userSchema = StructType(Seq(
      StructField("user_id", StringType, nullable = false),
      StructField("name",    StringType, nullable = true),
      StructField("plan",    StringType, nullable = true),
      StructField("region",  StringType, nullable = true)
    ))

    val logDf = spark.read
      .option("header", "true").option("mode", "PERMISSIVE")
      .schema(logSchema)
      .csv("src/main/resources/sample-logs/access.csv")

    val userDf = spark.read
      .option("header", "true")
      .schema(userSchema)
      .csv("src/main/resources/sample-logs/user-metadata.csv")

    logger.info(s"Loaded ${logDf.count()} log rows, ${userDf.count()} users")

    // ── Transform ─────────────────────────────────────────────────────────────
    val enriched       = LogTransformer.enrichWithUserMetadata(logDf, userDf)
    val statusDist     = LogTransformer.statusCodeDistribution(logDf)
    val errors         = LogTransformer.errorRequests(logDf)
    val endpointRanks  = LogTransformer.rankEndpointsByResponseTime(logDf)

    // ── Write ─────────────────────────────────────────────────────────────────

    // Parquet partitioned by status_code — production-grade columnar storage.
    // Creates: data/output/enriched-logs/status_code=200/, status_code=404/, etc.
    // A downstream Spark/Athena query with WHERE status_code=200 only reads
    // the 200/ partition — not the entire dataset (partition pruning).
    val enrichedPath = s"$OutputBase/enriched-logs"
    Reporter.writePartitionedParquet(enriched, enrichedPath, "status_code")
    logger.info(s"Written partitioned Parquet → $enrichedPath")

    // Summary CSVs — easy to open in Excel or load into pandas for ad-hoc analysis
    val statusPath = s"$OutputBase/reports/status-codes"
    Reporter.writeCsv(statusDist, statusPath)
    logger.info(s"Written status code report → $statusPath")

    // Error records as JSON — useful for feeding into alerting systems
    val errorsPath = s"$OutputBase/reports/errors"
    Reporter.writeJson(errors, errorsPath)
    logger.info(s"Written error records → $errorsPath")

    // Endpoint rankings as CSV
    val ranksPath = s"$OutputBase/reports/endpoint-rankings"
    Reporter.writeCsv(endpointRanks, ranksPath)
    logger.info(s"Written endpoint rankings → $ranksPath")

    // ── Verify partitioning by reading back ───────────────────────────────────
    // This demonstrates partition pruning — Spark only reads the relevant partition.
    // Python equivalent: spark.read.parquet(path).filter("status_code = 200")
    logger.info("Reading back partitioned Parquet to verify...")
    val readBack = spark.read.parquet(enrichedPath)

    println("\n=== Partition sizes (read back from Parquet) ===")
    readBack
      .groupBy("status_code")
      .count()
      .orderBy("status_code")
      .show()

    println(s"\nOutput written to: $OutputBase/")
    println("""
      |  enriched-logs/
      |    status_code=200/  ← Parquet part files (partition pruning ready)
      |    status_code=400/
      |    status_code=...
      |  reports/
      |    status-codes/     ← CSV
      |    errors/           ← JSON
      |    endpoint-rankings/← CSV
      |""".stripMargin)

    spark.stop()
    logger.info("Done")
  }
}
