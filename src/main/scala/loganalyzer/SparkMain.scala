package loganalyzer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.slf4j.LoggerFactory
import loganalyzer.transformers.LogTransformer
import loganalyzer.reporters.Reporter

// Phase 2 entry point — Spark DataFrame pipeline
// Compare with Main.scala (Phase 1) to see how Spark changes the approach:
//   Phase 1: scala.io.Source  → manual parsing → Seq[LogEntry]
//   Phase 2: spark.read.csv   → schema-typed DataFrame → distributed transforms
object SparkMain {

  private val logger = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {

    // SparkSession is the single entry point for all Spark operations.
    // "local[*]" = run on this machine using all available CPU cores, no cluster needed.
    // Python equivalent: SparkSession.builder.master("local[*]").getOrCreate()
    val spark = SparkSession.builder()
      .appName("LogAnalyzer-Spark")
      .master("local[*]")
      .getOrCreate()

    // Suppress Spark's verbose INFO logs — WARN is enough for dev
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession started")

    // Explicit schema — faster reads (skips inference scan) and type-safe column access.
    // Python equivalent: dtype={...} in pd.read_csv(), or schema= in spark.read.csv()
    // StructType = table schema; StructField = one column definition (name, type, nullable)
    val schema = StructType(Seq(
      StructField("timestamp",        StringType,  nullable = false),
      StructField("status_code",      IntegerType, nullable = false),
      StructField("method",           StringType,  nullable = false),
      StructField("endpoint",         StringType,  nullable = false),
      StructField("response_time_ms", IntegerType, nullable = false),
      StructField("client_ip",        StringType,  nullable = false),
      StructField("user_id",          StringType,  nullable = true)  // null for unauthenticated
    ))

    val filePath = "src/main/resources/sample-logs/access.csv"
    logger.info(s"Loading: $filePath")

    // PERMISSIVE mode: rows that don't match the schema get null-filled instead of crashing.
    // This handles the BAD_LINE row in access.csv gracefully — same outcome as Phase 1's None.
    // Python equivalent: pd.read_csv(..., on_bad_lines='skip')
    val df = spark.read
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .schema(schema)
      .csv(filePath)

    val totalRows = df.count()
    val validRows = df.filter(df("status_code").isNotNull).count()
    logger.info(s"Loaded $totalRows rows total, $validRows valid")

    // Each transform returns a new DataFrame — df itself is never mutated.
    // Immutability is enforced by design in Spark, just like val in Scala.
    Reporter.printSummary(LogTransformer.statusCodeDistribution(df), "Status Code Distribution")
    Reporter.printSummary(LogTransformer.requestsPerEndpoint(df),    "Requests per Endpoint")
    Reporter.printSummary(LogTransformer.slowRequests(df, 500),      "Slow Requests (>500ms)")
    Reporter.printSummary(LogTransformer.errorRequests(df),          "Error Requests (4xx/5xx)")

    spark.stop()
    logger.info("Done")
  }
}
