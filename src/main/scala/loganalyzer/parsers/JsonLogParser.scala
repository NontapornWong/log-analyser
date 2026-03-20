package loganalyzer.parsers

import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._

// Phase 3 — JSON log ingestion
// Reads NDJSON (newline-delimited JSON) and flattens nested fields into a
// flat DataFrame with the same column names as the CSV pipeline.
// This means LogTransformer works on both CSV and JSON output unchanged.
object JsonLogParser {

  // Explicit nested schema — mirrors the JSON structure exactly.
  // StructType nests inside StructType for each JSON object level.
  // Exposed as a val (not private) so tests can pass it to spark.read directly,
  // ensuring all fields (including optional ones like error/user_id) always exist.
  // Python equivalent: schema dict passed to spark.read.json(schema=...)
  val schema = StructType(Seq(
    StructField("timestamp", StringType, nullable = true),
    StructField("request", StructType(Seq(
      StructField("method",   StringType, nullable = true),
      StructField("endpoint", StringType, nullable = true),
      StructField("headers", StructType(Seq(
        StructField("user_agent", StringType, nullable = true)
      )), nullable = true)
    )), nullable = true),
    StructField("response", StructType(Seq(
      StructField("status_code",      IntegerType, nullable = true),
      StructField("response_time_ms", IntegerType, nullable = true),
      StructField("error",            StringType,  nullable = true)  // absent on success
    )), nullable = true),
    StructField("client", StructType(Seq(
      StructField("ip",      StringType, nullable = true),
      StructField("user_id", StringType, nullable = true)  // absent for unauthenticated
    )), nullable = true)
  ))

  /** Load a NDJSON file and return a flat DataFrame.
   *
   *  The nested JSON shape:
   *    request.method, request.endpoint, request.headers.user_agent
   *    response.status_code, response.response_time_ms, response.error
   *    client.ip, client.user_id
   *
   *  is flattened so that the core columns match the CSV DataFrame exactly,
   *  making LogTransformer reusable across both sources.
   *
   *  Python equivalent:
   *    df = spark.read.json(path)
   *    df.select("timestamp", "response.status_code", ...)
   */
  /** Load a NDJSON file and return a flat DataFrame. */
  def load(spark: SparkSession, path: String): DataFrame =
    flatten(spark.read.schema(schema).json(path))

  /** Load from an in-memory Dataset[String] — used by tests to avoid file I/O.
   *  Python equivalent: spark.read.json(spark.createDataFrame([json_str], StringType()))
   */
  def load(spark: SparkSession, ds: Dataset[String]): DataFrame =
    flatten(spark.read.schema(schema).json(ds))

  // Shared flattening logic — col("response.status_code") is Spark's dot-notation
  // for nested struct access. Equivalent to Python: df["response"]["status_code"].
  // .alias() renames to flat column names so LogTransformer works on both CSV and JSON.
  private def flatten(raw: DataFrame): DataFrame =
    raw.select(
      col("timestamp"),
      col("response.status_code")      .alias("status_code"),
      col("request.method")            .alias("method"),
      col("request.endpoint")          .alias("endpoint"),
      col("response.response_time_ms") .alias("response_time_ms"),
      col("client.ip")                 .alias("client_ip"),
      col("client.user_id")            .alias("user_id"),        // null when absent
      col("request.headers.user_agent").alias("user_agent"),     // extra vs CSV
      col("response.error")            .alias("error")           // null on success
    )
}
