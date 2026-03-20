package loganalyzer.parsers

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._

// Production CSV loader with explicit corrupt record handling.
// Returns a tuple (goodDf, corruptDf) so the caller controls what to do with bad rows.
//
// The key difference from spark.read.csv with PERMISSIVE mode:
//   Before (Phase 2-5): bad rows silently become all-null rows — invisible corruption
//   After  (Phase 6):   bad rows are captured in _corrupt_record — visible and actionable
//
// Python equivalent:
//   good_df = pd.read_csv(path, on_bad_lines='warn')
//   but pandas gives no programmatic access to the bad lines themselves.
//   Spark's _corrupt_record is more powerful — you get the raw line for investigation.
object CsvLogLoader {

  // Schema for log CSV — shared so tests can reference it too
  val logSchema: StructType = StructType(Seq(
    StructField("timestamp",        StringType,  nullable = false),
    StructField("status_code",      IntegerType, nullable = false),
    StructField("method",           StringType,  nullable = false),
    StructField("endpoint",         StringType,  nullable = false),
    StructField("response_time_ms", IntegerType, nullable = false),
    StructField("client_ip",        StringType,  nullable = false),
    StructField("user_id",          StringType,  nullable = true)
  ))

  /** Load a log CSV and split into valid rows and corrupt rows.
   *
   *  PERMISSIVE + _corrupt_record: when Spark can't parse a row against the schema,
   *  it stores the raw line in _corrupt_record and nulls out the other fields.
   *  We then filter on that column to separate good from bad.
   *
   *  Returns: (goodDf, corruptDf)
   *    goodDf    — rows that matched the schema, _corrupt_record column dropped
   *    corruptDf — rows that failed, with a single "raw_line" column
   */
  def load(spark: SparkSession, path: String): (DataFrame, DataFrame) = {

    // _corrupt_record must be added to the schema explicitly — Spark won't infer it.
    // It acts as an overflow column: if parsing fails, the raw CSV line lands here.
    val schemaWithCorrupt = logSchema.add(
      StructField("_corrupt_record", StringType, nullable = true)
    )

    val raw = spark.read
      .option("header", "true")
      .option("mode", "PERMISSIVE")  // don't crash — capture bad rows instead
      .schema(schemaWithCorrupt)
      .csv(path)

    // Split: good rows have _corrupt_record = null; bad rows have it populated
    val goodDf = raw
      .filter(col("_corrupt_record").isNull)
      .drop("_corrupt_record")  // clean column — callers don't need to know about it

    val corruptDf = raw
      .filter(col("_corrupt_record").isNotNull)
      .select(col("_corrupt_record").alias("raw_line"))

    (goodDf, corruptDf)
  }
}
