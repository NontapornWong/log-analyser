package loganalyzer.reporters

import org.apache.spark.sql.DataFrame

// Phase 5 — Output writers
// Side effects live here — keep transformers pure, push I/O to the edges.
// Equivalent to Python's df.to_csv(), df.to_json(), df.to_parquet()
object Reporter {

  /** Print a DataFrame summary to console — quick sanity check.
   *  Python equivalent: print(df.head(n)) or df.head(n).to_string()
   */
  def printSummary(df: DataFrame, label: String, rows: Int = 20): Unit = {
    println(s"\n=== $label ===")
    df.show(rows, truncate = false)
  }

  /** Write DataFrame to newline-delimited JSON files.
   *  Python equivalent: df.to_json(path, orient='records', lines=True)
   *  Note: Spark writes a directory of part files, not a single file.
   */
  def writeJson(df: DataFrame, outputPath: String): Unit =
    df.write.mode("overwrite").json(outputPath)

  /** Write DataFrame to CSV with header.
   *  Python equivalent: df.to_csv(path, index=False)
   */
  def writeCsv(df: DataFrame, outputPath: String): Unit =
    df.write.mode("overwrite").option("header", "true").csv(outputPath)

  /** Write DataFrame to Parquet — columnar format, preferred for production pipelines.
   *  Python equivalent: df.to_parquet(path)
   */
  def writeParquet(df: DataFrame, outputPath: String): Unit =
    df.write.mode("overwrite").parquet(outputPath)

  /** Write Parquet partitioned by one or more columns.
   *  Creates a directory hierarchy: status_code=200/, status_code=404/, etc.
   *  Downstream engines (Athena, Hive, Spark) exploit this layout for partition pruning —
   *  a query with WHERE status_code = 200 only reads the 200/ subdirectory.
   *  Python equivalent: df.write.partitionBy('status_code').parquet(path)
   *  String*  = varargs — call as writePartitionedParquet(df, path, "status_code", "method")
   */
  def writePartitionedParquet(df: DataFrame, outputPath: String, partitionCols: String*): Unit =
    df.write.mode("overwrite").partitionBy(partitionCols: _*).parquet(outputPath)

  /** Write CSV partitioned by one or more columns.
   *  Python equivalent: df.write.partitionBy('col').csv(path)
   */
  def writePartitionedCsv(df: DataFrame, outputPath: String, partitionCols: String*): Unit =
    df.write.mode("overwrite").option("header", "true").partitionBy(partitionCols: _*).csv(outputPath)
}
