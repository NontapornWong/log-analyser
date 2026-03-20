package loganalyzer.transformers

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.{UserDefinedFunction, Window}
import org.apache.spark.sql.functions._

// Phase 2 & 4 — Spark DataFrame transformations
// Think of this as the equivalent of a pandas pipeline in Python:
//   df.groupby(...).agg(...) maps directly to Spark's groupBy(...).agg(...)
object LogTransformer {

  /** Count log entries grouped by HTTP status code.
   *  Python equivalent: df.groupby('status_code').size().reset_index(name='count')
   */
  def statusCodeDistribution(df: DataFrame): DataFrame =
    df.groupBy("status_code")
      .agg(count("*").alias("count"))
      .orderBy(desc("count"))

  /** Filter entries where response time exceeds a threshold (ms).
   *  Python equivalent: df[df['response_time_ms'] > threshold]
   */
  def slowRequests(df: DataFrame, thresholdMs: Int = 500): DataFrame =
    df.filter(col("response_time_ms") > thresholdMs)

  /** Count and average response time per endpoint.
   *  Python equivalent: df.groupby('endpoint').agg({'endpoint': 'count', 'response_time_ms': 'mean'})
   */
  def requestsPerEndpoint(df: DataFrame): DataFrame =
    df.groupBy("endpoint")
      .agg(
        count("*").alias("request_count"),
        avg("response_time_ms").alias("avg_response_ms")
      )
      .orderBy(desc("request_count"))

  /** Filter only error responses (4xx and 5xx).
   *  Python equivalent: df[df['status_code'] >= 400]
   */
  def errorRequests(df: DataFrame): DataFrame =
    df.filter(col("status_code") >= 400)

  // ── Phase 4 ─────────────────────────────────────────────────────────────────

  /** UDF: classify response time into a speed bucket.
   *  udf() lifts a plain Scala function into Spark so it can be applied to columns.
   *  Python equivalent: @udf(StringType()) or udf(lambda ms: ..., StringType())
   *  Pitfall: UDFs are opaque to Spark's optimizer — prefer when/otherwise for simple
   *  conditions. A UDF is justified here because of the multi-threshold branching logic.
   */
  val classifySpeed: UserDefinedFunction = udf((ms: Int) =>
    if (ms < 100)        "fast"
    else if (ms < 500)   "normal"
    else if (ms < 1000)  "slow"
    else                 "critical"
  )

  /** Rank endpoints by average response time (slowest = rank 1).
   *  Window function: dense_rank() over a global window ordered by avg_ms desc.
   *  No partitionBy = one window spanning all rows (global ranking).
   *  Python equivalent: df.assign(rank=df['avg_ms'].rank(method='dense', ascending=False))
   */
  def rankEndpointsByResponseTime(df: DataFrame): DataFrame = {
    val window = Window.orderBy(desc("avg_ms"))
    df.groupBy("endpoint")
      .agg(
        avg("response_time_ms").alias("avg_ms"),
        count("*").alias("requests")
      )
      .withColumn("rank", dense_rank().over(window))
      .orderBy("rank")
  }

  /** Running total of requests per user over time.
   *  partitionBy("user_id") = independent window per user (resets per user).
   *  rowsBetween(unboundedPreceding, currentRow) = accumulate from first row to current.
   *  Python equivalent: df.sort_values('timestamp').groupby('user_id').cumcount() + 1
   */
  def runningRequestCount(df: DataFrame): DataFrame = {
    val window = Window
      .partitionBy("user_id")
      .orderBy("timestamp")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    df.filter(col("user_id").isNotNull)
      .withColumn("running_total", count("*").over(window))
      .select("timestamp", "user_id", "endpoint", "status_code", "running_total")
      .orderBy("user_id", "timestamp")
  }

  /** Left join logs with a user metadata DataFrame on user_id.
   *  Left join keeps all log rows — unauthenticated rows get null for plan/region.
   *  Python equivalent: logs_df.merge(users_df, on='user_id', how='left')
   */
  def enrichWithUserMetadata(logDf: DataFrame, userDf: DataFrame): DataFrame =
    logDf.join(userDf, Seq("user_id"), "left")

  /** Count errors grouped by user plan — answers "which plan generates the most errors?".
   *  Expects an enriched DataFrame (output of enrichWithUserMetadata).
   */
  def errorsByPlan(enrichedDf: DataFrame): DataFrame =
    enrichedDf.filter(col("status_code") >= 400)
      .groupBy("plan")
      .agg(count("*").alias("error_count"))
      .orderBy(desc("error_count"))
}
