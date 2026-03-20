package loganalyzer.transformers

import loganalyzer.SparkTestHelper
import loganalyzer.parsers.CsvLogLoader
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

// SparkTestHelper provides beforeAll/afterAll + the `spark` var.
// No more copy-pasted boilerplate — Python conftest.py equivalent.
class LogTransformerSpec extends AnyFlatSpec with Matchers with SparkTestHelper {

  // Schema mirrors the CSV columns used in SparkMain
  private val schema = StructType(Seq(
    StructField("timestamp",        StringType,  nullable = true),
    StructField("status_code",      IntegerType, nullable = true),
    StructField("method",           StringType,  nullable = true),
    StructField("endpoint",         StringType,  nullable = true),
    StructField("response_time_ms", IntegerType, nullable = true),
    StructField("client_ip",        StringType,  nullable = true),
    StructField("user_id",          StringType,  nullable = true)
  ))

  // Helper: build a small in-memory DataFrame from a list of rows.
  // Python equivalent: pd.DataFrame([...]) or spark.createDataFrame([...])
  private def makeDF(rows: Seq[Row]) =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)

  // ---------- statusCodeDistribution ----------

  "statusCodeDistribution" should "count entries grouped by status code" in {
    val df = makeDF(Seq(
      Row("t1", 200, "GET", "/a", 100, "1.1.1.1", "u1"),
      Row("t2", 200, "GET", "/b", 200, "1.1.1.2", "u2"),
      Row("t3", 500, "POST", "/c", 300, "1.1.1.3", null)
    ))

    val result = LogTransformer.statusCodeDistribution(df)
    val rows   = result.collect()

    // status 200 appears twice, 500 once — ordered by count desc
    rows.map(r => r.getAs[Int]("status_code") -> r.getAs[Long]("count")).toMap shouldBe
      Map(200 -> 2L, 500 -> 1L)
  }

  // ---------- slowRequests ----------

  "slowRequests" should "return only rows above the response time threshold" in {
    val df = makeDF(Seq(
      Row("t1", 200, "GET", "/fast",  100, "1.1.1.1", "u1"),
      Row("t2", 200, "GET", "/slow",  600, "1.1.1.2", "u2"),
      Row("t3", 500, "POST", "/crash", 2500, "1.1.1.3", null)
    ))

    val result = LogTransformer.slowRequests(df, thresholdMs = 500)
    val endpoints = result.collect().map(_.getAs[String]("endpoint")).toSet

    endpoints shouldBe Set("/slow", "/crash")
    endpoints should not contain "/fast"
  }

  it should "return an empty DataFrame when no rows exceed the threshold" in {
    val df = makeDF(Seq(
      Row("t1", 200, "GET", "/fast", 50, "1.1.1.1", "u1")
    ))
    LogTransformer.slowRequests(df, 500).count() shouldBe 0
  }

  // ---------- errorRequests ----------

  "errorRequests" should "return only 4xx and 5xx rows" in {
    val df = makeDF(Seq(
      Row("t1", 200, "GET",  "/ok",      50,  "1.1.1.1", "u1"),
      Row("t2", 404, "GET",  "/missing", 10,  "1.1.1.2", "u2"),
      Row("t3", 500, "POST", "/crash",   800, "1.1.1.3", null)
    ))

    val result       = LogTransformer.errorRequests(df)
    val statusCodes  = result.collect().map(_.getAs[Int]("status_code")).toSet

    statusCodes shouldBe Set(404, 500)
    statusCodes should not contain 200
  }

  // ---------- Phase 4: rankEndpointsByResponseTime ----------

  "rankEndpointsByResponseTime" should "assign rank 1 to the slowest endpoint" in {
    val df = makeDF(Seq(
      Row("t1", 200, "GET", "/fast",   50,  "1.1.1.1", "u1"),
      Row("t2", 200, "GET", "/fast",   80,  "1.1.1.1", "u1"),
      Row("t3", 200, "GET", "/slow",   900, "1.1.1.2", "u2"),
      Row("t4", 200, "GET", "/slow",   700, "1.1.1.2", "u2")
    ))

    val result = LogTransformer.rankEndpointsByResponseTime(df).collect()
    val ranked = result.map(r => r.getAs[String]("endpoint") -> r.getAs[Int]("rank")).toMap

    // /slow has avg 800ms, /fast has avg 65ms — /slow should be rank 1
    ranked("/slow") shouldBe 1
    ranked("/fast") shouldBe 2
  }

  // ---------- Phase 4: runningRequestCount ----------

  "runningRequestCount" should "produce an increasing count per user, resetting between users" in {
    val df = makeDF(Seq(
      Row("2024-01-01T00:01:00Z", 200, "GET", "/a", 10, "1.1.1.1", "u1"),
      Row("2024-01-01T00:02:00Z", 200, "GET", "/b", 20, "1.1.1.1", "u1"),
      Row("2024-01-01T00:03:00Z", 200, "GET", "/c", 30, "1.1.1.1", "u1"),
      Row("2024-01-01T00:01:00Z", 200, "GET", "/a", 10, "1.1.1.2", "u2"),
      Row("2024-01-01T00:02:00Z", 200, "GET", "/b", 20, "1.1.1.2", "u2")
    ))

    val result = LogTransformer.runningRequestCount(df).collect()
    val u1Totals = result.filter(_.getAs[String]("user_id") == "u1")
                         .map(_.getAs[Long]("running_total")).sorted
    val u2Totals = result.filter(_.getAs[String]("user_id") == "u2")
                         .map(_.getAs[Long]("running_total")).sorted

    u1Totals shouldBe Array(1L, 2L, 3L)  // resets to 1 for u1's first row
    u2Totals shouldBe Array(1L, 2L)       // independent window for u2
  }

  // ---------- Phase 4: errorsByPlan ----------

  "errorsByPlan" should "count errors grouped by user plan after enrichment" in {
    val userSchema = StructType(Seq(
      StructField("user_id", StringType,  nullable = true),
      StructField("name",    StringType,  nullable = true),
      StructField("plan",    StringType,  nullable = true),
      StructField("region",  StringType,  nullable = true)
    ))
    val userDf = spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(
        Row("u1", "Alice", "premium", "us-west"),
        Row("u2", "Bob",   "free",    "us-east")
      )),
      userSchema
    )

    val logDf = makeDF(Seq(
      Row("t1", 500, "POST", "/checkout", 1200, "1.1.1.1", "u1"),  // u1 error
      Row("t2", 404, "GET",  "/missing",  10,   "1.1.1.2", "u2"),  // u2 error
      Row("t3", 429, "GET",  "/products", 5,    "1.1.1.2", "u2"),  // u2 error
      Row("t4", 200, "GET",  "/ok",       50,   "1.1.1.1", "u1")   // not an error
    ))

    val enriched = LogTransformer.enrichWithUserMetadata(logDf, userDf)
    val result   = LogTransformer.errorsByPlan(enriched).collect()
    val counts   = result.map(r => r.getAs[String]("plan") -> r.getAs[Long]("error_count")).toMap

    counts("free")    shouldBe 2L  // u2 had 2 errors
    counts("premium") shouldBe 1L  // u1 had 1 error
  }

  // ---------- Phase 6: corrupt record handling ----------

  "CsvLogLoader" should "separate valid rows from corrupt rows" in {
    // Write a tiny CSV with one good and one bad row to a temp file
    val tmpDir  = java.nio.file.Files.createTempDirectory("corrupt-test").toString
    val tmpFile = s"$tmpDir/test.csv"
    val csvContent =
      """timestamp,status_code,method,endpoint,response_time_ms,client_ip,user_id
        |2024-01-15T08:23:11Z,200,GET,/api/v1/users,45,192.168.1.10,user_001
        |BAD_LINE this is corrupted data
        |2024-01-15T08:24:01Z,201,POST,/api/v1/orders,156,10.0.0.5,user_002
        |""".stripMargin
    java.nio.file.Files.write(java.nio.file.Paths.get(tmpFile), csvContent.getBytes)

    val (goodDf, corruptDf) = CsvLogLoader.load(spark, tmpFile)

    goodDf.count()    shouldBe 2  // 2 valid rows
    corruptDf.count() shouldBe 1  // 1 corrupt row
    corruptDf.collect()(0).getAs[String]("raw_line") should include ("BAD_LINE")
  }
}
