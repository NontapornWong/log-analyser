package loganalyzer.parsers

import loganalyzer.SparkTestHelper
import org.apache.spark.sql.Encoders
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

// SparkTestHelper replaces the copy-pasted beforeAll/afterAll boilerplate
class JsonLogParserSpec extends AnyFlatSpec with Matchers with SparkTestHelper {

  // Helper: load a flat DataFrame from an inline JSON string — no file I/O in tests.
  // Uses JsonLogParser.load(Dataset[String]) overload so the explicit schema is always
  // applied — optional fields like error/user_id are always present as nullable columns
  // even when absent from the JSON, avoiding FIELD_NOT_FOUND errors at select time.
  private def loadInline(json: String) = {
    val ds = spark.createDataset(Seq(json))(Encoders.STRING)
    JsonLogParser.load(spark, ds)
  }

  "JsonLogParser" should "flatten nested JSON into correct column values" in {
    val json =
      """{"timestamp":"2024-01-15T08:23:11Z",
        |"request":{"method":"GET","endpoint":"/api/v1/users","headers":{"user_agent":"Mozilla/5.0"}},
        |"response":{"status_code":200,"response_time_ms":45},
        |"client":{"ip":"192.168.1.10","user_id":"user_001"}}""".stripMargin

    val row = loadInline(json).collect()(0)

    row.getAs[String]("timestamp")        shouldBe "2024-01-15T08:23:11Z"
    row.getAs[Int]("status_code")         shouldBe 200
    row.getAs[String]("method")           shouldBe "GET"
    row.getAs[String]("endpoint")         shouldBe "/api/v1/users"
    row.getAs[Int]("response_time_ms")    shouldBe 45
    row.getAs[String]("client_ip")        shouldBe "192.168.1.10"
    row.getAs[String]("user_id")          shouldBe "user_001"
    row.getAs[String]("user_agent")       shouldBe "Mozilla/5.0"
    row.getAs[String]("error")            shouldBe null  // absent in JSON → null in Spark
  }

  it should "return null for user_id when client has no user_id field" in {
    val json =
      """{"timestamp":"2024-01-15T08:28:00Z",
        |"request":{"method":"GET","endpoint":"/api/v1/admin","headers":{"user_agent":"Mozilla/5.0"}},
        |"response":{"status_code":401,"response_time_ms":8,"error":"unauthorized"},
        |"client":{"ip":"192.168.1.99"}}""".stripMargin

    val row = loadInline(json).collect()(0)

    row.getAs[String]("user_id") shouldBe null  // missing field → null, not exception
    row.getAs[String]("error")   shouldBe "unauthorized"
  }

  it should "return null for error when response has no error field" in {
    val json =
      """{"timestamp":"2024-01-15T08:34:00Z",
        |"request":{"method":"POST","endpoint":"/api/v1/orders","headers":{"user_agent":"Mozilla/5.0"}},
        |"response":{"status_code":200,"response_time_ms":134},
        |"client":{"ip":"192.168.1.10","user_id":"user_001"}}""".stripMargin

    val row = loadInline(json).collect()(0)

    row.getAs[String]("error") shouldBe null
    row.getAs[Int]("status_code") shouldBe 200
  }
}
