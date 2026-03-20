package loganalyzer.parsers

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

// AnyFlatSpec + Matchers = pytest-style test structure
// "describe" blocks → it/they should descriptions
class LogParserSpec extends AnyFlatSpec with Matchers {

  "LogParser.parse" should "return Some(LogEntry) for a valid CSV line" in {
    val line   = "2024-01-15T10:23:45Z,200,GET,/api/users,145,192.168.1.10,user_42"
    val result = LogParser.parse(line)

    result shouldBe defined
    result.get.status_code      shouldBe 200
    result.get.method           shouldBe "GET"
    result.get.endpoint         shouldBe "/api/users"
    result.get.response_time_ms shouldBe 145
    result.get.client_ip        shouldBe "192.168.1.10"
    result.get.user_id          shouldBe Some("user_42")
  }

  it should "return None for a completely malformed line" in {
    LogParser.parse("BAD_LINE this is corrupted data") shouldBe None
  }

  it should "return None when status_code is not numeric" in {
    val line = "2024-01-15T10:23:45Z,NOT_A_NUMBER,GET,/api/users,145,192.168.1.10,user_42"
    LogParser.parse(line) shouldBe None
  }

  it should "return None when response_time_ms is not numeric" in {
    val line = "2024-01-15T10:23:45Z,200,GET,/api/users,SLOW,192.168.1.10,user_42"
    LogParser.parse(line) shouldBe None
  }

  it should "return None as user_id when the field is empty" in {
    val line   = "2024-01-15T10:23:45Z,404,GET,/api/unknown,50,10.0.0.1,"
    val result = LogParser.parse(line)

    result shouldBe defined
    result.get.user_id shouldBe None // Option.empty — user is not authenticated
  }

  it should "return None for a line with too few columns" in {
    LogParser.parse("2024-01-15T10:23:45Z,200,GET") shouldBe None
  }

  it should "return None for an empty string" in {
    LogParser.parse("") shouldBe None
  }
}
