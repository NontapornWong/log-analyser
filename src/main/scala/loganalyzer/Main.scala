package loganalyzer

import loganalyzer.parsers.LogParser
import org.slf4j.LoggerFactory

object Main {

  // slf4j logger — equivalent to Python's logging.getLogger(__name__)
  private val logger = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val filePath = "src/main/resources/sample-logs/access.csv"
    logger.info(s"Reading log file: $filePath")

    val lines     = scala.io.Source.fromFile(filePath).getLines().toList
    val dataLines = lines.drop(1) // drop the CSV header row

    val results = dataLines.map(LogParser.parse)
    val parsed  = results.flatten          // keep only successful parses (Some values)
    val failed  = results.count(_.isEmpty) // count lines that returned None

    logger.info(s"Parsed ${parsed.size} entries, skipped $failed invalid lines")

    // Print each parsed entry — pattern match to show both field names and values
    parsed.foreach { entry =>
      println(s"[${entry.status_code}] ${entry.method} ${entry.endpoint} " +
              s"(${entry.response_time_ms}ms) from ${entry.client_ip}")
    }
  }
}