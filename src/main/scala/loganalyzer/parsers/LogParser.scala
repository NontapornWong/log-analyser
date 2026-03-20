package loganalyzer.parsers

import loganalyzer.models.LogEntry
import scala.util.Try

object LogParser {

  def parse(line: String): Option[LogEntry] = {
    // split(",", -1) preserves trailing empty strings — e.g. "a,b," → ["a","b",""]
    // Without -1, Java/Scala drops trailing empties: "a,b," → ["a","b"] (only 2 parts!)
    // Python's str.split(",") keeps them by default — this is a common Python→Scala gotcha
    val parts = line.split(",", -1).map(_.trim)

    if (parts.length != 7) None
    else {
      // Try wraps the .toInt call and returns Failure instead of throwing —
      // equivalent to Python's: int(x) inside a try/except ValueError block.
      // .toOption then converts Success(n) -> Some(n), Failure(_) -> None.
      // The for-comprehension short-circuits to None if either conversion fails.
      for {
        statusCode   <- Try(parts(1).toInt).toOption
        responseTime <- Try(parts(4).toInt).toOption
      } yield LogEntry(
        timestamp        = parts(0),
        status_code      = statusCode,
        method           = parts(2),
        endpoint         = parts(3),
        response_time_ms = responseTime,
        client_ip        = parts(5),
        user_id          = if (parts(6).isEmpty) None else Some(parts(6))
      )
    }
  }
}