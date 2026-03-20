package loganalyzer.models

case class LogEntry(
    timestamp: String,
    status_code: Int,
    method: String,
    endpoint: String,
    response_time_ms: Int,
    client_ip: String,
    user_id: Option[String]
)
