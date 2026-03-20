# scala-log-analyzer

A learning project documenting my transition from Python data engineering to Scala + Apache Spark for production-grade data pipelines.

The project builds a real-world API log analysis system from scratch — ingesting, parsing, transforming, and reporting on server logs — covering the same kind of JSON/CSV work I do daily in Python, but re-implemented in Scala with Spark.

---

## Background

I'm a Python data engineer who works daily with pandas, PySpark, and JSON APIs. This project exists because production Spark jobs at scale are written in Scala — it's Spark's native language, gives you compile-time type safety, and eliminates the serialization overhead of Python UDFs.

Rather than reading a textbook, I learned by building something real. Each phase of this project introduces new Scala/Spark concepts in the context of a pipeline I already understand from Python.

---

## Stack

| Tool | Version |
|------|---------|
| Scala | 2.12.18 |
| Apache Spark | 3.5.0 |
| sbt | 1.12.3 |
| Java | 17 (Eclipse Adoptium) |
| ScalaTest | 3.2.17 |
| Typesafe Config | 1.4.3 |
| Logback / SLF4J | 1.2.13 |

---

## Project Structure

```
scala-log-analyzer/
├── build.sbt                          # dependencies and project config
├── src/main/
│   ├── resources/
│   │   ├── application.conf           # all settings — Typesafe Config (HOCON)
│   │   ├── log4j2.properties          # suppress Spark startup noise
│   │   └── sample-logs/
│   │       ├── access.csv             # 25-row CSV with intentional bad line
│   │       ├── api-logs.json          # 10 nested JSON records
│   │       └── user-metadata.csv      # user plan + region for joins
│   └── scala/loganalyzer/
│       ├── Main.scala                 # Phase 1 — plain Scala CSV pipeline
│       ├── SparkMain.scala            # Phase 2 — Spark CSV pipeline
│       ├── JsonSparkMain.scala        # Phase 3 — Spark JSON pipeline
│       ├── Phase4SparkMain.scala      # Phase 4 — window functions, joins, UDFs
│       ├── Phase5SparkMain.scala      # Phase 5 — partitioned output to disk
│       ├── Phase6SparkMain.scala      # Phase 6 — production patterns (config, errors)
│       ├── config/
│       │   └── AppConfig.scala        # Typesafe Config loader
│       ├── models/
│       │   └── LogEntry.scala         # case class — typed log schema
│       ├── parsers/
│       │   ├── LogParser.scala        # Phase 1 — safe CSV line parser
│       │   ├── JsonLogParser.scala    # Phase 3 — nested JSON flattener
│       │   └── CsvLogLoader.scala     # Phase 6 — corrupt record splitter
│       ├── transformers/
│       │   └── LogTransformer.scala   # all Spark transforms (phases 2–4)
│       └── reporters/
│           └── Reporter.scala         # console + file output writers
└── src/test/scala/loganalyzer/
    ├── SparkTestHelper.scala          # shared Spark trait for tests
    ├── parsers/
    │   ├── LogParserSpec.scala        # 7 unit tests
    │   └── JsonLogParserSpec.scala    # 3 unit tests
    └── transformers/
        └── LogTransformerSpec.scala   # 11 unit tests
```

---

## Prerequisites

- JDK 17 (or 11)
- [sbt](https://www.scala-sbt.org/download.html) installed

---

## Quick Start

```bash
# Clone and compile (downloads all dependencies on first run ~2 min)
git clone <repo-url>
cd scala-log-analyzer
sbt compile

# Run all tests
sbt test

# Run the full production pipeline (Phase 6)
sbt "runMain loganalyzer.Phase6SparkMain"
```

---

## Learning Path — Phases

Each phase has its own entry point so you can run and compare them side by side.

### Phase 1 — Scala Fundamentals
**Entry point:** `sbt "runMain loganalyzer.Main"`

Plain Scala — no Spark. Introduces the core language features a Python developer needs first.

| Python | Scala learned here |
|--------|-------------------|
| `class LogEntry` (dict-like) | `case class LogEntry(...)` — immutable, typed |
| `int(x)` in try/except | `Try(x.toInt).toOption` — no exceptions thrown |
| `None` check | `Option[String]` — compiler forces you to handle the missing case |
| `str.split(",")` keeps trailing empties | `split(",", -1)` needed — a real Python→Scala gotcha |

Key file: `parsers/LogParser.scala` — a pure function returning `Option[LogEntry]`.

---

### Phase 2 — Spark DataFrames
**Entry point:** `sbt "runMain loganalyzer.SparkMain"`

First contact with Spark. Replaces the plain Scala I/O from Phase 1.

Concepts introduced:
- `SparkSession` — the single entry point for all Spark operations
- `StructType` / `StructField` — explicit schema (faster than inference, type-safe)
- `groupBy(...).agg(count(*), avg(...))` — same as pandas `groupby().agg()`
- `PERMISSIVE` mode — bad rows become null-filled instead of crashing

Key file: `SparkMain.scala` — compare it directly with `Main.scala` to see what Spark adds.

---

### Phase 3 — JSON Log Ingestion
**Entry point:** `sbt "runMain loganalyzer.JsonSparkMain"`

The JSON in `api-logs.json` has nested objects (`request.headers.user_agent`, `response.error`). This phase flattens them into a compatible DataFrame so the exact same `LogTransformer` methods work on both CSV and JSON output.

Concepts introduced:
- Nested `StructType` — mirrors nested JSON structure exactly
- `col("response.status_code")` — dot-notation for nested field access
- `Dataset[String]` overload in tests — avoids file I/O, uses `Encoders.STRING`
- Why schema inference is expensive at scale (and when to avoid it)

Key file: `parsers/JsonLogParser.scala` — two `load()` overloads (file path and `Dataset[String]`).

---

### Phase 4 — Transformations & Business Logic
**Entry point:** `sbt "runMain loganalyzer.Phase4SparkMain"`

The analytical layer. Answers real business questions from the data.

Concepts introduced:

**Window functions:**
```scala
// Rank endpoints by average response time — global window, no partitioning
val window = Window.orderBy(desc("avg_ms"))
df.withColumn("rank", dense_rank().over(window))

// Running request count per user — resets independently per user
val window = Window.partitionBy("user_id").orderBy("timestamp")
  .rowsBetween(Window.unboundedPreceding, Window.currentRow)
df.withColumn("running_total", count("*").over(window))
```

**Joins:**
```scala
// Left join — keep all log rows, add user plan/region where available
logDf.join(userDf, Seq("user_id"), "left")
```

**UDFs:**
```scala
// Lift a plain Scala function into Spark — use sparingly, optimizer can't see inside
val classifySpeed = udf((ms: Int) =>
  if (ms < 100) "fast" else if (ms < 500) "normal" else "slow"
)
```

Key file: `transformers/LogTransformer.scala` — all transforms in one place, reused by every pipeline.

---

### Phase 5 — Output & Reporting
**Entry point:** `sbt "runMain loganalyzer.Phase5SparkMain"`

Writes results to disk in formats real data platforms consume.

Concepts introduced:
- Partitioned Parquet — creates `status_code=200/`, `status_code=404/` directories
- Partition pruning — downstream queries only read relevant partitions
- `df.write.mode("overwrite")` — idempotent writes

Output structure:
```
data/output/
├── enriched-logs/
│   ├── status_code=200/   ← Parquet (partition pruning ready)
│   ├── status_code=404/
│   └── status_code=500/
└── reports/
    ├── status-codes/      ← CSV
    ├── errors/            ← JSON
    └── endpoint-rankings/ ← CSV
```

---

### Phase 6 — Production Patterns
**Entry point:** `sbt "runMain loganalyzer.Phase6SparkMain"`

The three patterns that separate learning projects from production jobs.

**1. Typesafe Config — no hardcoded values**
```hocon
# application.conf
log-analyzer {
  input.logs-path = "src/main/resources/sample-logs/access.csv"
  thresholds.slow-ms = 500
}
```
```scala
// Usage — reads application.conf from classpath automatically
AppConfig.thresholds.slowMs  // typed Int, not a string
```
Override at runtime without recompiling:
```bash
sbt -Dlog-analyzer.thresholds.slow-ms=200 "runMain loganalyzer.Phase6SparkMain"
```

**2. Corrupt record handling**
```scala
// Returns (goodDf, corruptDf) — bad rows are visible, not silently dropped
val (logDf, corruptDf) = CsvLogLoader.load(spark, path)
if (corruptDf.count() > 0) {
  logger.warn(s"Corrupt records: ${corruptDf.count()}")
  Reporter.writeJson(corruptDf, "data/output/corrupt-records")
}
```

**3. Shared test infrastructure**
```scala
// SparkTestHelper trait — mix into any Spec instead of copy-pasting beforeAll/afterAll
class LogTransformerSpec extends AnyFlatSpec with Matchers with SparkTestHelper {
  // spark val is provided by the trait — ready to use
}
```

---

## Python → Scala Concept Map

| Python | Scala |
|--------|-------|
| `class LogEntry` (dataclass) | `case class LogEntry(...)` |
| `try: int(x) except ValueError` | `Try(x.toInt).toOption` |
| `None` / `Optional[str]` | `Option[String]` |
| `str.split(",")` | `str.split(",", -1)` (trailing empties differ!) |
| `pandas DataFrame` | Spark `DataFrame` / `Dataset[T]` |
| `df.groupby().agg()` | `df.groupBy().agg()` |
| `df.merge(other, on=..., how="left")` | `df.join(other, Seq("col"), "left")` |
| `@udf(StringType())` | `udf((x: Int) => ...)` |
| `df.to_parquet(path)` | `df.write.parquet(path)` |
| `df.to_parquet(path, partition_cols=["col"])` | `df.write.partitionBy("col").parquet(path)` |
| `pydantic-settings` / `dynaconf` | Typesafe Config + `ConfigFactory.load()` |
| `@pytest.fixture(scope="module")` in `conftest.py` | `trait SparkTestHelper extends BeforeAndAfterAll` |
| `pd.read_csv(path, on_bad_lines="skip")` | `PERMISSIVE` mode + `_corrupt_record` column |

---

## Running Individual Phases

```bash
# Phase 1 — plain Scala
sbt "runMain loganalyzer.Main"

# Phase 2 — Spark + CSV
sbt "runMain loganalyzer.SparkMain"

# Phase 3 — Spark + JSON
sbt "runMain loganalyzer.JsonSparkMain"

# Phase 4 — window functions, joins, UDFs
sbt "runMain loganalyzer.Phase4SparkMain"

# Phase 5 — partitioned output to disk
sbt "runMain loganalyzer.Phase5SparkMain"

# Phase 6 — production patterns
sbt "runMain loganalyzer.Phase6SparkMain"

# All tests (18 total)
sbt test
```

---

## Notes on Java 17 + Spark

Spark 3.x uses internal JDK APIs that Java 9+ locks down. The `build.sbt` includes the required `--add-opens` flags so everything runs on Java 17 without `IllegalAccessError`. These flags are standard in any production Spark deployment on a modern JVM.

