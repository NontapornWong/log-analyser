# CLAUDE.md — scala-log-analyzer

## Project Purpose

A learning project for a **Python data engineer transitioning to Scala** for production-grade data pipelines. The project simulates a real-world log analysis system that ingests, parses, transforms, and reports on API server logs — mirroring the kind of JSON/API work the author does daily in Python, but in Scala with Apache Spark.

## Build & Run

```bash
# Prerequisites: JDK 8 or 11, sbt installed
sbt compile          # compile the project
sbt run              # run the main entry point
sbt test             # run all tests
sbt "runMain loganalyzer.Main"  # run a specific main class
```

- **Scala version:** 2.12.18
- **Spark version:** 3.5.0
- **Build tool:** sbt

## Project Structure

```
scala-log-analyzer/
├── build.sbt                     # dependencies and project metadata
├── project/
│   └── build.properties          # sbt version
├── src/
│   ├── main/
│   │   ├── scala/
│   │   │   └── loganalyzer/
│   │   │       ├── Main.scala            # entry point
│   │   │       ├── models/               # case classes (log schemas)
│   │   │       ├── parsers/              # log parsing logic (CSV, JSON)
│   │   │       ├── transformers/         # Spark transformations & aggregations
│   │   │       └── reporters/            # output writers (console, JSON, CSV)
│   │   └── resources/
│   │       └── sample-logs/              # sample input data files
│   └── test/
│       └── scala/
│           └── loganalyzer/
│               ├── parsers/              # parser unit tests
│               └── transformers/         # transformer unit tests
├── data/                                 # larger datasets for local testing
├── logs.txt                              # existing sample log file
└── CLAUDE.md
```

## Coding Conventions

- **Package:** all source lives under `loganalyzer`
- **Case classes** for all data models — no mutable state
- **Pattern matching** over if/else chains where possible
- **Option/Either** for error handling — avoid null and exceptions
- Prefer **Spark DataFrame API** first, drop to RDD only when needed
- Use **scalatest** for tests (`FunSuite` or `AnyFlatSpec` style)
- Keep functions pure and small; side effects only at the edges (Main, reporters)

## Learning Roadmap

This project is structured as progressive milestones. Each builds on the last.

### Phase 1 — Scala Fundamentals via Log Parsing
- Case classes, pattern matching, Option types
- Reading and parsing CSV log lines
- Basic collections: map, filter, groupBy, fold
- **Goal:** parse `logs.txt` into typed `LogEntry` objects

### Phase 2 — Spark SQL & DataFrames
- SparkSession setup, reading structured data
- Schema definition with StructType
- DataFrame operations: select, filter, groupBy, agg
- **Goal:** load logs into a DataFrame, compute status code distributions

### Phase 3 — JSON Log Ingestion
- Reading JSON files with Spark (`spark.read.json`)
- Nested JSON handling, schema inference vs explicit schema
- Converting between JSON and case classes
- **Goal:** ingest JSON-formatted API logs (mirrors the author's Python work)

### Phase 4 — Transformations & Business Logic
- Window functions (ranking, running totals)
- Joins across datasets (e.g., logs + user metadata)
- UDFs when built-in functions aren't enough
- **Goal:** build a pipeline that answers real analytical questions

### Phase 5 — Output & Reporting
- Writing results to Parquet, JSON, CSV
- Partitioned output by date or status code
- Console-friendly summary reports
- **Goal:** end-to-end pipeline from raw logs to clean output

### Phase 6 — Production Patterns
- Configuration management (Typesafe Config or CLI args)
- Logging with slf4j
- Error handling in Spark jobs (corrupt records, schema drift)
- Testing Spark transformations with local SparkSession
- **Goal:** structure the project like a real production Spark job

## Key Scala Concepts to Reinforce (Python → Scala mapping)

| Python                  | Scala equivalent               |
|-------------------------|--------------------------------|
| `dict`                  | `case class` or `Map`          |
| `list comprehension`    | `map`, `filter`, `for/yield`   |
| `try/except`            | `Try`, `Either`, `Option`      |
| `pandas DataFrame`      | Spark `DataFrame` / `Dataset`  |
| `def func(x: int)`      | `def func(x: Int): ReturnType` |
| `None`                  | `Option.empty` / `None`        |
| `**kwargs`              | case class with defaults       |
| `json.loads()`          | circe, spray-json, or Spark schema |
| `if __name__ == "__main__"` | `object Main extends App` or `def main` |

## Notes for Claude (Mentor Context)

- The author is an experienced data engineer, not a beginner programmer. Explain Scala-specific concepts but don't over-explain general programming.
- Relate Scala patterns back to Python equivalents when introducing new concepts.
- Emphasize **why** Scala/Spark is chosen for production over Python (type safety, JVM performance, compile-time checks, Spark's native language).
- When writing code, always include brief inline comments explaining Scala-specific syntax that would be unfamiliar to a Python developer.
- Prefer practical, runnable examples over abstract explanations.
- Flag common pitfalls for Python developers in Scala (e.g., immutability by default, no implicit returns without `=`, semicolon inference, `val` vs `var`).

**All execution part, let author do it by himself. but provide clear instruction**