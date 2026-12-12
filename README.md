# ChronoStream

[![CI](https://github.com/Nox-exe07/ChronoStream/actions/workflows/ci.yml/badge.svg)](https://github.com/Nox-exe07/ChronoStream/actions/workflows/ci.yml)

**Live demo:** https://nox-exe07.github.io/ChronoStream/

**Git for stream-processing logic: a deterministic, event-time telemetry engine.**

ChronoStream is a pure-Java 21 project that takes sensor events from a simulated fleet, validates and appends them to a crash-recoverable segmented log, compiles a small pipeline DSL, and executes that DSL with deterministic event-time windows and aggregations.

The project is intentionally self-contained: no database, message broker, cloud account, or external service is required. A two-minute demo runs entirely on local disk.

## Highlights

- **Deterministic replay.** Seeded devices, a manual clock, event-time windows, stable ordering, and a SHA-256 digest over every emitted line make outputs reproducible.
- **Crash-recoverable log.** Length-prefixed records, CRC32 checks, sparse indexes, segment rollover, and torn-tail truncation.
- **Typed pipeline DSL.** ANTLR grammar, typed AST, semantic analysis, source locations, and stable diagnostic codes.
- **TCP and UDP ingest.** Length-prefixed TCP frames, one-event-per-datagram UDP, bounded-queue backpressure, and virtual-thread handlers.
- **Bounded window runtime.** Tumbling and sliding windows, grouping, lateness handling, emit conditions, and deterministic JSONL sinks.
- **Retention and operations.** Age/size-based segment pruning plus optional health, metrics, and stats endpoints.
- **Live engine UI.** A local `serve --program` mode streams real input events and engine results to the bundled web app over server-sent events.
- **Runnable CLI.** Compile, simulate, replay, serve, prune, and run an end-to-end demo from one executable jar.
- **Self-contained web playground.** A static, responsive frontend with interactive DSL editing, diagnostics, and event-time traces. It automatically connects to a local live engine and falls back to the simulated demo on GitHub Pages.

**Status:** all phases complete. **198 tests** across seven Maven modules. Tested with Java 21 and Java 25 (`--release 21`).

## Quick start

Requirements:

- JDK 21 or newer
- Maven wrapper included in the repository

Build and test:

```bash
./mvnw clean verify
```

On Windows:

```bat
mvnw.cmd clean verify
```

Run the full demo:

```bash
java -jar cli/target/chronostream-cli.jar demo --out demo-out
```

The demo:

1. writes `demo-out/demo.chrono`;
2. generates 240 deterministic events with dropouts, duplicates, and out-of-order timestamps;
3. appends them to `demo-out/log`;
4. replays the log through the runtime;
5. writes results to `demo-out/results/high_temp_alerts.ndjson`;
6. prints counters and a digest of the output.

Inspect the result:

```bash
type demo-out\results\high_temp_alerts.ndjson
```

## CLI

The shaded executable jar is built at `cli/target/chronostream-cli.jar`.

```text
chronostream compile <program.chrono>
chronostream simulate --log DIR [options]
chronostream replay --program FILE --log DIR [options]
chronostream demo [--out DIR] [--seed N]
chronostream prune --log DIR [options]
chronostream serve --log DIR [options]
chronostream help
chronostream version
```

### Compile a program

```bash
java -jar cli/target/chronostream-cli.jar compile examples/high_temp_alerts.chrono
```

Diagnostics include severity, stable code, and source location. The command exits with `1` when the program has errors.

### Generate deterministic events

```bash
java -jar cli/target/chronostream-cli.jar simulate --log data/log --devices 4 --events 200 --interval-ms 250 --seed 42
```

Options:

| Option | Default | Meaning |
| --- | --- | --- |
| `--devices` | `3` | Number of simulated devices |
| `--events` | `80` | Samples per device |
| `--interval-ms` | `250` | Simulated time between samples |
| `--seed` | `42` | Deterministic random seed |
| `--lateness-ms` | `750` | Maximum out-of-order timestamp shift |

### Replay a log

```bash
java -jar cli/target/chronostream-cli.jar replay \
  --program examples/high_temp_alerts.chrono \
  --log data/log \
  --out out \
  --lateness-ms 750
```

`--from` and `--to` select an event-time range, where `--to` is exclusive. The replay prints per-pipeline counters and the SHA-256 digest of all emitted NDJSON lines.

### Serve ingest

```bash
java -jar cli/target/chronostream-cli.jar serve --log data/log --bind 127.0.0.1 --tcp-port 7000 --udp-port 7001
```

The server validates wire frames and appends accepted events to the log. TCP clients receive flow-control backpressure; UDP datagrams are dropped and counted when the queue is full. Stop the server with `Ctrl+C`.

Add retention, metrics, and the live web UI:

```bash
java -jar cli/target/chronostream-cli.jar serve \
  --log data/log \
  --program examples/high_temp_alerts.chrono \
  --http-port 8080 \
  --simulate \
  --retention-age-ms 86400000 \
  --ops-port 8081
```

Then open `http://127.0.0.1:8080/`. The page detects the local engine, streams raw input events, and shows emitted pipeline results. `--simulate` starts an optional in-process synthetic fleet; without it, the engine processes events arriving over TCP/UDP. Add `--out DIR` to persist live results as NDJSON.

Live server endpoints:

| Endpoint | Purpose |
| --- | --- |
| `/` | Bundled web app |
| `/api/events` | Server-sent events named `input` and `result` |
| `/api/stats` | Live counters and subscriber count |
| `/healthz`, `/readyz` | Liveness and readiness |
| `/metrics` | Prometheus text metrics |

`serve` also accepts `--retention-age-ms`, `--retention-max-bytes`, and `--retention-interval-ms`; sealed segments are pruned at startup and periodically. `--ops-port` exposes ingest `/healthz`, `/readyz`, `/stats`, and `/metrics` on a separate loopback port.

### Prune the log

```bash
java -jar cli/target/chronostream-cli.jar prune --log data/log --retention-age-ms 86400000
```

`prune` removes sealed segments older than the newest event time, or the oldest segments above a byte budget. The active segment is never removed; offsets remain stable and surviving segments are reindexed.

## DSL

The clause order is fixed:

```text
source
description? 
filter?
group?
window?
aggregate?
emit?
sink
```

Example:

```text
pipeline high_temp_alerts {
    source sensor_events
    description "Average and peak temperature per device in 10-second tumbling windows."
    filter temp >= 0
    group by device_id
    window tumbling 10s
    aggregate avg(temp) as avg_temp,
              max(temp) as peak_temp,
              count() as samples
    emit where samples >= 3 and peak_temp >= 22
    sink log
}
```

Supported pieces:

- **Sources:** `sensor_events`
- **Event fields:** `device_id`, `timestamp`, and numeric measurements such as `temp` and `vibration`
- **Filters:** comparisons, boolean operators, arithmetic, parentheses, numeric literals, and strings
- **Scalar functions:** `abs`, `sqrt`, `log`, `log10`, `exp`, `round`, `floor`, `ceil`, `clamp`, `pow`, `min`, `max`
- **Windows:** `tumbling <duration>` and `sliding <duration> every <duration>`
- **Aggregations:** `avg`, `min`, `max`, `sum`, `count`, `stddev`
- **Emit conditions:** optional post-aggregation filter
- **Sinks:** `log`, `stdout`, or `file("path")`

Durations use `ms`, `s`, `m`, or `h`. Aggregated outputs contain the group keys followed by aggregate aliases. Raw pipelines emit the original event fields.

## Architecture

| Module | Responsibility |
| --- | --- |
| `core` | Immutable sensor events, clock abstraction, typed measurement values, binary event codec |
| `log` | Append-only segmented log, CRC32 records, sparse indexes, recovery, time-range reads |
| `ingest` | Wire protocol, frame validation, TCP/UDP gateway, bounded queue, backpressure |
| `simulator` | Seeded devices with drift, noise, dropouts, duplicates, and out-of-order events |
| `dsl` | ANTLR grammar, typed AST, semantic analyzer, diagnostics, program model |
| `runtime` | Expression evaluation, event-time windows, aggregation, lateness, sinks, replay |
| `cli` | Executable command-line interface and shaded distribution jar |
| `web` | Static interactive playground for the DSL and event-time behavior |

### Data flow

```text
DeviceSimulator
      |
      v
SegmentedLog <--- IngestServer (TCP/UDP wire frames)
      |
      v
ReplayRunner ---> RuntimeEngine ---> ResultSink
                                      |-- NDJSON file
                                      |-- stdout
                                      `-- collecting sink

serve --program:
IngestServer/synthetic feed ---> SegmentedLog + RuntimeEngine
                                         |
                                         +---> LiveHub ---> SSE ---> web UI
                                         `---> optional NDJSON files
```

The log stores records in segment files named by their starting global byte offset. Each record is:

```text
[length][timestamp][deviceId][payload][crc32]
```

On open, data files are authoritative: segments are scanned, checksummed, indexed, and a torn tail in the newest segment is truncated.

## Determinism

ChronoStream avoids wall-clock time in the execution path:

- Simulators use an injected `ManualClock` and one seeded `Random`.
- Event-time windows advance from watermarks and configured lateness, never from the host clock.
- Pipelines execute in declaration order; windows close in event-time and grouping order.
- JSON output uses explicit field order and `\n` line endings.
- `RuntimeReport` contains the SHA-256 digest of every emitted NDJSON line, newline-terminated.

Given the same log, program, lateness, and sinks, replay produces the same bytes and the same digest.

## Web playground

Open `web/index.html` directly in a browser. The frontend is self-contained, works from `file://`, and has no CDN or external asset dependencies. It includes a DSL editor, diagnostics panel, pipeline visualization, event-time traces, and an optional live-results panel.

The app probes `api/stats` on startup. When it is served by `serve --program`, it connects to `api/events` and renders real engine input and output; otherwise it stays in the deterministic simulated demo used on GitHub Pages. The web app never executes the DSL itself: the Java runtime is what runs compiled programs over persisted logs.

## Testing

```bash
./mvnw clean test
```

Coverage by module:

| Module | Tests |
| --- | ---: |
| `core` | 25 |
| `log` | 35 |
| `ingest` | 21 |
| `simulator` | 10 |
| `dsl` | 44 |
| `runtime` | 50 |
| `cli` | 13 |
| **Total** | **198** |

GitHub Actions runs `./mvnw -B -ntp clean verify` on pushes and pull requests. Each run publishes:

- a test-count summary on the workflow run page;
- all Surefire reports as the `surefire-reports` artifact;
- the runnable jar as the `chronostream-cli` artifact.

See the [CI workflow run history](https://github.com/Nox-exe07/ChronoStream/actions/workflows/ci.yml).

## Repository layout

```text
chronostream/
├─ core/          # events, clocks, values, codec
├─ log/           # segmented append-only log
├─ ingest/        # wire protocol and TCP/UDP gateway
├─ simulator/     # deterministic device fleet
├─ dsl/           # grammar, parser, analyzer, diagnostics
├─ runtime/       # event-time execution and sinks
├─ cli/           # executable distribution
├─ web/           # static playground
├─ examples/      # sample pipeline programs
└─ .github/       # CI workflow
```

## Operational notes and limitations

- Single-node only: there is no distributed coordination or replication.
- Segmented-log public operations are synchronized. This favors correctness and simple recovery over maximum write concurrency.
- Retention deletes whole sealed segments by age or size; there is no record-level compaction yet.
- Sparse-index rebuild scans the affected segments; recovery time grows with segment size.
- Ingest has no authentication or TLS. Bind to loopback or place it behind a trusted proxy.
- UDP is best-effort by design. TCP provides backpressure; UDP drops and counts events when the queue is full.
- The simulator writes directly to the local log. The `serve` command is for external wire-protocol clients.
