# WeatherStation 4-Stage Benchmarking, Observability, and Bottleneck-Remediation Suite

* **Author:** marmoh2002
* **Status:** Proposed
* **Date:** 2026-11-27

--------------------------------------------------------------------------------

## Overview

WeatherStation currently states concrete performance targets in `DESIGN_SPEC.md` (`>= 1,000 events/sec` burst ingress, `<= 100 ms` rain-alert latency, `P99 < 50 ms` BitCask point lookups at 100 concurrent clients, `<= 30s` Parquet flush interval, and `<= 60s` search indexing visibility), yet provides no reproducible benchmark suite, profiling artifacts, or measured bottleneck evidence in `README.md` to back those claims.

This design establishes a verifiable, four-stage benchmarking, live observability, and bottleneck-remediation workflow tailored to a 4-core / 11 GiB Linux host. It introduces isolated JVM microbenchmarks (Stage 0), uncontended Docker Compose ingestion and HTTP lookup benchmarks with JDK Flight Recorder (JFR) flamegraphs and sub-second Kafka `CreateTime`/header timing (Stage 1), opt-in live Micrometer/Prometheus/Grafana observability on `base_central_station` via `--profile monitoring` during overload saturation bursts (Stage 2), and decoupled Parquet-to-Elasticsearch indexing measurement (Stage 3). Pre-optimization commit `84eb2ba` (run via an isolated `git worktree`) serves as the unified "Before" baseline against the post-optimization codebase ("After"), culminating in raw checked-in evidence, visual charts, a reproducible `BENCHMARKS.md` runbook, and a scannable "Performance & Bottleneck Analysis" showcase in `README.md`.

## The Problem

Publishing performance numbers or SLA tables on top of the current codebase without fixing measurement distortions and real hot-path bottlenecks fails technical review from both recruiters scanning `README.md` and backend engineers inspecting the repository:

1. **Unverified SLAs and broken baseline comparability**: `DESIGN_SPEC.md` lists target SLAs that have never been tested under load. Commit `86c5307` already landed `/view-key` read optimizations (`FileChannel`, `ThreadLocal` Avro codecs, bounded `ThreadPoolExecutor`, `DEBUG` read logging), leaving `HEAD` without a recorded pre-optimization baseline unless commit `84eb2ba` is measured symmetrically under an identical workload.
2. **Measurement blockers that distort or prevent real load tests**:
   - **1 Hz producer ceiling**: `ProducerLoop` emits one event per second per container, making it impossible to reach the `1,000 events/sec` SLA check or saturate `Pipeline`'s `10,000`-item `ArrayBlockingQueue` to trigger `ConsumerLoop` partition `pause()`/`resume()`.
   - **Whole-second payload timestamps**: `StatusMessage.avsc` stores `status_timestamp` in epoch seconds (`Instant.now().getEpochSecond()`), preventing sub-second latency calculation from payload fields. Meanwhile, `WarningApp` propagates input `CreateTime` unchanged onto `rain-alerts` outputs, and `ConsumerLoop` drops `ConsumerRecord.timestamp()` and headers before invoking `Pipeline.process()`.
   - **Per-record synchronous `INFO` logging storms**: `ParquetArchiver.add()`, `ProducerLoop.emitOnce()`, `ParquetRecordReader.readAll()`, and `StatusDocumentMapper` log 1 to 5 `INFO` lines per record (while `my_producer` and `my_stream` `log4j2.xml` filter `com.my_prod`/`com.my_stream` instead of `com.weather.*`), saturating stdout and masking CPU and disk limits.
   - **Load-client and topic defects**: `bitcask_client.sh -bench-key` folds `000` connection-failure latencies (`0 ms`) into `P50/P95/P99` percentiles and silently falls back to `-keys=1-10` when `/view-all` times out. `docker-compose.yml` relies on 1-partition topic auto-creation (`KAFKA_TOPIC_AUTO_CREATE: true`), sets unused `PARQUET_FLUSH_INTERVAL_MINS: 60`, and leaves JVM container heaps unbounded except `elastic-search` (`-Xms512m -Xmx512m`).
3. **Unresolved write, archival, consumer, and indexer bottlenecks**:
   - **BitCask write & rollover stalls**: `SegmentFile.appendEntry()` wraps an unbuffered `FileOutputStream` in `DataOutputStream` (five write syscalls per record, `flush()` is a no-op, no `fsync` mode), and `BitCaskStore.rotateActiveSegment()` executes `writeHintFileQuietly()` under `writeLock`, linearly scanning the entire `inMemoryIndex` (`O(N_total_keys)`).
   - **Parquet & backpressure hazards**: `ParquetArchiver` compresses batches synchronously on one `parquet-async-writer` thread and drops failed batches silently on `IOException`. `ConsumerLoop` evaluates `isParquetQueueHigh()` only between `poll()` calls (risking blocking `parquetQueue.put()` on the poll thread) and tracks `paused` locally without a `ConsumerRebalanceListener`.
   - **Stream & Stage 3 indexer defects**: `WarningApp` defaults to 1 stream thread without an uncaught-exception handler; `ParquetRecordReader` drops the `status` field (recording `"DROPPED"` events as `"RECEIVED"`) and instantiates `new Configuration()` per file; `ParquetFileScanner` sorts UUID filenames in non-chronological order; `ElasticsearchBulkIndexer` ignores partial `response.errors()` before `tracker.markIndexed()`; and `IndexerMain` rethrows inside `scheduleAtFixedRate()`, halting all future cycles.
4. **Host resource limits and documentation clutter**: Running Kafka, Schema Registry, producers, Streams, BitCask, Elasticsearch, Kibana, Prometheus, and Grafana simultaneously on a 4-core / 11 GiB host causes CPU and swap thrashing that invalidates storage latency numbers, while dumping full reproduction guides into `README.md` buries the engineering takeaway.

## Goals

* **Verifiable SLA & Before/After Proof**: Measure and publish reproducible results comparing commit `84eb2ba` ("Before") against the final post-optimization codebase ("After") across all five `DESIGN_SPEC.md` SLA dimensions on a documented 4-core / 11 GiB Linux host.
* **4-Stage Resource-Isolated Execution**:
  * **Stage 0 (JMH Microbenchmarks)**: Measure `BitCaskStore` (`BUFFERED` vs. `BATCHED_FSYNC` vs. `PER_RECORD_FSYNC` durability modes), `get()`, `writeHintFileQuietly()` scaling (`1,000`, `10,000`, `100,000` keys), `AvroSerializer`, and `ParquetArchiver` flush throughput in an isolated JVM.
  * **Stage 1 (Core Ingest & Lookup)**: Drive `1,000` events/sec (SLA verification) and `5,000` events/sec (30–60s saturation burst) across `1,000` distinct stations and `3` Kafka partitions (`weather-stations`, `rain-alerts`) without ES/Kibana/Prometheus/Grafana contention, capturing sub-second `CreateTime` latencies, fixed `bitcask_client.sh -bench-key` HTTP percentiles, and JFR flamegraphs.
  * **Stage 2 (Live Saturation Observability)**: Expose live Micrometer `/metrics` on `base_central_station` scraped by Prometheus and Grafana behind `--profile monitoring` to record `parquetQueue` saturation (`>= 80%` / `<= 50%`), `ConsumerLoop` `pause()`/`resume()`, GC, and executor rejection telemetry during `5,000` events/sec bursts.
  * **Stage 3 (Decoupled Search Indexing)**: Measure `parquet_es_indexer` + `elastic-search` batch throughput (`docs/sec`) and per-file lag independently against Stage 1 Parquet output.
* **Measurement ("Ruler") Accuracy**: Eliminate per-record `INFO` stdout storms, enforce `2xx`-only latency percentile calculation and strict key-pool failure in `bitcask_client.sh -bench-key`, preserve `StatusMessage.avsc` unchanged while capturing sub-second Kafka `CreateTime`/header timings, enforce 3-partition topic creation without breaking single-partition `weather-station-ids`, and bound JVM container memory.
* **End-to-End Bottleneck Remediation (Option B)**: Deliver and measure concrete optimizations across `SegmentFile` buffered writes + configurable `fsync`, asynchronous per-segment `HintFile` creation outside `writeLock`, `BitCaskStore.get()` closed-channel retry + `ThreadLocal` read buffers, `/view-all` streaming, `ParquetArchiver` worker pool + shared Hadoop `Configuration`, `ConsumerLoop` rebalance listener + bounded `max.poll.records`, `WarningApp` `num.stream.threads=3` + exception/state listeners, and `parquet_es_indexer` `status` preservation, chunked bulk streaming, and resilient cycle error handling.
* **Recruiter & Engineer Deliverables**: Check in raw run summaries (JSON/CSV), generated charts/SVGs, and JFR outputs; add a concise SLA & Before/After "Performance & Bottleneck Analysis" section to `README.md`; place full Stage 0–3 reproduction instructions in `BENCHMARKS.md`; and reconcile stale references in `DESIGN_SPEC.md`.
* **Backward Compatibility**: Keep default 1 Hz `./start-docker.sh` out-of-the-box execution and existing `.data` (24-byte header) / `.hint` (28-byte record) binary recovery formats intact.

## Non-Goals

* Modifying `StatusMessage.avsc` or breaking Avro Schema Registry compatibility.
* Exposing live Micrometer HTTP endpoints on `my_producer`, `my_stream`, `parquet_es_indexer`, or `shared_model`.
* Running latency or saturation benchmarks on Minikube (Kubernetes manifests remain functional/smoke deployment only).
* Replacing custom BitCask with RocksDB or Redis, or partitioning `base_central_station` across multiple stateful consumer replicas.
* Writing downstream consumers for `rain-alerts` or `weather-dead-letter` beyond benchmark latency probing.

## Open Questions

None. All architectural boundary questions (`my_producer` burst reuse across `84eb2ba` and `After`, dedicated `:9090` admin `/metrics` listener, and bounded 2-thread `ParquetArchiver` worker pool) are resolved and specified in the Technical Plan below.

## Critical User Journeys (CUJs)

### CUJ 1: Recruiter & Technical Reviewer Verification in `README.md`

* **Given**: A recruiter or backend engineer opens `README.md` on GitHub to evaluate system performance and engineering rigor.
* **When**: They scan the "Performance & Bottleneck Analysis" section within 15 seconds and click through to `BENCHMARKS.md` and checked-in artifacts.
* **Then**: They see an explicit hardware and durability disclosure (4-core / 11 GiB host, page-cache vs. `fsync` distinction), an SLA target-vs-measured table, a Before (`84eb2ba`) vs. After bottleneck breakdown with charts/flamegraphs, and exact commands to reproduce every stage locally.

### CUJ 2: Engineer Running Stage 0 & Stage 1 Baseline (`84eb2ba`) vs. `After` Comparison

* **Given**: Clean Docker state (`down -v`) and an isolated `git worktree` checked out at `84eb2ba` alongside the optimized `After` branch.
* **When**: The engineer runs Stage 0 JMH benchmarks and executes Stage 1 (`1,000` events/sec SLA check and `5,000` events/sec burst across `1,000` stations and `3` Kafka partitions) against `84eb2ba` and `After`, running `bitcask_client.sh -bench-key` and JFR capture.
* **Then**: Both runs execute without port or volume cross-contamination, raw JSON/CSV metrics and `.jfr` recordings are saved to separate `before` and `after` directories, `/view-key` percentiles report strictly `2xx` latencies alongside explicit error counts, and pre-`86c5307` rotation/compaction failures on `84eb2ba` are documented explicitly alongside the `After` improvements.

### CUJ 3: Engineer Demonstrating Live Backpressure Under Stage 2 Saturation

* **Given**: Core Stage 1 containers plus `--profile monitoring` (Prometheus and Grafana) running on the `After` codebase with bounded container memory limits.
* **When**: The engineer drives `5,000` events/sec across `1,000` stations for 30–60s to exceed `80%` of `Pipeline`'s `10,000`-item `ArrayBlockingQueue` while simultaneously running `-bench-key` lookups.
* **Then**: Prometheus scrapes `/metrics` continuously without HTTP `:8080` pool rejections interfering, Grafana charts display `parquetQueue` hitting `>= 80%`, `ConsumerLoop` executing `pause()` across assigned partitions, queue drainage to `<= 50%`, and `resume()`, while `ConsumerLoop` avoids poll-thread deadlocks or `max.poll.interval.ms` rebalances.

### CUJ 4: Engineer Measuring Stage 3 Search Indexing & Verifying Default 1 Hz Demo

* **Given**: Stage 1/2 ingestion containers are stopped to free host CPU/RAM, leaving populated `parquet-shared-storage` on disk (or a fresh Docker environment for default demo verification).
* **When**: The engineer runs Stage 3 (`parquet-indexer` + `elastic-search`) to measure batch indexing throughput, and separately runs `./start-docker.sh` out of the box.
* **Then**: Stage 3 processes Parquet files chronologically, preserves `"DROPPED"` status counts, recovers from transient bulk errors without halting future cycles, and reports `docs/sec` and per-file lag without skewing BitCask metrics; meanwhile `./start-docker.sh` still boots the full 1 Hz demo stack with zero new flags.

## Technical Plan (Architecture)

### 1. Staged System & Benchmark Data Flow

To prevent cross-service CPU and memory thrashing on the 4-core / 11 GiB Linux host, benchmark execution separates storage microbenchmarks, core Kafka ingestion/lookup, live saturation scraping, and Elasticsearch batch indexing into four explicit stages:

```mermaid
flowchart LR
    subgraph "Stage 0: Standalone JVM (JMH)"
        JMH["JMH Harness (jmh-core)"] -->|"BitCaskConfig / ParquetArchiverConfig"| ENGINE["BitCaskStore, AvroSerializer, ParquetArchiver"]
    end

    subgraph "Stage 1 & Stage 2: Core Ingest + Opt-In Monitoring"
        PROD["my_producer (burst or 1 Hz mode)"] -->|"Avro + CreateTime ms"| KAFKA["Kafka Broker (3 partitions: weather-stations, rain-alerts)"]
        KAFKA --> STREAM["my_stream WarningApp (3 stream threads + headers)"]
        STREAM -->|"rain-alerts + x-source-create-ms"| PROBE["Alert Latency Probe"]
        KAFKA -->|"ConsumerRecord (CreateTime)"| CONS["ConsumerLoop (rebalance listener, max.poll.records)"]
        CONS -->|"IngestEnvelope"| PIPE["Pipeline (10k ArrayBlockingQueue, 80%/50% pause/resume)"]
        PIPE --> BC["BitCaskStore (ByteBuffer + FsyncMode + async HintFile)"]
        PIPE -->|"drainTo batches"| PQ["ParquetArchiver (2-thread ParquetWriter pool)"]
        CLI["bitcask_client.sh -bench-key"] -->|"HTTP :8080 (/view-key, /view-all)"| BC
        PROM["Prometheus + Grafana (--profile monitoring)"] -->|"HTTP :9090 (/metrics, /health)"| CONS
    end

    subgraph "Stage 3: Decoupled Search Indexing"
        PQVOL[("parquet-shared-storage")] --> IDX["parquet_es_indexer (chunked 500-doc bulk, mtime sort)"]
        IDX --> ES["Elasticsearch (1 GiB heap in Stage 3)"]
    end
```

### 2. Shared Configuration & Sub-Second Timing Contracts (`shared_model`)

1. **Injected Engine Configuration Records**:
   - Extract immutable configuration objects (`BitCaskConfig` holding segment size, `DISK_FLUSH_THRESHOLD`, `HINT_FLUSH_THRESHOLD`, `FsyncMode`; `ParquetArchiverConfig` holding output path, batch size, flush interval seconds, flush worker count, flush queue capacity, row-group size; `ProducerBurstConfig` holding mode, target rate, station count, duration, drop rate, and start station ID) so Stage 0 JMH and unit tests instantiate engines deterministically without mutating process-wide environment variables.
   - Keep `AppConfigs` as the backward-compatible environment adapter used by `Main`, `Producer`, `WarningApp`, and Docker/Kubernetes deployments. Remove dead `PARQUET_FLUSH_INTERVAL_MINS` wiring in favor of `PARQUET_FLUSH_INTERVAL_SECS`, fix `AppConfigs.getCompactionInterval()` error text (`3` vs. `5`), and preserve existing default values when new benchmark variables are unset.
2. **Sub-Second Latency Propagation Without Modifying `StatusMessage.avsc`**:
   - Keep `StatusMessage.avsc` (`status_timestamp` in whole epoch seconds) untouched so Schema Registry schemas and Elasticsearch/Kibana `@timestamp` mappings stay backward compatible.
   - Rely on Kafka `CreateTime` (`ConsumerRecord.timestamp()` in milliseconds) stamped at send time on `weather-stations` (plus optional `x-produce-ms` header on burst records) and wrap decoded messages inside `base_central_station` in an immutable `IngestEnvelope(StatusMessage message, long createTimeMs, long enqueueNanos)`.
   - Preserve `Pipeline.process(StatusMessage)` as a delegating overload (`process(msg, System.currentTimeMillis())`) so existing unit tests continue compiling without modification.

### 3. Parameterized Burst Producer & Stream Alert Latency (`my_producer`, `my_stream`)

1. **Dual-Mode `my_producer` (`ProducerLoop`) & `84eb2ba` Baseline Reuse**:
   - When `PRODUCER_MODE` is unset or `demo`, `ProducerLoop` runs unchanged (`StationIdAllocator`, `1` station ID, `1 Hz` interval, `10%` simulated drops).
   - When `PRODUCER_MODE=burst`, `my_producer` bypasses `StationIdAllocator` conflict and emits across `BURST_STATION_COUNT` (`1,000`) distinct keys (`station_id = BURST_STATION_ID_START .. start + count - 1`) using per-station `AtomicLong[]` sequence counters (preventing false `s_no` gap storms downstream), token-bucket / fixed-interval pacing (`1,000` or `5,000` events/sec), configurable `BURST_DROP_RATE` (`0.0` default for throughput/latency runs; `0.10` when testing gap synthesis), and unique Kafka `client.id` suffixes. Emit a structured CLI summary on exit (`attempted`, `simulated_drops`, `sent`, `acked`, `errors`, `achieved_rps`).
   - During Before (`84eb2ba`) Stage 1 runs, `docker-compose.bench.yml` injects this parameterized `my_producer` image against `consumer` and `stream` built from the isolated `84eb2ba` worktree so both Before and After receive identical 3-partition, 1,000-station traffic.
2. **Multi-Threaded `WarningApp` & Alert Latency Measurement (`my_stream`)**:
   - Set `StreamsConfig.NUM_STREAM_THREADS_CONFIG` (`KAFKA_STREAM_THREADS`, default `3` in Compose burst runs) to match the `3`-partition `weather-stations` and `rain-alerts` topics.
   - Replace `mapValues` with `processValues` (`FixedKeyProcessorContext`) to read the source `CreateTime` (`context.currentSystemTimeMs()` vs. `record.timestamp()`) and attach `x-source-create-ms` and `x-alert-emit-ms` headers (plus `s_no` in the JSON payload if useful for tracing) onto `rain-alerts` records—fixing the trap where Kafka Streams copies input `CreateTime` verbatim onto outputs.
   - Register `streams.setUncaughtExceptionHandler(...)` (exit non-zero on fatal stream thread errors), `streams.setStateListener(...)`, and a resilient deserialization exception handler (`LogAndContinueExceptionHandler`) so malformed messages do not silently stall the container on `Thread.currentThread().join()`.
   - Provide a small CLI probe runner (`AlertLatencyProbe`) in `my_stream` (used during Stage 1 verification, not as a permanent daemon) that reads `rain-alerts` headers/`CreateTime` on the shared host clock to compute `P50/P95/P99` alert latency against the `<= 100 ms` SLA.
   - Demote per-record `INFO` logs in `ProducerLoop` to `DEBUG` and fix logger package names in `my_producer/src/main/resources/log4j2.xml` (`com.weather.my_prod`) and `my_stream/src/main/resources/log4j2.xml` (`com.weather.my_stream`).

### 4. Ingestion Backpressure, BitCask Engine & Concurrent Parquet Archival (`base_central_station`)

1. **Rebalance-Safe `ConsumerLoop` & Bounded `Pipeline` Backpressure**:
   - Register a `ConsumerRebalanceListener` on `ConsumerLoop`'s `KafkaConsumer` so newly assigned partitions reflect the current `paused` state immediately on rebalance (preventing silent un-paused consumption across `3` partitions during overload).
   - Bound `ConsumerConfig.MAX_POLL_RECORDS_CONFIG` (e.g., `250`, configurable via `KAFKA_MAX_POLL_RECORDS`) so a single `poll()` batch cannot exhaust the `2,000`-slot headroom between `HIGH_WATERMARK` (`80%`) and `PARQUET_QUEUE_CAPACITY` (`10,000`) before `consumer.pause(assigned)` fires—keeping `ConsumerLoop` out of blocking `parquetQueue.put()` on the poll thread.
   - Guard `Pipeline`'s `s_no` gap-synthesis loop with a configurable cap per event (logging and counting excess gaps via Micrometer) and enqueue `IngestEnvelope` items carrying `enqueueNanos` to distinguish queue dwell time from Parquet write time.
2. **BitCask Write Buffering, Durability Modes, Async Hint Files & Read Resilience**:
   - **Write buffering & `FsyncMode` (`SegmentFile`)**: Replace unbuffered `DataOutputStream(new FileOutputStream(...))` (five syscalls per `appendEntry()`) with a single reusable `ByteBuffer` encoding header (`24` bytes) + payload written into a buffered `FileChannel` / `BufferedOutputStream` wrapper, reusing a `CRC32` instance on `writeLock`. Support three explicit durability policies (`BUFFERED`, `BATCHED_FSYNC`, `PER_RECORD_FSYNC`) using `FileChannel.force(false)` while preserving the exact `24`-byte `DataEntry` header and `28`-byte `HintEntry` wire layout (`HintFile.java` comment corrected from `24` to `28`).
   - **O(1) Rollover & Async `HintFile` (`BitCaskStore`)**: Maintain an in-memory list/map of `HintEntry` records for the active segment as keys are appended. On segment rotation inside `writeLock`, swap `activeSegment` to the newly opened segment and detach the sealed segment's hint entries to a single-thread background hint writer (`hint-writer`) outside `writeLock`, replacing the `O(N_total_keys)` `inMemoryIndex` scan (`writeHintFileQuietly()`) with `O(N_segment_keys)` off-lock serialization. Graceful `close()` drains pending hint writes; crashes prior to async completion recover safely via `recoverSegmentsWithoutHints()`.
   - **Compaction Read Safety & `/view-all` Streaming (`BitCaskStore`, `BitCaskServer`)**: Add a single bounded retry inside `BitCaskStore.get(long)` when reading a segment throws `ClosedChannelException` (following `inMemoryIndex` to the newly compacted segment so concurrent compaction does not emit spurious `404` responses), and reuse `ThreadLocal` `ByteBuffer(HEADER_SIZE)` and `CRC32` instances on reads. Stream `GET /view-all` chunked output directly to `exchange.getResponseBody()` (`sendResponseHeaders(200, 0)`) instead of concatenating all entries in one heap `StringBuilder`. Demote per-entry recovery `INFO` logs in `BitCaskStore` and `HintFile` to `DEBUG`.
3. **2-Thread `ParquetArchiver` Flush Pool & Error Accounting**:
   - Cache Hadoop `Configuration` once per `ParquetArchiver` instance, remove the per-record `INFO` log in `ParquetArchiver.add()`, and have `Pipeline`'s `parquet-async-writer` drain batches from `parquetQueue` via `drainTo` (reducing lock acquisition frequency).
   - When a partition batch reaches `BATCH_SIZE` (`1,000`) or times out in `flushStalePartitions()`, submit the immutable `List<StatusMessage>` batch to a bounded 2-thread `ThreadPoolExecutor` (`ArrayBlockingQueue<>(4)` + `CallerRunsPolicy`, explicit smaller `ParquetWriter` row-group/page size sized for container RAM). Backpressure from slow disk writes propagates directly through `CallerRunsPolicy` -> `parquet-async-writer` -> `parquetQueue` -> `ConsumerLoop.pause()`.
   - On `flush()` `IOException`, increment a Micrometer flush-error counter and record failed status rather than silently dropping the batch; drain the flush executor deterministically inside `ParquetArchiver.close()`.

### 5. Isolated Admin `/metrics` Server & Telemetry Schema (`base_central_station`)

1. **Dedicated Admin `HttpServer` (`:9090` / `METRICS_PORT`)**:
   - Add `micrometer-core` and `micrometer-registry-prometheus` strictly to `base_central_station`.
   - When `METRICS_ENABLED=true` (active in Stage 2 / `--profile monitoring`, optional in Stage 1), start `MetricsServer` on `METRICS_PORT` (`9090`) using its own 2-thread daemon executor serving `GET /metrics` (Prometheus scrape text) and `GET /health` (consumer + store + archiver liveness). Keeping `/metrics` off `:8080` guarantees `-bench-key` saturation of `BitCaskServer`'s `ArrayBlockingQueue<>(1024)` + `AbortPolicy` never breaks Prometheus scrapes or `BitCaskServerTest`.
2. **Bounded-Cardinality Metric Contract**:
   - Bind standard `KafkaClientMetrics`, `JvmMemoryMetrics`, `JvmGcMetrics`, `JvmThreadMetrics`, `ProcessorMetrics`, and `FileDescriptorMetrics`.
   - Register custom metrics (strictly low-cardinality tags such as `mode`, `status`, `outcome`—never `station_id`):
     - `weather_pipeline_queue_size` (gauge) and `weather_pipeline_queue_capacity` (gauge)
     - `weather_consumer_paused` (gauge `0|1`), `weather_consumer_pause_transitions_total` (counter), `weather_consumer_paused_seconds_total` (timer/counter), `weather_consumer_rebalances_total` (counter)
     - `weather_ingest_e2e_latency` (timer with histogram buckets: `nowMs - createTimeMs`) and `weather_parquet_queue_dwell` (timer)
     - `weather_pipeline_records_total{status="received|dropped_synthesized"}` and `weather_pipeline_dlq_total{outcome="ok|error"}`
     - `weather_bitcask_put_latency`, `weather_bitcask_get_latency`, `weather_bitcask_hint_write_latency`, `weather_bitcask_compaction_latency` (timers) plus `weather_bitcask_index_keys` (gauge) and `weather_bitcask_http_rejected_total` (counter wrapped around `BitCaskServer` `AbortPolicy`)
     - `weather_parquet_flush_latency`, `weather_parquet_flush_records_total`, `weather_parquet_flush_bytes_total`, and `weather_parquet_flush_errors_total`

### 6. Stage 3 Search Indexer Fixes (`parquet_es_indexer`)

- **Preserve `status` & Schema Mapping**: Read `record.get("status")` in `ParquetRecordReader` (mapping null to `"RECEIVED"`) instead of leaving `StatusMessage.status` at its default, and map `"status"` as `keyword` in `ElasticsearchBulkIndexer.ensureIndex()`.
- **Eliminate Heap/Logging/Config Overhead**: Share one Hadoop `Configuration` instance across `ParquetRecordReader` calls, demote all 5 per-record `INFO` logs across `ParquetRecordReader` and `StatusDocumentMapper` to `DEBUG`, and stream records directly in `500`-doc bulk chunks inside `IndexerMain` instead of buffering entire files in `List<StatusMessage>`.
- **Chronological Ordering & Resilient Scheduling**: Sort discovered `.parquet` files in `ParquetFileScanner` by `Files.getLastModifiedTime()` (oldest first) rather than random UUID path order. In `ElasticsearchBulkIndexer.bulkIndex()`, return/throw a failure summary on partial `BulkResponse.errors()` so `IndexerMain` does not call `IndexedFileTracker.markIndexed()` on partially failed files. Catch exceptions inside `IndexerMain.runIndexingCycle()` rather than rethrowing into `scheduleAtFixedRate()`, add a JVM shutdown hook, and log per-cycle/file `docs/sec` and batch duration summaries.

### 7. Stage 0 JMH Harness, Load Client, Compose Isolation & Deliverables

1. **Stage 0 JMH Harness**:
   - Add a `jmh` Maven profile (or lightweight `benchmarks` submodule depending on `shared_model` and `base_central_station`) with `jmh-core` and `jmh-generator-annprocess` (built as a shaded `benchmarks.jar` only when the benchmark profile is active so default `mvn package` containers stay slim).
   - Define parameterized `@Benchmark` classes covering: `BitCaskStoreBenchmark` (`put` across `BUFFERED`, `BATCHED_FSYNC`, `PER_RECORD_FSYNC`; `get` point lookups; `writeHintFileQuietly` / segment rotation across `1,000`, `10,000`, `100,000` keys; startup recovery `.hint` vs. `.data` scan), `AvroSerializerBenchmark`, and `ParquetArchiverBenchmark` (`add` + 1 vs. 2 flush workers).
2. **`bitcask_client.sh -bench-key` Accuracy Fixes**:
   - Separate `lat_2xx[]` from `404`/`5xx`/`000` errors so connection resets and missing keys never drag `P50`/`P95`/`P99` toward `0 ms`.
   - Add `--strict-keys` (or fail non-zero when `-keys` is omitted and `/view-all` fails/times out instead of silently falling back to `1-10`), add `-d=<SECONDS>` duration mode and `--warmup=<N>` requests, return non-zero when unexpected `5xx`/`000` failures exceed a configurable tolerance, and add `--json=<path>` output alongside stdout.
3. **Docker Compose Topology, Resource Caps & `84eb2ba` Worktree Isolation**:
   - **Default `docker-compose.yml`**: Keep all existing services profile-less so `./start-docker.sh` and `./start_search_stack.sh` work unchanged out of the box. Fix `kafka-setup` to create `weather-stations` (`3` partitions), `rain-alerts` (`3` partitions), `weather-dead-letter` (`1` partition), and `weather-station-ids` (`1` partition, infinite retention `-1`), validating topic partition counts on startup (never setting broker-wide `KAFKA_NUM_PARTITIONS=3`). Replace unused `PARQUET_FLUSH_INTERVAL_MINS: 60` with `PARQUET_FLUSH_INTERVAL_SECS: 30`, place `client` behind `profiles: ["tools"]` so `docker compose up` does not boot-and-exit an unused client container, and place `prometheus` + `grafana` behind `profiles: ["monitoring"]` (with provisioned datasource and `base_central_station` saturation dashboard).
   - **Benchmark Override (`docker-compose.bench.yml`)**: Enforce strict memory/CPU budgets (`JAVA_TOOL_OPTIONS` `-Xms/-Xmx` + `mem_limit`/`cpus`) tailored for 4 cores / 11 GiB (Stage 1/2 budget: Kafka `1g`, Schema Registry `512m`, Producer `512m`, Stream `512m`, Consumer `1536m`, plus Prometheus `384m` and Grafana `256m` in Stage 2; Stage 3 budget with ingestion stopped: Elasticsearch `1g`, Indexer `512m`), mount `./benchmark_results/jfr:/app/jfr` for JFR startup recordings, and support `PRODUCER_IMAGE` override so `84eb2ba` worktree runs (`-p weather_before` + `docker compose down -v`) receive identical burst load from the parameterized `my_producer` image without modifying `84eb2ba` source. Note: Stage 1 containers using JFR attach (`-XX:StartFlightRecording`) work natively on `eclipse-temurin:21-jre` at JVM startup via `JAVA_TOOL_OPTIONS` without requiring full JDK `jcmd` inside runtime images, while host `jfr` CLI / JDK Mission Control parses `.jfr` files into summaries and flamegraph SVGs.
4. **Documentation & Artifact Outputs**:
   - Store raw JSON/CSV run outputs, JFR summaries/flamegraph SVGs, and Grafana/matplotlib SVG charts under `benchmark_results/` (or `docs/benchmarks/`).
   - Add a concise, scannable **Performance & Bottleneck Analysis** section to `README.md` containing: hardware & durability assumptions (4-core / 11 GiB, OS page cache vs. `fsync`), SLA Targets vs. Measured Results table, Before (`84eb2ba`) vs. After bottleneck breakdown table, backpressure/crash-recovery evidence, and visual charts.
   - Put complete Stage 0–3 execution commands and `git worktree` reproduction instructions in `BENCHMARKS.md`, and reconcile drifted CLI flags, ZooKeeper references, and BitCask header specs in `DESIGN_SPEC.md`.

## Alternatives Considered

### Alternative A: Drop Micrometer, Prometheus, and Grafana (`--profile monitoring`) for JFR and `/stats` Only

* **Pros**: Eliminates `micrometer-core` / `micrometer-registry-prometheus` dependencies, Prometheus/Grafana container overhead, and dashboard provisioning files on a 4-core / 11 GiB host.
* **Cons**: Lacks continuous time-series visualization of `parquetQueue` utilization (`>= 80%` / `<= 50%`) and `ConsumerLoop` `pause()`/`resume()` oscillations under saturation bursts.
* **Reason for Rejection**: Rejected by author: live Grafana saturation charts provide visual proof of queue backpressure for reviewers, and isolating Prometheus/Grafana behind `--profile monitoring` plus a dedicated `:9090` `/metrics` listener keeps Stage 0 and Stage 1 benchmarks free of monitoring overhead.

### Alternative B: Replace `jmh-core` with an Ad-Hoc `System.nanoTime()` Java Driver

* **Pros**: Avoids adding `jmh-core` and `jmh-generator-annprocess` or a shaded `benchmarks.jar` profile to the Maven build.
* **Cons**: Requires manually implementing fork isolation, JVM warmup stabilization, blackhole dead-code guards, and percentile summaries across pure-CPU (`AvroSerializer`) and key-scaling (`writeHintFileQuietly`) tests.
* **Reason for Rejection**: Rejected by author: JMH provides repeatable warmup, fork isolation, and dead-code prevention for comparing `AvroSerializer`, `writeHintFileQuietly()` across `1k`/`10k`/`100k` keys, and `SegmentFile` buffered vs. `fsync` modes.

### Alternative C: Measurement ("Ruler") Fixes Only Without Storage, Archival, and Indexer Optimizations

* **Pros**: Smaller diff footprint touching only logging levels, `bitcask_client.sh`, `ProducerLoop` burst pacing, and Compose topology.
* **Cons**: Leaves unbuffered 5-syscall `SegmentFile` writes, `O(N_total_keys)` `writeHintFileQuietly()` scans under `writeLock`, single-threaded synchronous `ParquetArchiver` flushing, `ConsumerLoop` rebalance pause drift, and `parquet_es_indexer` `status`/error bugs unresolved.
* **Reason for Rejection**: Rejected by author: fixing those bottlenecks enables verified Before (`84eb2ba`) vs. After engineering comparisons across the full pipeline rather than documenting known defects unfixed.

### Alternative D: Modify `StatusMessage.avsc` to Store Millisecond Timestamps

* **Pros**: Places sub-second event emission timestamps inside Avro records, Parquet files, and Elasticsearch documents directly.
* **Cons**: Breaks Schema Registry backward/forward compatibility with existing `status_timestamp` epoch-second consumers, `StatusDocumentMapper` (`Instant.ofEpochSecond`), and Kibana `@timestamp` mappings.
* **Reason for Rejection**: Rejected by author: keeping `StatusMessage.avsc` unchanged preserves Schema Registry compatibility while Kafka `CreateTime` (ms) and record headers supply sub-second Stage 1/2 timing.

### Alternative E: Run All Services Simultaneously in One Benchmark Stage

* **Pros**: Single `docker compose up` invocation for all load, alerting, storage, search, and dashboard metrics.
* **Cons**: Running Kafka, Schema Registry, burst producers, Kafka Streams, BitCask, Elasticsearch, Kibana, Prometheus, and Grafana concurrently on 4 cores / 11 GiB causes CPU throttling and memory/swap thrashing, attributing Elasticsearch and Grafana resource pressure to BitCask latencies.
* **Reason for Rejection**: Rejected by author: splitting execution into Stages 0–3 isolates storage, streaming, monitoring, and search indexing measurements within host limits.

### Alternative F: Include Minikube in Latency and Saturation Benchmarks

* **Pros**: Produces benchmark numbers under Kubernetes pod orchestration matching `k8s/`.
* **Cons**: `minikube start --memory=8192` consumes most of the host's 11 GiB RAM before containers run, adding hypervisor/VM virtualization overhead and swap distortion.
* **Reason for Rejection**: Rejected by author: Minikube remains a functional smoke deployment target only, with performance numbers anchored on native Linux JVM and Docker Compose.

### Alternative G: Keep Kafka Topics at 1-Partition Auto-Create

* **Pros**: Zero changes to `kafka-setup` in `docker-compose.yml`.
* **Cons**: Limits `weather-stations` and `rain-alerts` to one partition, blocking multi-threaded `WarningApp` stream processing and misrepresenting Kafka horizontal partitioning.
* **Reason for Rejection**: Rejected by author: explicitly create `weather-stations` and `rain-alerts` with `3` partitions in `kafka-setup` while keeping `weather-station-ids` at `1` partition (`StationIdAllocator` requirement).

### Alternative H: Standalone External Burst Generator Service Instead of Parameterizing `my_producer`

* **Pros**: Keeps `my_producer` (`ProducerLoop.java`) strictly dedicated to `1 Hz` single-station simulation and yields symmetric producer binaries across `84eb2ba` and `After`.
* **Cons**: Duplicates Avro `StatusMessage` generation and Kafka producer setup in a second entry point while leaving `my_producer` itself unable to generate burst traffic.
* **Reason for Rejection**: Rejected by author: parameterizing `my_producer` (`ProducerLoop`) via env vars keeps one producer implementation (with `1 Hz` preserved as default) and lets `docker-compose.bench.yml` reuse that container to drive `84eb2ba` downstream services.

### Alternative I: Expose `/metrics` on Existing `BitCaskServer` Port `:8080`

* **Pros**: Maintains a single container port (`:8080`) across Docker Compose and Kubernetes.
* **Cons**: Because JDK `HttpServer.setExecutor()` applies server-wide across all contexts on `:8080`, `/metrics` shares `BitCaskServer`'s `ArrayBlockingQueue<>(1024)` and `AbortPolicy`, causing Prometheus scrapes to fail whenever `-bench-key` saturates `:8080` (or requiring executor wrappers around `BitCaskServerTest` pool guarantees).
* **Reason for Rejection**: Rejected by author: exposing `/metrics` and `/health` on a dedicated `:9090` admin HTTP listener with its own 2-thread executor keeps observability responsive during `:8080` overload.

### Alternative J: Single Flush Thread or Partition-Key-Sharded Pool for `ParquetArchiver`

* **Pros**: Preserves strict single-hour file write ordering and uses lower off-heap row-group memory (`1` writer active) or parallelizes across distinct historical hour partitions.
* **Cons**: Because `PartitionKey` groups strictly by UTC hour, 100% of live 30–60s burst records share one `PartitionKey`, collapsing a partition-sharded pool to a single active writer thread and capping archival throughput at one CPU core.
* **Reason for Rejection**: Rejected by author: a bounded 2-thread `ParquetWriter` pool over rolled batches with `CallerRunsPolicy` parallelizes live same-hour Snappy/Parquet writes across two cores while propagating slow-disk backpressure into `parquetQueue` and `ConsumerLoop.pause()`.

--------------------------------------------------------------------------------

## Non-Functional Requirements

* **Performance & Host Resource Isolation**: All Compose stages must run within explicit `-Xmx` and container memory caps sized for 4 cores / 11 GiB without host swap thrashing; `/metrics` scraping must not degrade `:8080` `/view-key` latency, and JMH benchmarks must execute in isolated forks with explicit `BUFFERED` vs. `FSYNC` durability reporting.
* **Compatibility & Data Integrity**: `StatusMessage.avsc`, `.data` 24-byte entry headers, `.hint` 28-byte records, `StationIdAllocator` single-partition offset invariants (`weather-station-ids`), and default `./start-docker.sh` 1 Hz behavior remain backward compatible. `84eb2ba` baseline runs and `After` runs must execute under separate Compose project names and cleared volumes (`down -v`).
* **Rollout & Rollback Safety**: Benchmark overrides (`docker-compose.bench.yml`), JFR flags (`JAVA_TOOL_OPTIONS`), and Stage 2 monitoring (`--profile monitoring`) are opt-in and reversible by omitting override flags or setting `PRODUCER_MODE=demo` / `METRICS_ENABLED=false`.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

### Target Files to Create/Modify

#### 1. `./pom.xml` (Modify)
* **Type / Scope**: Root Maven POM build & dependency management
* **Proposed Changes**: Add dependency versions (`micrometer.version`, `jmh.version`), declare optional `benchmarks` module under a `<profile id="jmh">` (active via `-Pjmh` so standard Docker image builds via `mvn clean package -Dmaven.test.skip=true` skip building `benchmarks.jar`), and manage `micrometer-core`, `micrometer-registry-prometheus`, `jmh-core`, and `jmh-generator-annprocess` coordinates.
* **Rationale**: Keeps production container builds unchanged while pinning versions centrally across modules and enabling isolated Stage 0 JMH execution.

#### 2. `./shared_model/src/main/java/com/weather/config/BitCaskConfig.java`, `./shared_model/src/main/java/com/weather/config/ParquetArchiverConfig.java`, `./shared_model/src/main/java/com/weather/config/ProducerBurstConfig.java` (Create)
* **Type / Scope**: Shared immutable configuration records / POJOs
* **Proposed Changes**: Define `BitCaskConfig(Path storeDirectory, long maxSegmentSizeBytes, int diskFlushThreshold, int hintFlushThreshold, long compactionIntervalMins, FsyncMode fsyncMode)` (with `FsyncMode` enum `BUFFERED`, `BATCHED_FSYNC`, `PER_RECORD_FSYNC`), `ParquetArchiverConfig(String baseOutputPath, int batchSize, int flushIntervalSecs, int flushWorkers, int flushQueueCapacity, int rowGroupSizeBytes, int pageSizeBytes)`, and `ProducerBurstConfig(String mode, int ratePerSec, int stationCount, int durationSecs, double dropRate, long stationIdStart)`.
* **Rationale**: Allows Stage 0 JMH benchmarks and JUnit tests to inject configuration directly without mutating process-wide `System.getenv()` state.

#### 3. `./shared_model/src/main/java/com/weather/config/AppConfigs.java` (Modify)
* **Type / Scope**: Environment-variable configuration adapter
* **Proposed Changes**: Add getters and factory builders (`toBitCaskConfig()`, `toParquetArchiverConfig()`, `toProducerBurstConfig()`) backed by optional env vars (`PRODUCER_MODE` default `"demo"`, `BURST_RATE_PER_SEC` default `1000`, `BURST_STATION_COUNT` default `1000`, `BURST_DURATION_SECS` default `60`, `BURST_DROP_RATE` default `0.0`, `BURST_STATION_ID_START` default `1`, `KAFKA_STREAM_THREADS` default `1`, `KAFKA_MAX_POLL_RECORDS` default `250`, `BITCASK_FSYNC_MODE` default `"BUFFERED"`, `PARQUET_FLUSH_WORKERS` default `2`, `PARQUET_FLUSH_QUEUE_CAPACITY` default `4`, `PARQUET_ROW_GROUP_SIZE_BYTES` default `1048576`, `METRICS_ENABLED` default `false`, `METRICS_PORT` default `9090`). Remove/deprecate unused `getParquetFlushIntervalMins()` references in runtime wiring in favor of `getParquetFlushIntervalSecs()`, and fix `getCompactionInterval()` fallback log/comment from `5` to `3`.
* **Rationale**: Keeps existing env var defaults identical for `./start-docker.sh` while exposing all benchmark, durability, concurrency, and observability controls.

#### 4. `./shared_model/src/test/java/com/shared_model/AppConfigsTest.java` (Create)
* **Type / Scope**: Unit tests for configuration defaults and parser bounds
* **Proposed Changes**: Verify default values for all new config accessors, `FsyncMode` parsing fallback, and invalid numeric fallback handling.
* **Rationale**: Prevents configuration regressions across both 1 Hz demo and burst profiles.

#### 5. `./my_producer/src/main/java/com/weather/my_prod/Producer.java` (Modify)
* **Type / Scope**: Kafka Avro producer factory
* **Proposed Changes**: Add `createProducer(String clientId, boolean burstTuning)` (delegating existing `createProducer()` to keep callers unchanged) that sets unique `CLIENT_ID_CONFIG` per instance and optionally applies burst producer tuning (`LINGER_MS_CONFIG`, `BATCH_SIZE_CONFIG`, `COMPRESSION_TYPE_CONFIG` via env/config) while retaining `LongSerializer` + `KafkaAvroSerializer`.
* **Rationale**: Prevents duplicate `client.id` collisions across producer instances and removes artificial single-record batching overhead under `1,000`–`5,000` events/sec load.

#### 6. `./my_producer/src/main/java/com/weather/my_prod/ProducerLoop.java` (Modify)
* **Type / Scope**: Telemetry generator loop (`demo` 1 Hz and `burst` modes)
* **Proposed Changes**: Accept `ProducerBurstConfig` via an overloaded constructor while keeping `ProducerLoop(Producer)` defaulting to `1 Hz` (`StationIdAllocator`, `10%` drops). In `burst` mode: allocate per-station `AtomicLong[]` counters (`BURST_STATION_COUNT` entries), skip `StationIdAllocator`, cycle across `stationIdStart .. stationIdStart + count - 1` at `BURST_RATE_PER_SEC` using nanosecond pacing until `BURST_DURATION_SECS` expires, attach optional `x-produce-ms` header alongside Kafka `CreateTime`, honor `BURST_DROP_RATE`, demote per-message send/drop `INFO` logs to `DEBUG`, and print a structured end-of-run summary (`attempted`, `simulated_drops`, `sent`, `acked`, `errors`, `achieved_rps`).
* **Rationale**: Enables repeatable `1,000` events/sec SLA checks and `5,000` events/sec saturation bursts across `1,000` distinct keys (also usable to drive `84eb2ba` downstream services) without breaking the default `1 Hz` demo.

#### 7. `./my_producer/src/main/resources/log4j2.xml` (Modify)
* **Type / Scope**: Logging configuration
* **Proposed Changes**: Fix logger name from `com.my_prod` to `com.weather.my_prod` at `INFO` level so application logs respect configured appenders and do not spill `DEBUG` traces via root fallback.
* **Rationale**: Stops misconfigured logger routing and suppresses per-record stdout flooding during bursts.

#### 8. `./my_producer/src/test/java/com/weather/my_prod/ProducerLoopTest.java` (Modify)
* **Type / Scope**: Unit tests for burst pacing and per-station sequence tracking
* **Proposed Changes**: Add tests verifying multi-station key distribution (`1..N`), independent per-station monotonic `s_no` sequences, `BURST_DROP_RATE=0.0` vs. `0.10` accounting, and unchanged default `1 Hz` single-station mode.
* **Rationale**: Guarantees burst traffic does not synthesize unintended `s_no` gap storms in `Pipeline`.

#### 9. `./my_stream/src/main/java/com/weather/my_stream/WarningApp.java` (Modify)
* **Type / Scope**: Kafka Streams real-time rain-alert processor
* **Proposed Changes**: Configure `StreamsConfig.NUM_STREAM_THREADS_CONFIG` (`AppConfigs.getStreamThreads()`), `DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG` (`LogAndContinueExceptionHandler`), `streams.setUncaughtExceptionHandler(...)` (triggering `CountDownLatch` shutdown and non-zero exit on fatal thread errors), and `streams.setStateListener(...)`. Replace `mapValues` with `processValues` (`FixedKeyProcessorContext`) to capture input `CreateTime` (`record.timestamp()`), emit `x-source-create-ms` and `x-alert-emit-ms` headers on `rain-alerts`, and include `s_no` in the JSON alert object alongside `station_id`, `status_timestamp`, `humidity`, `alert_type`, and `message`.
* **Rationale**: Enables parallel processing across 3 partitions, eliminates silent stream-thread death, and fixes the Kafka Streams `CreateTime` propagation trap so alert latency is measurable.

#### 10. `./my_stream/src/main/java/com/weather/my_stream/AlertLatencyProbe.java` and `./my_stream/src/test/java/com/weather/my_stream/WarningAppTest.java` (Create)
* **Type / Scope**: Stage 1 CLI latency probe and Kafka Streams unit/topology test
* **Proposed Changes**: Create `AlertLatencyProbe` (runnable via `java -cp ... com.weather.my_stream.AlertLatencyProbe` during Stage 1 verification) consuming `rain-alerts` with a unique group ID to measure `System.currentTimeMillis() - x-source-create-ms` (and `x-alert-emit-ms - x-source-create-ms`), printing `count`, `P50`, `P95`, `P99`, and `max` in ms (with optional `--json` output). Add `WarningAppTest` using `TopologyTestDriver` (adding `kafka-streams-test-utils` in `test` scope inside `./my_stream/pom.xml` and `./pom.xml`) to verify header propagation and alert filtering.
* **Rationale**: Verifies the `<= 100 ms` alert SLA without adding Micrometer HTTP endpoints to `my_stream`.

#### 11. `./my_stream/pom.xml` and `./my_stream/src/main/resources/log4j2.xml` (Modify)
* **Type / Scope**: Module POM and logging configuration
* **Proposed Changes**: Add `kafka-streams-test-utils` (`test` scope) to `./my_stream/pom.xml` and fix logger package name from `com.my_stream` to `com.weather.my_stream` at `INFO` level in `log4j2.xml`.
* **Rationale**: Enables offline Kafka Streams topology verification and suppresses accidental debug log noise.

#### 12. `./base_central_station/pom.xml` (Modify)
* **Type / Scope**: Central ingestion & storage module POM
* **Proposed Changes**: Add `micrometer-core` and `micrometer-registry-prometheus` dependencies.
* **Rationale**: Supplies Prometheus registry and standard Kafka/JVM binders exclusively to `base_central_station`.

#### 13. `./base_central_station/src/main/java/com/weather/metrics/StationMetrics.java` and `./base_central_station/src/main/java/com/weather/metrics/MetricsServer.java` (Create)
* **Type / Scope**: Observability registry and isolated `:9090` admin HTTP server
* **Proposed Changes**: Create `StationMetrics` wrapping `PrometheusMeterRegistry` (with a no-op/simple fallback when `METRICS_ENABLED=false`), registering `KafkaClientMetrics`, `JvmMemoryMetrics`, `JvmGcMetrics`, `JvmThreadMetrics`, `ProcessorMetrics`, `FileDescriptorMetrics`, and bounded-tag custom meters (`weather_pipeline_queue_size`, `weather_pipeline_queue_capacity`, `weather_consumer_paused`, `weather_consumer_pause_transitions_total`, `weather_consumer_paused_seconds_total`, `weather_consumer_rebalances_total`, `weather_ingest_e2e_latency`, `weather_parquet_queue_dwell`, `weather_pipeline_records_total`, `weather_pipeline_dlq_total`, `weather_bitcask_put_latency`, `weather_bitcask_get_latency`, `weather_bitcask_hint_write_latency`, `weather_bitcask_compaction_latency`, `weather_bitcask_index_keys`, `weather_bitcask_http_rejected_total`, `weather_parquet_flush_latency`, `weather_parquet_flush_records_total`, `weather_parquet_flush_bytes_total`, `weather_parquet_flush_errors_total`). Create `MetricsServer` binding a dedicated `HttpServer` on `METRICS_PORT` (`9090`) with a 2-thread daemon executor exposing `GET /metrics` and `GET /health`.
* **Rationale**: Delivers Stage 2 Prometheus telemetry without sharing port `:8080`'s bounded `AbortPolicy` pool with `/view-key`.

#### 14. `./base_central_station/src/main/java/com/weather/pipeline/IngestEnvelope.java` (Create)
* **Type / Scope**: Internal timing and metadata wrapper
* **Proposed Changes**: Define immutable record `IngestEnvelope(StatusMessage message, long createTimeMs, long enqueueNanos)`.
* **Rationale**: Propagates Kafka `CreateTime` (ms) and queue enqueue timestamps across `ConsumerLoop -> Pipeline -> ParquetArchiver` without modifying `StatusMessage.avsc`.

#### 15. `./base_central_station/src/main/java/com/weather/consumer/BaseStationConsumer.java` and `./base_central_station/src/main/java/com/weather/consumer/ConsumerLoop.java` (Modify)
* **Type / Scope**: Kafka consumer factory and polling/backpressure loop
* **Proposed Changes**: In `BaseStationConsumer`, set `ConsumerConfig.MAX_POLL_RECORDS_CONFIG` (`AppConfigs.getKafkaMaxPollRecords()`, default `250`). In `ConsumerLoop`, extract `record.timestamp()` (fallback to wall-clock if `<= 0`) and pass `(msg, createTimeMs)` into `Pipeline.process(...)`; attach `KafkaClientMetrics` when `StationMetrics` is active; implement `ConsumerRebalanceListener` (`onPartitionsAssigned` re-applies `consumer.pause(partitions)` if `paused == true`; `onPartitionsRevoked` clears/reconciles state); record pause transitions, paused duration, rebalances, and DLQ `ok`/`error` outcomes in `StationMetrics`.
* **Rationale**: Keeps `ConsumerLoop` out of blocking `parquetQueue.put()` on the poll thread, preserves backpressure pause across 3-partition rebalances, and feeds sub-second `CreateTime` latency metrics.

#### 16. `./base_central_station/src/main/java/com/weather/pipeline/Pipeline.java` (Modify)
* **Type / Scope**: Ingestion routing, gap detection, and async Parquet queue
* **Proposed Changes**: Add `process(StatusMessage record, long createTimeMs)` while keeping `process(StatusMessage record)` delegating with `System.currentTimeMillis()`. Store `IngestEnvelope` inside `parquetQueue` (`ArrayBlockingQueue<>(10_000)`), bound/rate-limit synthetic `DROPPED` emission per message (incrementing `weather_pipeline_records_total` and rate-limiting gap warnings), measure `weather_ingest_e2e_latency` (`nowMs - createTimeMs`) and `weather_parquet_queue_dwell`, drain batches via `parquetQueue.drainTo(batch, batchLimit)` inside `parquet-async-writer`, and hand batches to `ParquetArchiver.addBatch(...)`.
* **Rationale**: Eliminates single-item queue lock churn, prevents unexpected `s_no` jumps from deadlocking the poll thread, and measures queue dwell separately from disk writes.

#### 17. `./base_central_station/src/main/java/com/weather/bitcask/model/DataEntry.java`, `./base_central_station/src/main/java/com/weather/bitcask/engine/SegmentFile.java`, and `./base_central_station/src/main/java/com/weather/bitcask/engine/HintFile.java` (Modify)
* **Type / Scope**: BitCask record, segment file, and hint file I/O
* **Proposed Changes**: Add reusable `CRC32` + `ByteBuffer` computation helpers in `DataEntry` (preserving existing public constructors/methods). Refactor `SegmentFile` constructors to accept `BitCaskConfig` (preserving legacy constructors), replace unbuffered `DataOutputStream(new FileOutputStream(...))` with a buffered `ByteBuffer` + `FileChannel` writer performing a single write per `appendEntry()`, implement `FsyncMode` (`BUFFERED`, `BATCHED_FSYNC`, `PER_RECORD_FSYNC`) using `FileChannel.force(false)`, and update `closeWriter()` to flush and force before closing. In `HintFile`, accept `hintFlushThreshold`, fix the `24 bytes` -> `28 bytes` comment on line 47, and demote per-batch `Flushed HintFile` `INFO` logs to `DEBUG`.
* **Rationale**: Eliminates five syscalls per write and per-record `CRC32`/`ByteBuffer` allocations, enables Stage 0 buffered-vs-fsync JMH benchmarks, and preserves identical 24-byte `.data` and 28-byte `.hint` binary layouts.

#### 18. `./base_central_station/src/main/java/com/weather/bitcask/engine/BitCaskStore.java`, `./base_central_station/src/main/java/com/weather/bitcask/engine/Compactor.java`, and `./base_central_station/src/main/java/com/weather/bitcask/server/BitCaskServer.java` (Modify)
* **Type / Scope**: BitCask storage engine, compactor, and HTTP API server
* **Proposed Changes**:
  * In `BitCaskStore`: support `BitCaskConfig` + optional `StationMetrics`; maintain per-active-segment `List<HintEntry>` under `writeLock`; on `rotateActiveSegment()`, swap `activeSegment` in O(1) and submit the sealed segment's `HintEntry` snapshot to a single-thread `hint-writer` executor outside `writeLock` (removing the `O(N_total_keys)` `inMemoryIndex` scan during rollover, draining pending hint tasks in `close()`, and exposing a package-private synchronous helper for JMH scaling tests); in `get(long)`, add a single bounded retry if `SegmentFile.readEntry()` throws `ClosedChannelException` due to concurrent `Compactor` segment replacement; reuse `ThreadLocal` header `ByteBuffer` and `CRC32` during reads; demote per-entry `recoverFromHintFiles()` `INFO` logs and missing-key `WARN` logs to `DEBUG`.
  * In `Compactor`: record compaction duration and reclaimed segment metrics via `StationMetrics` (preserving existing segment-swap and file-close order).
  * In `BitCaskServer`: wrap `AbortPolicy` to increment `weather_bitcask_http_rejected_total` before throwing `RejectedExecutionException`, and stream `GET /view-all` chunks directly to `exchange.getResponseBody()` (`sendResponseHeaders(200, 0)`) instead of building an unbounded heap `StringBuilder`.
* **Rationale**: Removes `writeLock` rollover stalls at 10k–100k keys, eliminates compaction-overlap spurious 404s, prevents `/view-all` OOM spikes, and surfaces HTTP saturation rejections.

#### 19. `./base_central_station/src/main/java/com/weather/archive/engine/ParquetArchiver.java` and `./base_central_station/src/main/java/com/weather/Main.java` (Modify)
* **Type / Scope**: Concurrent Parquet archiver and central service bootstrap
* **Proposed Changes**:
  * In `ParquetArchiver`: accept `ParquetArchiverConfig` and optional `StationMetrics`; cache Hadoop `Configuration` once (with `hadoop.native.lib=false`); remove per-record `INFO` log in `add()` and add `addBatch(List<StatusMessage>)`; submit sealed/timed-out batches (`1,000` records or `FLUSH_INTERVAL_SECS`) to a bounded `ThreadPoolExecutor` (`flushWorkers=2`, `ArrayBlockingQueue<>(flushQueueCapacity=4)`, `CallerRunsPolicy`) configured with explicit Parquet row-group/page sizes; record `weather_parquet_flush_*` durations, record counts, file bytes, and `IOException` error counters instead of silent drops; drain the flush executor before closing in `close()`.
  * In `Main`: wire `AppConfigs` POJOs, `StationMetrics`, and conditional `MetricsServer` (`:9090`), ensuring graceful shutdown stops `MetricsServer`, `Compactor`, `BitCaskServer`, `Pipeline`, `ParquetArchiver`, and `BitCaskStore` in order.
* **Rationale**: Parallelizes same-hour Parquet compression across 2 cores with backpressure propagating to `ConsumerLoop`, eliminates per-record logging and Hadoop `Configuration` overhead, and manages admin server lifecycle.

#### 20. `./base_central_station/src/test/java/com/weather/bitcask/engine/BitCaskStoreTest.java`, `./base_central_station/src/test/java/com/weather/bitcask/server/BitCaskServerTest.java`, `./base_central_station/src/test/java/com/weather/archive/engine/ParquetArchiverTest.java`, `./base_central_station/src/test/java/com/weather/pipeline/PipelineBackpressureTest.java`, and `./base_central_station/src/test/java/com/weather/metrics/MetricsServerTest.java` (Modify / Create)
* **Type / Scope**: Unit and integration tests for `base_central_station`
* **Proposed Changes**: Extend `BitCaskStoreTest` for `BUFFERED` vs. `BATCHED_FSYNC` vs. `PER_RECORD_FSYNC` writes, async `HintFile` creation & clean shutdown drain, and `ClosedChannelException` single-retry recovery during concurrent compaction; extend `BitCaskServerTest` for chunked `/view-all` streaming and rejection counter increment; create `ParquetArchiverTest` (concurrent 2-worker batch flushes, error counter increments), `PipelineBackpressureTest` (queue saturation `>= 80%` pause, `<= 50%` resume, `ConsumerRebalanceListener` state preservation, bounded gap synthesis), and `MetricsServerTest` (isolated `/metrics` and `/health` availability under `:8080` saturation).
* **Rationale**: Verifies every storage, archival, backpressure, and observability fix deterministically before benchmarking.

#### 21. `./parquet_es_indexer/src/main/java/com/weather/indexer/ParquetRecordReader.java`, `StatusDocumentMapper.java`, `ParquetFileScanner.java`, `ElasticsearchBulkIndexer.java`, `IndexerMain.java` (Modify)
* **Type / Scope**: Stage 3 Parquet-to-Elasticsearch indexer
* **Proposed Changes**:
  * `ParquetRecordReader`: hoist Hadoop `Configuration` to a static/instance field, read `record.get("status")` explicitly (preserving `"DROPPED"` vs. `"RECEIVED"`), support streaming/chunked callback (`readChunked(Path, int chunkSize, Consumer<List<StatusMessage>>)`) to bound heap, and demote per-record `INFO` logs to `DEBUG`.
  * `StatusDocumentMapper`: demote the three per-record `INFO` logs (`docId`, `toDocument`) to `DEBUG`.
  * `ParquetFileScanner`: sort `.parquet` paths by `Files.getLastModifiedTime()` (oldest first) instead of lexicographical UUID paths, and demote per-scan noisy `INFO` logs.
  * `ElasticsearchBulkIndexer`: add `"status"` (`keyword`) to `ensureIndex()` mappings, return a `BulkResult(int indexed, int failed)` (or throw on unrecovered partial failures) from `bulkIndex()`, and add bulk batch duration logging.
  * `IndexerMain`: catch `Throwable` inside `runIndexingCycle()` without rethrowing into `ScheduledExecutorService`, call `tracker.markIndexed(file)` only when all chunks complete without bulk failures, register a `Runtime` shutdown hook closing the ES client and scheduler, and log per-cycle `docs/sec`, elapsed ms, and backlog counts.
* **Rationale**: Fixes broken `"DROPPED"` indexing, stops `5x` per-record log storms, prevents silent scheduler death or false `indexed-files.txt` completion on ES errors, and enables Stage 3 throughput/lag reporting.

#### 22. `./parquet_es_indexer/src/test/java/com/weather/indexer/IndexerPipelineTest.java` (Create)
* **Type / Scope**: Stage 3 unit tests
* **Proposed Changes**: Verify `ParquetRecordReader` preserves `"DROPPED"` status and streams in chunks, `ParquetFileScanner` orders files by `mtime`, and `IndexerMain` does not mark files indexed or kill the scheduler when bulk indexing reports errors.
* **Rationale**: Validates Stage 3 data correctness and resilience without requiring a live Elasticsearch cluster in unit tests.

#### 23. `./benchmarks/pom.xml` and `./benchmarks/src/main/java/com/weather/bench/{BitCaskStoreBenchmark.java,AvroSerializerBenchmark.java,ParquetArchiverBenchmark.java}` (Create)
* **Type / Scope**: Stage 0 JMH microbenchmark module (`jmh` profile)
* **Proposed Changes**: Add a standalone Maven module under `<profile id="jmh">` compiling `jmh-core` and `jmh-generator-annprocess` into a shaded `benchmarks.jar`, providing parameterized `@Benchmark` suites for `BitCaskStore.put()` (`BUFFERED` vs. `BATCHED_FSYNC` vs. `PER_RECORD_FSYNC`), `BitCaskStore.get()`, `BitCaskStore` segment rollover / `HintFile` creation across `@Param({"1000", "10000", "100000"})` keys, startup recovery (`.hint` vs. `.data`), `AvroSerializer`, and `ParquetArchiver` (`1` vs. `2` flush workers), outputting JSON results (`-rf json`).
* **Rationale**: Isolates pure JVM storage and serialization performance from Docker, Kafka, and ES interference.

#### 24. `./bitcask_client.sh` and `./DockerFile.bitcaskClient` (Modify)
* **Type / Scope**: HTTP `/view-key` benchmark CLI and Docker client image
* **Proposed Changes**: Update `bitcask_client.sh -bench-key` to compute `P50`/`P95`/`P99` strictly over `HTTP 2xx` responses (tracking `404`, `5xx`, and `000` connection/timeout errors separately), add `-d=<SECONDS>` duration mode and `--warmup=<N>`, add `--strict-keys` (defaulting to fail fast when `-keys` is omitted and `/view-all` fails instead of silently benchmarking `1-10`), add `--json=<PATH>` output and `--max-err-pct=<PCT>` non-zero exit threshold. Update `DockerFile.bitcaskClient` (symlink or wrapper keeping `/client/bitcask_client.sh` accessible as an entrypoint for `docker compose run --rm client ...` while preserving `API_URL` and `/client/output` behavior).
* **Rationale**: Eliminates `0 ms` error-skewed percentiles and silent `1-10` fallbacks during saturation tests.

#### 25. `./docker-compose.yml`, `./docker-compose.bench.yml`, `./monitoring/prometheus.yml`, `./monitoring/grafana/{provisioning/...}` (Modify / Create)
* **Type / Scope**: Compose orchestration, 3-partition Kafka setup, resource bounds, and Stage 2 monitoring stack
* **Proposed Changes**:
  * In `./docker-compose.yml`: preserve all default demo services without restrictive profiles so `./start-docker.sh` and `./start_search_stack.sh` work unchanged; update `kafka-setup` to create `weather-stations` (`3` partitions), `rain-alerts` (`3` partitions), `weather-dead-letter` (`1` partition), and `weather-station-ids` (`1` partition, `retention.ms=-1`, `retention.bytes=-1`) and assert exact partition counts (never global `KAFKA_NUM_PARTITIONS=3`); replace dead `PARQUET_FLUSH_INTERVAL_MINS: 60` with `PARQUET_FLUSH_INTERVAL_SECS: 30`; add consumer `healthcheck`; place `client` behind `profiles: ["tools"]`; and add `prometheus` + `grafana` behind `profiles: ["monitoring"]` mounting `./monitoring/` configs and scraping `consumer:9090`.
  * Create `./docker-compose.bench.yml`: enforce Stage 1/2/3 `-Xms/-Xmx` (`JAVA_TOOL_OPTIONS`) and `mem_limit`/`cpus` caps for the 4-core / 11 GiB host (`kafka` `1g`, `schema-registry` `512m`, `producer` `512m`, `stream` `512m`, `consumer` `1536m`, `prometheus` `384m`, `grafana` `256m`; Stage 3 `elastic-search` `1g`, `parquet-indexer` `512m`), detach `consumer` hard dependency on 1 Hz `producer` for stage control, mount `./benchmark_results/jfr:/app/jfr` for JFR startup recordings, expose `9090` / `METRICS_ENABLED`, configure `PRODUCER_MODE=burst`, and allow overriding `PRODUCER_IMAGE` when driving `84eb2ba` worktree services (`-p weather_before`).
  * Create `./monitoring/prometheus.yml` and Grafana provisioning YAML + JSON dashboard (`parquetQueue` utilization, `paused` timeline, `ingest_e2e_latency` quantiles, `bitcask_put/get`, HTTP rejections, JVM GC/heap).
* **Rationale**: Enforces 4-core / 11 GiB isolation across Stages 1–3, prevents `84eb2ba` vs. `After` cross-volume contamination, and keeps `./start-docker.sh` backward compatible.

#### 26. `./start-docker.sh`, `./start_search_stack.sh`, `./scripts/{run_benchmarks.sh,plot_results.py}` (Modify / Create)
* **Type / Scope**: Execution, JFR extraction, and chart generation scripts
* **Proposed Changes**: Standardize `./start-docker.sh` and `./start_search_stack.sh` on `docker compose` (falling back to `docker-compose`) and add a bounded Kibana startup wait timeout with log hints to `./start_search_stack.sh`. Create helper runner scripts in `./scripts/` (`run_benchmarks.sh` supporting Stage 0/1/2/3 execution, isolated `-p` project names + `down -v`, `84eb2ba` worktree run capture, `jfr` summary/flamegraph extraction, and `plot_results.py` generating clean SVG charts from JSON/CSV outputs).
* **Rationale**: Makes Before/After benchmarking, JFR profiling, and chart generation repeatable with single documented commands.

#### 27. `./benchmark_results/`, `./BENCHMARKS.md`, `./README.md`, `./DESIGN_SPEC.md`, and `./.gitignore` (Create / Modify)
* **Type / Scope**: Checked-in proof artifacts and documentation
* **Proposed Changes**:
  * Check in final Stage 0–3 JSON/CSV outputs, JFR top-hotspot/lock summaries, and generated SVG charts under `./benchmark_results/` (updating `./.gitignore` so raw ephemeral `.jfr` binaries or temporary logs are excluded if large while summary JSON/CSV/SVGs are tracked).
  * Create `./BENCHMARKS.md` containing full Stage 0–3 reproduction commands, `84eb2ba` `git worktree` workflow, container resource tables, and JFR inspection steps.
  * Update `./README.md` with a concise, top-accessible **Performance & Bottleneck Analysis** section (4-core / 11 GiB hardware & OS page-cache vs. `fsync` disclosure, SLA Targets vs. Measured Results table, Before `84eb2ba` vs. After bottleneck table, backpressure & recovery findings, and embedded SVG charts) linking to `./BENCHMARKS.md`.
  * Reconcile drifted items in `./DESIGN_SPEC.md` (`-bench-key` replacing nonexistent `-perf --clients=100`, KRaft instead of ZooKeeper, actual 24-byte `.data` / 28-byte `.hint` binary specs, and SLA vs. `5,000/s` saturation framing).
* **Rationale**: Gives recruiters a 15-second visual and quantitative overview in `README.md` while giving engineers full reproducibility and reconciled architecture docs.

*(Unchanged by design: `./shared_model/src/main/resources/avro/StatusMessage.avsc`, `./k8s/*` except noting `PARQUET_FLUSH_INTERVAL_MINS` is unused in Compose/docs.)*

### Verification Plan

* **Compilation / Build**:
  * Standard build (verifies runtime shaded JARs exclude JMH bloat): `mvn clean package -Dmaven.test.skip=true`
  * Stage 0 JMH build: `mvn -Pjmh -pl benchmarks -am package`
* **Unit & Integration Tests**:
  * Full module test run: `mvn -pl shared_model -am install && mvn test` covering `AppConfigsTest`, `ProducerLoopTest`, `StationIdAllocatorTest`, `WarningAppTest`, `BitCaskStoreTest`, `BitCaskServerTest`, `ParquetArchiverTest`, `PipelineBackpressureTest`, `MetricsServerTest`, and `IndexerPipelineTest`.
  * Shell syntax & CLI validation: `bash -n bitcask_client.sh start-docker.sh start_search_stack.sh scripts/run_benchmarks.sh` plus mock-server tests checking `-bench-key` `2xx`-only percentile math and `--strict-keys` failure exits.
* **E2E / Benchmark Stages (4-Core / 11 GiB Linux Host)**:
  * **Default Compatibility Smoke**: Run `./start-docker.sh` out of the box and verify 1 Hz ingestion, `/view-key`, and `weather-stations` (`3` partitions) + `weather-station-ids` (`1` partition) creation via `kafka-topics.sh --describe`.
  * **Stage 0 (JMH)**: Execute `benchmarks.jar` and verify non-empty JSON output across `BUFFERED` / `BATCHED_FSYNC` / `PER_RECORD_FSYNC`, `1k`/`10k`/`100k` key scaling, `AvroSerializer`, and `ParquetArchiver`.
  * **Stage 1 & Stage 2 (`84eb2ba` vs. `After`)**: Run Stage 1 (`1,000/s` SLA + `5,000/s` burst across `1,000` stations) in isolated project `-p weather_before` (`84eb2ba` worktree) and `-p weather_after` (`After`), capturing `AlertLatencyProbe`, `-bench-key` JSON, and `.jfr` outputs; then enable `--profile monitoring` in Stage 2 (`5,000/s`) and confirm `/metrics` (`:9090`) records `parquetQueue >= 80%`, `ConsumerLoop` `pause()`/`resume()`, and zero scrape drops during `:8080` `-bench-key` load.
  * **Stage 3 (Search Indexing)**: Stop ingestion containers, run `parquet-indexer` + `elastic-search` against Stage 1 Parquet output, and verify `"DROPPED"` status documents exist in Elasticsearch alongside logged `docs/sec` and batch duration metrics.

--------------------------------------------------------------------------------

*Drafted with EGM*

