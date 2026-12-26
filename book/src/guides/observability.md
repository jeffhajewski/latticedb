# Observability and Metrics

LatticeDB tracks real-time storage, buffer pool, write-ahead log (WAL), transaction, query cache, stream consumer lag, and microsecond latency telemetry natively inside every open database handle using lock-free atomic counters, 20-bucket HDR-style microsecond histograms, and a zero-heap-allocation circular slow-query flight recorder.

Telemetry can be inspected from four surfaces without adding any external runtime dependencies:

1. **CLI**: `lattice metrics <path> [--format=table|json|csv|prometheus]`
2. **Prometheus / OpenMetrics HTTP Scrape**: `GET http://127.0.0.1:7474/metrics` on any running `lattice studio` server
3. **Cypher Procedure**: `CALL db.metrics() YIELD name, category, value`
4. **Language Bindings & C API**: `db.metrics()` and `db.metrics_prometheus()` across C, Python, TypeScript, Go, Java, and Swift

## CLI Snapshot (`lattice metrics`)

Inspect structural and storage metrics on any database file from the terminal:

```bash
lattice metrics knowledge.ltdb
lattice metrics knowledge.ltdb --format=json
lattice metrics knowledge.ltdb --format=prometheus
```

## Scraping a Live Instance with Prometheus or OpenTelemetry

When `lattice studio` is running against a database (in writable or `--read-only` mode), it exposes a standard Prometheus / OpenMetrics (`version=0.0.4`) endpoint at `GET /metrics` alongside a JSON snapshot endpoint at `GET /api/metrics`:

```bash
lattice studio knowledge.ltdb --port=7474
curl -s http://127.0.0.1:7474/metrics | head -n 30
```

Add the target directly to `prometheus.yml` (or Grafana Agent / OpenTelemetry Collector's Prometheus receiver):

```yaml
scrape_configs:
  - job_name: "latticedb"
    scrape_interval: 5s
    static_configs:
      - targets: ["127.0.0.1:7474"]
```

Exported Prometheus series include:

- **Graph & Storage**: `lattice_graph_nodes`, `lattice_graph_edges`, `lattice_storage_file_size_bytes`, `lattice_storage_pages_total`, `lattice_storage_disk_reads_total`, `lattice_storage_disk_writes_total`, `lattice_storage_disk_syncs_total`
- **Buffer Pool**: `lattice_buffer_pool_capacity_frames`, `lattice_buffer_pool_resident_frames`, `lattice_buffer_pool_dirty_frames`, `lattice_buffer_pool_hits_total`, `lattice_buffer_pool_misses_total`, `lattice_buffer_pool_hit_ratio`, `lattice_buffer_pool_evictions_total`
- **WAL & Transactions**: `lattice_wal_frames`, `lattice_wal_current_lsn`, `lattice_wal_checkpoint_lsn`, `lattice_wal_bytes_written_total`, `lattice_wal_syncs_total`, `lattice_transactions_active_readers`, `lattice_transactions_active_writer`, `lattice_transactions_committed_total`
- **Queries & Indexes**: `lattice_queries_total{type="read"|"write"}`, `lattice_queries_failed_total`, `lattice_queries_slow_total`, `lattice_query_cache_hits_total`, `lattice_vector_searches_total`, `lattice_fts_searches_total`, `lattice_ppr_runs_total`, `lattice_context_retrievals_total`
- **Subsystem Duration Histograms (`_bucket`, `_sum`, `_count`)**:
  - `lattice_query_duration_seconds`
  - `lattice_commit_duration_seconds`
  - `lattice_checkpoint_duration_seconds`
  - `lattice_vector_search_duration_seconds`
  - `lattice_fts_search_duration_seconds`
  - `lattice_ppr_duration_seconds`
  - `lattice_context_retrieval_duration_seconds`
- **Stream & `AutoEmbedder` Consumer Lag**:
  - `lattice_stream_consumer_offset{stream="...",consumer="..."}`
  - `lattice_stream_consumer_lag{stream="...",consumer="..."}`

## Real-Time Observability in Lattice Studio

Press **`4`** (**Observability & Engine**) in `lattice studio` to inspect live telemetry in the browser:

- **Rolling 1.5s Canvas2D Sparklines**: Buffer Pool Hit Ratio (`%`), Query & Search Throughput (`ops/s`), Cypher Latency (`p50` vs `p95`), and WAL / VFS Disk I/O.
- **Subsystem Microsecond Latency Matrix**: Live `Calls`, `Avg`, `p50`, `p95`, `p99`, and `Max` across all seven instrumented subsystems.
- **Stream & `AutoEmbedder` Consumer Lag**: Tracks every durable stream consumer cursor against the stream head so lagging enrichment pipelines stand out immediately.
- **Slow-Query Flight Recorder**: Configurable threshold (`Capture All (0 µs)`, `> 100 µs`, `> 1 ms`, `> 10 ms`, `> 100 ms`) backed by a 32-entry ring buffer. Click **Profile in Workbench** (or **Explain in Workbench** for mutating statements) on any captured query to jump directly into the visual operator pipeline.

## Querying Telemetry via Cypher (`CALL db.metrics()`)

Agents and diagnostic queries can inspect engine metrics directly inside Cypher:

```cypher
CALL db.metrics() YIELD name, category, value
WHERE category = "buffer_pool" OR category = "latency_us"
RETURN category, name, value
ORDER BY category, name
```

## Programmatic Access in Language Bindings

### Python

```python
db.set_slow_query_threshold_us(1_000)  # capture queries > 1 ms (0 captures all)
snap = db.metrics()
print(snap["buffer_pool"]["hit_ratio"], snap["latencies"]["query"]["p95_us"])

prom_text = db.metrics_prometheus()
db.clear_slow_queries()
db.reset_metrics()
```

### TypeScript

```typescript
await db.setSlowQueryThresholdUs(1000);
const snap = await db.metrics();
console.log(snap.buffer_pool.hit_ratio, snap.latencies.query.p95_us);

const promText = await db.metricsPrometheus();
await db.clearSlowQueries();
await db.resetMetrics();
```

### Go

```go
_ = db.SetSlowQueryThresholdMicros(1000)
snap, err := db.Metrics()
promText, err := db.MetricsPrometheus()
_ = db.ClearSlowQueries()
_ = db.ResetMetrics()
```

### Java

```java
db.setSlowQueryThresholdMicros(1_000L);
String json = db.metricsJson();
String promText = db.metricsPrometheus();
db.clearSlowQueries();
db.resetMetrics();
```
