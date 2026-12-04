# `server-memory` Drop-In Benchmark (`memory-serve --compat=server-memory`)

A 1-command local benchmark comparing TreeDB's drop-in `memory-serve --compat=server-memory` MCP server (single `CGO_ENABLED=0` binary over stdio JSON-RPC 2.0) against the official `@modelcontextprotocol/server-memory` reference server (JSON-file backend via `npx -y @modelcontextprotocol/server-memory`).

## Quickstart

```bash
# Run the full 1k / 10k / 25k scale bake-off (builds CGO_ENABLED=0 binary automatically)
bash examples/server-memory-bench/run_server_memory_bench.sh --scales 1000,10000,25000

# Customize batch size, query/mutation count, timeout, or write raw JSON
bash examples/server-memory-bench/run_server_memory_bench.sh \
  --scales 1000,10000,25000 \
  --batch-size 250 \
  --ops 50 \
  --scale-timeout 90 \
  --json-out /tmp/server_memory_bench.json

# Run TreeDB standalone if Node.js / npx is unavailable
bash examples/server-memory-bench/run_server_memory_bench.sh --skip-official
```

If `npx` is not installed on `PATH`, the script falls back automatically to running TreeDB standalone and prints a warning.

## What It Benchmarks

For each scale `N` (`1,000`, `10,000`, `25,000` entities and `N` relations), both servers receive the **exact same deterministic synthetic dataset** over stdio JSON-RPC 2.0:

1. **Bulk Populate (`create_entities` + `create_relations`)**: Inserts `N` entities (each with 3 observations including a unique searchable token) and `N` relations in batches of `250`, measuring total wall time.
2. **Incremental `add_observations` (`p50` / `p95`)**: Executes 50 single-entity observation mutations spread evenly across the graph. The JSON-file reference server rewrites the entire file on every mutation, whereas TreeDB performs indexed updates.
3. **`search_nodes` (`p50` / `p95`)**: Executes 50 targeted token queries and verifies 100% exact entity hits.
4. **`open_nodes` (`p50` / `p95`)**: Executes 50 point lookups and verifies 100% exact entity hits including the newly added observations from step 2.
5. **Resource Footprint**: Measures live process-tree RSS (`ps -eo pid=,ppid=,rss=`) and total on-disk storage size (`--data-dir` vs `MEMORY_FILE_PATH` directory).
6. **Per-Scale Timeout**: Caps each server at `--scale-timeout` (default `90s`) per scale so runs stay bounded even when the JSON-file reference server stalls at larger graph sizes.

## Measured Results

Captured on Apple Silicon (`darwin/arm64`), Go `1.26.3` (`CGO_ENABLED=0`), Node `v25.2.1`, `@modelcontextprotocol/server-memory` `v2.2.2` with `--scales 1000,10000,25000 --batch-size 250 --ops 50 --scale-timeout 90`:

| Scale (Entities / Rels) | Server | Bulk Populate | add_observations p50 / p95 | search_nodes p50 / p95 | open_nodes p50 / p95 | RSS (MiB) | Disk (MiB) | Correctness |
|---:|---|---:|---:|---:|---:|---:|---:|---|
| 1,000 | TreeDB (`--compat=server-memory`) | 1.20 s | 36.64 / 261.26 ms | 0.36 / 1.09 ms | 0.14 / 0.17 ms | 130.9 | 12.21 | PASS (50/50, 50/50) |
| 1,000 | `@modelcontextprotocol/server-memory` | 1.89 s | 17.59 / 1479.61 ms | 2.53 / 3.79 ms | 2.38 / 3.92 ms | 142.3 | 0.30 | PASS (50/50, 50/50) |
| 10,000 | TreeDB (`--compat=server-memory`) | 20.12 s | 12.37 / 247.10 ms | 0.66 / 1.48 ms | 0.16 / 0.26 ms | 269.8 | 84.84 | PASS (50/50, 50/50) |
| 10,000 | `@modelcontextprotocol/server-memory` | 20.85 s | 108.92 / 450.23 ms | 19.25 / 23.12 ms | 17.30 / 21.86 ms | 260.2 | 3.03 | PASS (50/50, 50/50) |
| 25,000 | TreeDB (`--compat=server-memory`) | 49.78 s | 23.68 / 520.16 ms | 1.44 / 3.85 ms | 0.32 / 1.02 ms | 508.5 | 314.33 | PASS (50/50, 50/50) |
| 25,000 | `@modelcontextprotocol/server-memory` | TIMEOUT (>90s) | — | — | — | — | — | — |

### Key Takeaways

- **10,000 entities / relations**: TreeDB is **8.8x faster** on incremental `add_observations` p50 (`12.37 ms` vs `108.92 ms`), **29x faster** on `search_nodes` p50 (`0.66 ms` vs `19.25 ms`), and **108x faster** on `open_nodes` p50 (`0.16 ms` vs `17.30 ms`), with 100% result accuracy.
- **25,000 entities / relations**: TreeDB completes bulk ingest in `49.78 s` and maintains sub-2ms `search_nodes` (`1.44 ms` p50) and sub-millisecond `open_nodes` (`0.32 ms` p50), while `@modelcontextprotocol/server-memory` exceeds the 90s per-scale budget rewriting its JSON file.
- **Storage tradeoff**: TreeDB maintains persistent B-tree indexes, secondary edge indexes (`src_entity`), and an inverted lexical BM25 index on disk, trading larger initial disk allocation for indexed O(log N) lookups and searches as graph size grows.
