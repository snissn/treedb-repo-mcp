# Head-to-Head Benchmark: `treedb-repo-mcp` vs. CodeGraph (`v1.6.7`) vs. CodeDB (`v0.2.5864`)

Reproducible bare-metal Linux NVMe comparison on `mikers-B560-DS3H-AC-Y1` (Intel Core i5-11400F, 12 threads, Linux 6.8 `x86_64`, `15` measured iterations per query after warmup) comparing:

- **`treedb-repo-mcp`** (`0.9.0` at `ad3516b`, pure Go `CGO_ENABLED=0`, persistent TreeDB COW B+Tree + packed v2 call graph + lazy CSR daemon cache)
  - Measured across **all three operating modes** transparently:
    1. **Warm RPC** (`/cli/query`, `/cli/graph` over persistent Unix socket — directly comparable to persistent MCP server / CodeDB's daemon-backed CLI)
    2. **Warm CLI** (`treedb-repo-mcp query`/`graph` auto-proxying over the daemon Unix socket)
    3. **Cold Direct** (`treedb-repo-mcp query`/`graph --direct`, opening TreeDB fresh per invocation)
- **CodeGraph** (`colbymchenry/codegraph` `v1.6.7`, Rust kernel + SQLite, bundled Node.js runtime)
- **CodeDB** (`justrach/codedb` `v0.2.5864`, pure Zig, startup in-memory index + background daemon)

Raw machine-readable output: [`results.json`](results.json) · Harness: [`run_compare.py`](run_compare.py).

---

## 1. Corpus 1 — Medium Go Repo (`snissn/treedb-repo-mcp`, `180` tracked files, `ad3516b`)

| Metric | TreeDB Warm RPC | TreeDB Warm CLI | TreeDB Cold `--direct` | CodeGraph `v1.6.7` | CodeDB `v0.2.5864` | Takeaway |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| **Cold Index Time** | **0.79 s** | **0.79 s** | **0.79 s** | 2.78 s | **0.14 s** | TreeDB **`3.53×` faster** than CodeGraph; CodeDB Zig fastest |
| **Index Disk (`du`)** | **9.37 MiB** | **9.37 MiB** | **9.37 MiB** | 17.06 MiB | 11.28 MiB | **TreeDB #1 smallest** (`1.82×` < CodeGraph, `1.20×` < CodeDB) |
| **Index Peak RSS** | 273.0 MiB | 273.0 MiB | 273.0 MiB | 420.0 MiB | **80.0 MiB** | TreeDB `1.54×` lower than CodeGraph; daemon steady RSS `88.2 MiB` |
| **Symbol Lookup (`p50`)** | **0.13 ms** | 5.95 ms (`21.0 MiB`) | 13.69 ms (`41.8 MiB`) | 103.55 ms (`80.0 MiB`) | 0.91 ms\* | **TreeDB Warm RPC #1** (`7.0×` < CodeDB, `797×` < CodeGraph) |
| **Callers (`p50`)** | **0.12 ms** | 6.03 ms (`21.3 MiB`) | 19.06 ms (`45.9 MiB`) | 88.99 ms (`74.9 MiB`) | 0.95 ms\* | **TreeDB Warm RPC #1** (`7.9×` < CodeDB, `742×` < CodeGraph) |
| **Blast Radius / Impact / Explain (`p50`)** | **0.19 ms** | 6.16 ms (`21.1 MiB`) | 20.96 ms (`47.4 MiB`) | 87.33 ms (`75.7 MiB`) | 0.96 ms\* | **TreeDB Warm RPC #1** (`5.1×` < CodeDB, `460×` < CodeGraph) |
| **Call Path `A -> B` (`p50`)** | **0.44 ms** | 6.36 ms (`21.0 MiB`) | 32.11 ms (`54.8 MiB`) | 215.72 ms (`187.8 MiB`) | 0.93 ms\* | **TreeDB Warm RPC #1** (`2.1×` < CodeDB, `490×` < CodeGraph) |
| **Exact Phrase / Search (`p50`)** | 2.25 ms | 8.55 ms (`21.1 MiB`) | 21.29 ms (`50.3 MiB`) | 83.08 ms (`72.7 MiB`) | **0.92 ms\*** | TreeDB Warm RPC `36.9×` faster than CodeGraph; CodeDB fastest |
| **Unindexed Feature-Branch Freshness** | **PASS (`2.62 ms`, `drift: false`)** | **PASS (`14.31 ms`, `drift: false`)** | **PASS (`28.18 ms`, `drift: false`)** | FAIL (stale) | FAIL (stale) | **Only TreeDB finds new branch caller without re-indexing** |

---

## 2. Corpus 2 — Large Systems Repo (`snissn/gomap`, `13,320` tracked files, `8215e1cf`)

| Metric | TreeDB Warm RPC | TreeDB Warm CLI | TreeDB Cold `--direct` | CodeGraph `v1.6.7` | CodeDB `v0.2.5864` | Takeaway |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| **Cold Index Time** | **21.92 s** | **21.92 s** | **21.92 s** | 53.82 s | **7.20 s** | TreeDB **`2.46×` faster** than CodeGraph; CodeDB Zig fastest |
| **Index Disk (`du`)** | **292.82 MiB** | **292.82 MiB** | **292.82 MiB** | 732.67 MiB | 705.46 MiB | **TreeDB #1 smallest** (`2.50×` < CodeGraph, `2.41×` < CodeDB) |
| **Index Peak RSS** | **1,244.7 MiB** | **1,244.7 MiB** | **1,244.7 MiB** | 4,365.1 MiB | 2,265.2 MiB | **TreeDB #1 lowest RSS** (`3.51×` < CodeGraph, `1.82×` < CodeDB); daemon steady RSS `557.4 MiB` |
| **Symbol Lookup (`p50`)** | **0.19 ms** | 6.12 ms (`21.1 MiB`) | 15.60 ms (`43.3 MiB`) | 126.00 ms (`129.0 MiB`) | 0.92 ms\* | **TreeDB Warm RPC #1** (`4.8×` < CodeDB, `663×` < CodeGraph) |
| **Callers (`p50`)** | **0.12 ms** | 6.09 ms (`21.3 MiB`) | 31.37 ms (`58.0 MiB`) | 109.29 ms (`123.2 MiB`) | 1.02 ms\* | **TreeDB Warm RPC #1** (`8.5×` < CodeDB, `911×` < CodeGraph) |
| **Blast Radius / Impact / Explain (`p50`)** | 2.42 ms (`57.1 KB`) | 9.40 ms (`66.0 KB`) | 290.38 ms (`66.0 KB`) | 143.99 ms (**1.43 MB** dump) | **1.22 ms\*** (`8.8 KB`) | TreeDB Warm RPC `59.5×` faster & `25.0×` smaller payload than CodeGraph |
| **Call Path `Open -> Checkpoint` (`p50`)** | 2.09 ms | 8.23 ms (`21.0 MiB`) | 334.23 ms (`200.1 MiB`) | 1,285.19 ms (`544.6 MiB`) | **1.15 ms\*** | TreeDB Warm RPC `615×` faster than CodeGraph; Warm CLI `156×` faster |
| **Exact Phrase / Search (`p50`)** | 15.03 ms | 21.39 ms (`20.9 MiB`) | 64.01 ms (`110.8 MiB`) | 82.54 ms (`71.1 MiB`) | **0.90 ms\*** | TreeDB beats CodeGraph **even cold** (`1.29×`) and `5.5×` faster warm |
| **Unindexed Feature-Branch Freshness** | **PASS (`2.50 ms`, `drift: false`)** | **PASS (`16.14 ms`, `drift: false`)** | **PASS (`42.16 ms`, `drift: false`)** | FAIL (stale) | FAIL (stale) | **Only TreeDB proves `drift: false` on a `13.3k`-file repo without re-indexing** |

---

## 3. Optimization Progression on `snissn/gomap` (`13.3k` files)

Comparing the initial v0.9.0 baseline (`16ae629`) against `ad3516b` (packed v2 call-graph edges `#92`, upstream parallel `text_v2` analysis `gomap#6008`, `OpenForSync` + zero-alloc streaming cursor + bounded GC `#97`, and warm Unix-socket daemon CLI proxy + compact lazy CSR cache `#101`):

| Metric (`gomap`) | Baseline (`16ae629`) | Current Cold `--direct` (`ad3516b`) | Current Warm RPC (`ad3516b`) | Improvement |
| --- | ---: | ---: | ---: | --- |
| **Cold Index Time** | 54.33 s | **21.92 s** | — | **`2.48×` faster** (`-59.7%`) |
| **Index Peak RSS** | 3,232.3 MiB | **1,244.7 MiB** | — | **`2.60×` lower** (`-61.5%`) |
| **Symbol Lookup (`p50`)** | 15.92 ms | 15.60 ms | **0.19 ms** | **`83.8×` faster** warm |
| **Callers (`p50`)** | 75.24 ms | **31.37 ms** | **0.12 ms** | **`2.40×` faster** cold / **`627×` faster** warm |
| **Blast Radius / Impact (`p50`)** | 160.88 ms | 290.38 ms | **2.42 ms** | **`66.5×` faster** warm |
| **Call Path `Open -> Checkpoint` (`p50`)** | 575.66 ms | **334.23 ms** | **2.09 ms** | **`1.72×` faster** cold / **`275×` faster** warm |
| **Exact Phrase Search (`p50`)** | 146.92 ms | **64.01 ms** | **15.03 ms** | **`2.30×` faster** cold / **`9.78×` faster** warm |
| **Unindexed Branch Freshness** | 86.35 ms | **42.16 ms** | **2.50 ms** | **`2.05×` faster** cold / **`34.5×` faster** warm |

---

## 4. Capabilities & Honest Trade-Offs

| Capability | `treedb-repo-mcp` | CodeGraph `v1.6.7` | CodeDB `v0.2.5864` |
| --- | :---: | :---: | :---: |
| AST Symbols + Callers + Callees + Blast Radius + Call Path | **Yes** (`code_graph` + `find_symbol`) | Yes | Yes (`explain`/`callers`/`callpath`) |
| **Commit-Pinned Fail-Closed `ref=<sha>` Branch Overlay** | **Yes (`drift: false`)** | No | No |
| **GitHub Issues / PRs / Reviews + Bot Filtering** | **Yes (`0%` bot leaks)** | No | No |
| **Code-Linked Agent Memory + `[STALE CODE]` Drift Warning** | **Yes (8 memory tools)** | No | No |
| **100% Local Privacy by Default** | **Yes** | Yes | Hybrid `context` defaults to hosted embeddings (`--local` required) |
| **Persistent Compressed Disk Footprint (`13.3k` files)** | **292.8 MiB** | 732.7 MiB | 705.5 MiB |
| **Indexing Peak RSS (`13.3k` files)** | **1,244.7 MiB** | 4,365.1 MiB | 2,265.2 MiB |

### Honest Caveats
- **\*Daemon-backed vs. cold CLI opens:** CodeDB's CLI communicates with a persistent in-memory background daemon (hence `~0.9–1.2 ms` CLI latency and `1.0 MiB` client RSS; the daemon itself holds the in-memory index in RAM). CodeGraph opens SQLite fresh per invocation. For `treedb-repo-mcp`, we report all three modes side-by-side: **Cold `--direct`** (no daemon), **Warm CLI** (Go CLI process spawning and proxying over the daemon Unix socket — `~6–21 ms`, `21 MiB` client RSS), and **Warm RPC** (direct persistent Unix-socket JSON-RPC, matching MCP server latency — `0.12–15.0 ms`, `88.2 MiB` / `557.4 MiB` steady daemon RSS).
- **Where CodeDB shines:** Pure Zig cold indexing (`0.14 s` / `7.20 s`) and sub-millisecond full-text/impact/callpath queries on `13.3k` files (`0.90–1.22 ms`) are genuinely fast for single-repo structural navigation.
- **Where CodeGraph shines:** Single-tool `codegraph_explore` UX and framework-aware web-route tracing.
- **Where TreeDB wins decisively:** `#1` smallest compressed disk footprint (`2.41×–2.50×` smaller at `13.3k` files), `#1` lowest indexing peak RSS at `13.3k` files (`1.82×` lower than CodeDB, `3.51×` lower than CodeGraph), `#1` fastest warm symbol (`0.13–0.19 ms`) and callers (`0.12 ms`) queries (`4.8×–8.5×` faster than CodeDB, `663×–911×` faster than CodeGraph), `2.46×–3.53×` faster cold indexing than CodeGraph, `25×` smaller bounded impact payloads than CodeGraph (no 1.43 MB token bomb), the **only** engine passing live unindexed feature-branch commit freshness (`2.50 ms` warm RPC, `drift: false`), plus native GitHub PR/issue archaeology and drift-checked agentic memory in one static binary.

---

## Reproduction

```sh
python3 benchmarks/vs-codegraph-codedb/run_compare.py \
  --treedb-bin /path/to/treedb-repo-mcp \
  --codegraph-bin /path/to/codegraph \
  --codedb-bin /path/to/codedb \
  --repo-mcp-src /path/to/treedb-repo-mcp-repo \
  --gomap-src /path/to/gomap-repo \
  --iters 15 \
  --out benchmarks/vs-codegraph-codedb/results.json
```
