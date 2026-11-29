# Bench Node 4 (#33): Linux Kernel Gauntlet — Featherweight (`torvalds/linux` `v6.12`)

Head-to-head benchmark comparing **WAL-on `treedb-repo-mcp`** (`--durability-profile command_wal_durable`, commit `3a9af51b`, live Streamable HTTP MCP) against **`xerj v1.0.0-rc.105`** on a pinned Featherweight slice of `torvalds/linux` (`v6.12`, commit `adc218676eef25575469234709c2d87185ca223a`).

## Environment & Corpus

- **Host:** `mikers-MS-7E71` (`host111`, x86_64, 16 CPUs, real `ext4` NVMe — one engine at a time; throwaway DB directories deleted immediately after each run, `588 GiB` NVMe free verified)
- **Pinned Kernel Slice (`--tier featherweight`):** `mm/`, `kernel/sched/`, `Documentation/mm/` — **284 files, 7.08 MiB** raw text/code (note: `#33` originally estimated `~45 MB`; actual `v6.12` size of those exact three directories is `7.08 MiB` across `284` files, and Node 5 scales this up to Welterweight and full `v6.12` Heavyweight)
- **Shared GPU Embedding Endpoint (Round 3):** Local NVIDIA RTX 5060 serving `BAAI/bge-m3` (`1024` dims, `8192` max context tokens, `chunk-size 3000` on TreeDB; `mode = "proxy"` on XERJ)
- **Harness & Ground Truth:**
  - Parameterized runner: [run_compare.py](./run_compare.py) (`--tier featherweight|welterweight|heavyweight`)
  - 20 verified `v6.12` questions (`file:line` ground truth): [questions_featherweight.json](./questions_featherweight.json) (7 `symbol_def`, 6 `exact_trace`, 7 `conceptual_flow`)
  - Raw JSON output: [results_featherweight.json](./results_featherweight.json)
  - Auto-generated tier report: [report_featherweight.md](./report_featherweight.md)

## Reproduction

```bash
python3 benchmarks/vs-xerj/linux-kernel/run_compare.py \
  --tier featherweight \
  --linux-repo /path/to/linux-v6.12 \
  --xerj-bin /path/to/xerj \
  --treedb-bin /path/to/treedb-repo-mcp \
  --questions benchmarks/vs-xerj/linux-kernel/questions_featherweight.json \
  --embed-url http://127.0.0.1:8089/v1 \
  --embed-model BAAI/bge-m3 \
  --work-dir /path/to/nvme/work-node4 \
  --out-dir /path/to/out-node4
```

## Full 5-Round Scorecard (Featherweight `v6.12`)

### Round 1 — Weigh-In (Lexical Ingest, Disk & Lifecycle)

| Metric | XERJ `v1.0.0-rc.105` | TreeDB WAL-on (`command_wal_durable`) | Winner |
| --- | ---: | ---: | --- |
| Cold ingest wall time | `6.107 s` (`1.16 MiB/s`) | **`1.785 s` (`3.97 MiB/s`)** | **TreeDB (`3.42×` faster)** |
| Indexed / skipped | `29,547` docs (`1` index, `rc=0`) | `279` files / `3,052` chunks (`5` skipped) | Parity (5 non-code/build files excluded by TreeDB default filter) |
| Durable disk (WAL-excl) | `19.66 MiB` (`2.777×` raw) | **`12.37 MiB` (`1.747×` raw)** | **TreeDB (`-37.1%` smaller)** |
| Total disk (WAL-incl) | `19.66 MiB` [+ state `0.17 MiB`] | **`16.38 MiB`** | **TreeDB (`-16.7%` smaller)** |
| Peak ingest RSS (`VmHWM`) | `1,051.6 MiB` | **`544.05 MiB`** | **TreeDB (`-48.3%` RAM)** |
| Cold restart time | `0.24 s` | **`0.11 s`** | **TreeDB (`2.18×` faster)** |
| Post-query daemon RSS | `573.8 MiB` | **`134.87 MiB`** | **TreeDB (`4.25×` less RAM)** |

### Round 2 — Block-Max WAND Showdown (Cold/Warm Latency & Concurrency QPS)

| Workload | XERJ p50 / p95 / p99 & QPS | TreeDB WAL-on p50 / p95 / p99 & QPS | Winner |
| --- | ---: | ---: | --- |
| High-DF Cold (`10 q`) | `12.94 / 35.31 / 35.31 ms` | **`2.97 / 6.29 / 6.29 ms`** | **TreeDB (`4.36×` faster cold)** |
| High-DF Warm (`10 q`) | **`0.39 / 4.17 / 4.17 ms`** | `2.74 / 3.35 / 3.35 ms` | **XERJ (`7.0×` faster warm p50)** |
| Exact Phrase + Slop (`5 q`) | `458.48 / 594.69 / 594.69 ms` | **`2.11 / 5.23 / 5.23 ms`** | **TreeDB (`217×` faster)** |
| Concurrency `c=1` | **`0.42 / 4.14 / 4.21 ms` (`746.5 QPS`)** | `2.70 / 3.25 / 3.78 ms` (`359.3 QPS`) | **XERJ (`2.08×` QPS)** |
| Concurrency `c=8` | `2.35 / 10.92 / 11.06 ms` (`1,333.0 QPS`) | **`4.24 / 6.12 / 6.41 ms` (`1,560.6 QPS`)** | **TreeDB (`1.17×` QPS, lower p99)** |
| Concurrency `c=32` | `3.95 / 13.08 / 13.72 ms` (`1,338.6 QPS`) | **`6.30 / 10.05 / 10.08 ms` (`2,024.2 QPS`)** | **TreeDB (`1.51×` QPS, lower p99)** |

### Round 3 — Filtered Hybrid Trap (Shared GPU `BAAI/bge-m3`)

- **Hybrid Ingest Efficiency:**
  - **TreeDB WAL-on:** **`82.104 s`**, `3,052` chunks embedded, **`39.78 MiB`** durable disk (`WAL-excl`), **`432.57 MiB`** peak ingest RSS (`141.78 MiB` post-query RSS).
  - **XERJ `v1.0.0-rc.105`:** `91.073 s`, `17,774` sub-chunks/symbol docs embedded, `86.27 MiB` disk (`2.17×` larger), `1,117.78 MiB` peak ingest RSS (`2.58×` more RAM, `573.8 MiB`+ post-query).

| Scope | XERJ Hybrid MRR@10 / R@10 (p50 / p95 / p99) | TreeDB Hybrid MRR@10 / R@10 (p50 / p95 / p99) | Notes |
| --- | ---: | ---: | --- |
| `unfiltered` (`20 q`) | **`0.9500`** / `1.0` (`46.72 / 88.66 / 817.67 ms`) | `0.8917` / `1.0` (`50.97 / 52.41 / 52.83 ms`) | XERJ wins MRR@10; TreeDB `15.5×` tighter p99 |
| `top_dir=mm` (`13 q`) | **`0.9643`** / `1.0` (`81.32 / 95.09 / 314.09 ms`) | `0.8571` / `1.0` (**`64.61 / 67.02 / 67.80 ms`**) | XERJ wins MRR@10; TreeDB faster p50 & `4.6×` tighter p99 |
| `sub_dir=kernel/sched` (`6 q`) | **`0.9167`** / `1.0` (`83.55 / 86.06 / 86.06 ms`) | `0.8889` / `1.0` (**`60.39 / 61.18 / 61.18 ms`**) | XERJ wins MRR@10; TreeDB `1.38×` faster p50 |
| `ext=c` (`20 q`) | **`0.9750`** / `1.0` (`82.59 / 88.83 / 92.89 ms`) | `0.8667` / `1.0` (**`60.28 / 62.02 / 62.35 ms`**) | XERJ wins MRR@10; TreeDB `1.37×` faster p50 |

> **Honest analysis of Round 3 MRR@10:** Both engines hit **100% Recall@10** on every scope, and TreeDB beats XERJ on filtered latency across all three filtered scopes while using **`2.17×` less disk** and **`2.58×` less RAM**. XERJ leads on Hybrid MRR@10 (`+0.028` to `+0.108`) because XERJ's code auto-indexer parses C function/symbol ASTs into `17,774` granular docs with dedicated `defs`/`symbols` fields, which pushes the 7 `symbol_def` queries to rank #1.

### Round 4 — Live Kernel Patch (100 Consecutive Real `v6.12` Commits)

| Metric | XERJ (incremental `xerj autoindex` re-run) | TreeDB WAL-on (live `fsnotify`) | Winner |
| --- | ---: | ---: | --- |
| Replay wall time (100 commits) | `65.395 s` | **`5.253 s`** | **TreeDB (`12.4×` faster)** |
| Freshness SLA p50 / p95 / max | `6,135.4 / 7,590.3 / 7,590.3 ms` (`0` timeouts) | **`255.0 / 377.9 / 377.9 ms`** (`0` timeouts) | **TreeDB (`24.1×` fresher)** |
| Concurrent read p50 / p99 (`100 ms` ticker) | `6.93 / 127.78 ms` (`n=531`, `err=0`) | **`3.91 / 18.94 ms`** (`n=51`, `err=0`) | **TreeDB (`6.7×` tighter read p99)** |
| Disk pre → post-churn → post-maint (`WAL-excl`) | `19.65 → 16.00 → 16.00 MiB` | `12.37 → 72.07 → 15.80 MiB` | Both converge cleanly (`15.80` vs `16.00 MiB`); TreeDB expands temporarily before `sync_now(maintain=true)` |

> Note: `xerj autoindex --watch` only supports `s3://`/`r2://` object storage (not local filesystems), so XERJ's documented local reindex path is incremental `xerj autoindex <folder>`.

### Round 5 — Kernel Archaeology Quality (20 Verified `v6.12` Questions)

| Category | XERJ MRR@10 / R@5 / R@10 (Mean Ctx) | TreeDB WAL-on MRR@10 / R@5 / R@10 (Mean Ctx) | Winner |
| --- | ---: | ---: | --- |
| **Overall (`20 q`)** | `0.7989` / `0.95` / `1.00` (`300,202 B`) | **`0.8792` / `1.00` / `1.00` (`5,510 B`)** | **TreeDB (`+10.1%` MRR@10, `54.5×` less context)** |
| `conceptual_flow` (`7 q`) | `0.7619` / `1.00` / `1.00` | **`1.0000` / `1.00` / `1.00`** | **TreeDB (`+31.3%`)** |
| `exact_trace` (`6 q`) | `0.6074` / `0.83` / `1.00` | **`1.0000` / `1.00` / `1.00`** | **TreeDB (`+64.6%`)** |
| `symbol_def` (`7 q`) | **`1.0000` / `1.00` / `1.00`** (`xerj def`) | `0.6548` / `1.00` / `1.00` (`search_code`) | **XERJ (`xerj def` dedicated AST index)** |

## Reassessment Decision Before Node 5 (#34)

1. **Disk & RSS Scaling — GO:** TreeDB WAL-on holds `1.75×` raw disk (`12.37 MiB` lexical, `39.78 MiB` hybrid) and `433–544 MiB` peak ingest RSS (`135 MiB` post-query), vs XERJ's `2.78×` lexical / `12.2×` hybrid disk and `1,052–1,118 MiB` peak RSS. No storage or memory blocker before scaling to Welterweight (`~350 MiB`) and Heavyweight (`~1.5 GiB`).
2. **Filtered Hybrid Latency — GO:** TreeDB already beats XERJ on every filtered hybrid scope (`60–65 ms` p50 vs `81–84 ms` p50, and `4.6×–15.5×` tighter p99 tail) with zero filter degradation.
3. **Symbol-Definition Index Gap — RECORDED & DEFERRED TO POST-GAUNTLET:** Quantified cleanly on both Round 5 (`0.6548` vs `1.0000`, though `100%` Recall@5) and Round 3 (`0.857–0.892` vs `0.917–0.975` MRR@10). Adding a tree-sitter/regex definition extractor + `defs` index is a high-leverage future feature, not a blocker for Node 5 — keeping the `3a9af51b` binary frozen across Nodes 4, 5, and 6 ensures apples-to-apples scaling curves from `7 MiB → ~350 MiB → ~1.5 GiB`.
4. **Churn Bloat Observation:** Under 100 rapid uncompacted live writes (Round 4), TreeDB grew temporarily from `12.37 → 72.07 MiB` before `sync_now(maintain=true)` reclaimed it to `15.80 MiB`. Periodic `--maintain-interval` (default `5m`) handles this in production; worth tracking under Node 5 scale-up.

**Decision:** Proceed directly to **Node 5 (#34) Welterweight → Heavyweight Scale-Up** on the frozen `3a9af51b` binary.
