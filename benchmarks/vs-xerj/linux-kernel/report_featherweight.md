# Kernel Gauntlet (Featherweight): `torvalds/linux` `adc218676eef` (`v6.12`)

- **Host:** `mikers-MS-7E71` (x86_64, 16 CPUs, `ext4`)
- **Corpus:** `featherweight` (284 files, 7.08 MiB, subdirs: `mm, kernel/sched, Documentation/mm`)
- **TreeDB:** WAL-on (`--durability-profile command_wal_durable`), live HTTP MCP
- **XERJ:** `v1.0.0-rc.105`, default lexical + shared GPU `BAAI/bge-m3` proxy

## Round 1 — Weigh-In (Lexical Ingest, Disk & Lifecycle)

| Metric | XERJ `v1.0.0-rc.105` | TreeDB WAL-on (`command_wal_durable`) |
| --- | ---: | ---: |
| Cold ingest wall time | 6.107 s (1.16 MiB/s) | 1.785 s (3.97 MiB/s) |
| Indexed / skipped | 29,547 docs (1 indices, rc=0) | 279 files / 3,052 chunks (5 skipped) |
| Durable disk (WAL-excl) | 19.66 MiB (2.777×) | 12.37 MiB (1.747×) |
| Total disk (WAL-incl) | 19.66 MiB [+ state 0.17 MiB] | 16.38 MiB |
| Peak ingest RSS (VmHWM) | 1051.6 MiB | 544.05 MiB |
| Cold restart time | 0.24 s | 0.11 s |
| Post-query daemon RSS | 573.8 MiB | 134.87 MiB |

## Round 2 — Block-Max WAND Showdown (Cold/Warm Latency & Concurrency QPS)

| Workload | XERJ p50 / p95 / p99 (ms) & QPS | TreeDB WAL-on p50 / p95 / p99 (ms) & QPS |
| --- | ---: | ---: |
| High-DF Cold (10 q) | 12.938 / 35.309 / 35.309 ms | 2.965 / 6.286 / 6.286 ms |
| High-DF Warm (10 q) | 0.391 / 4.168 / 4.168 ms | 2.742 / 3.345 / 3.345 ms |
| Exact Phrase + Slop (5 q) | 458.475 / 594.693 / 594.693 ms | 2.114 / 5.232 / 5.232 ms |
| Concurrency `c1` | 0.419 / 4.14 / 4.205 ms (**746.54 QPS**) | 2.702 / 3.25 / 3.781 ms (**359.31 QPS**) |
| Concurrency `c8` | 2.352 / 10.922 / 11.06 ms (**1332.98 QPS**) | 4.241 / 6.122 / 6.413 ms (**1560.59 QPS**) |
| Concurrency `c32` | 3.947 / 13.081 / 13.717 ms (**1338.59 QPS**) | 6.301 / 10.045 / 10.08 ms (**2024.2 QPS**) |

## Round 3 — Filtered Hybrid Trap (Shared `BAAI/bge-m3`)

- **Hybrid Ingest:** XERJ `91.073 s` (17,774 embeds, 86.27 MiB disk, 1117.78 MiB peak RSS) vs TreeDB `82.104 s` (3,052 embeds, 39.78 MiB disk, 432.57 MiB peak RSS).

| Scope | XERJ Hybrid MRR@10 / R@10 & p50/p95/p99 | TreeDB Hybrid MRR@10 / R@10 & p50/p95/p99 |
| --- | ---: | ---: |
| `unfiltered` | 0.95 / 1.0 (46.722 / 88.66 / 817.666 ms) | 0.8917 / 1.0 (50.974 / 52.406 / 52.833 ms) |
| `top_dir=mm` | 0.9643 / 1.0 (81.315 / 95.087 / 314.088 ms) | 0.8571 / 1.0 (64.606 / 67.019 / 67.804 ms) |
| `sub_dir=kernel/sched` | 0.9167 / 1.0 (83.554 / 86.06 / 86.06 ms) | 0.8889 / 1.0 (60.385 / 61.175 / 61.175 ms) |
| `ext=c` | 0.975 / 1.0 (82.588 / 88.834 / 92.894 ms) | 0.8667 / 1.0 (60.283 / 62.017 / 62.347 ms) |

## Round 4 — Live Kernel Patch (100 Consecutive Commits)

| Metric | XERJ (`xerj autoindex` re-run) | TreeDB WAL-on (live `fsnotify`) |
| --- | ---: | ---: |
| Commits replayed / wall time | 100 (65.395 s) | 100 (5.253 s) |
| Freshness SLA p50 / p95 / max | 6135.359 / 7590.256 / 7590.256 ms (timeouts=0) | 254.967 / 377.918 / 377.918 ms (timeouts=0) |
| Concurrent read p50 / p99 (100ms ticker) | 6.932 / 127.783 ms (n=531, err=0) | 3.91 / 18.94 ms (n=51, err=0) |
| Disk pre -> post-churn -> post-maint (WAL-excl) | 19.65 -> 16.0 -> 16.0 MiB | 12.37 -> 72.07 -> 15.8 MiB |

## Round 5 — Kernel Archaeology Quality

| Question Set / Category | XERJ MRR@10 / R@5 / R@10 (Ctx B) | TreeDB WAL-on MRR@10 / R@5 / R@10 (Ctx B) |
| --- | ---: | ---: |
| **featherweight_20 (overall)** | **0.7989** / 0.95 / 1.0 (300202 B) | **0.8792** / 1.0 / 1.0 (5510 B) |
| `featherweight_20:conceptual_flow` | 0.7619 / 1.0 / 1.0 | 1.0 / 1.0 / 1.0 |
| `featherweight_20:exact_trace` | 0.6074 / 0.8333 / 1.0 | 1.0 / 1.0 / 1.0 |
| `featherweight_20:symbol_def` | 1.0 / 1.0 / 1.0 | 0.6548 / 1.0 / 1.0 |

