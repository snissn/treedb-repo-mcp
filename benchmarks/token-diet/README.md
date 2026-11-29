# Agent Token-Diet A/B Benchmark (`git grep` + `read_file` vs. `treedb-repo-mcp`)

Controlled, deterministic retrieval benchmark measuring the **exact context-window payload** (UTF-8 bytes and estimated tokens at `ceil(bytes / 4)`), query latency, target localization (`hit@1` / `hit@5`), and commit-pinning verification (`drift == false`) across **15 real code-navigation, symbol-definition, exact-phrase, and historical commit-overlay tasks** on `snissn/treedb-repo-mcp` (`3b2a3791b17f`).

## Headline Scorecard

| Metric | Baseline A: `git grep` + Top-3 `read_file` | Baseline B (Conservative): `git grep` + Top-1 `read_file` | Treatment: `treedb-repo-mcp` (Commit-Pinned) |
| --- | ---: | ---: | ---: |
| **Total context payload (bytes)** | `1116300` | `518495` | **`48745`** |
| **Total estimated tokens (`ceil(bytes/4)`)** | `279081` | `129630` | **`12193`** |
| **Token reduction (TreeDB vs. arm)** | **`22.89×` (`-95.6%`)** | **`10.63×` (`-90.6%`)** | `1.00×` |
| **Target localization (`hit@1` / `hit@5`)** | `8/15` / `14/15` | `8/15` / `14/15` | **`14/15` / `15/15`** |
| **Query latency (p50 / p95)** | `46.94 ms` / `74.19 ms` | `28.18 ms` / `44.17 ms` | **`18.41 ms` / `87.61 ms`** |
| **Commit-pinned `drift == false`** | `15/15` | `15/15` | **`15/15`** |

*One-time index build cost:* `465.1 ms` (`88` files, `811` chunks, `1049` AST symbols, pure lexical + AST, zero embeddings).

## Per-Task Breakdown

| Task | Category | Baseline Top-3 Tokens | Baseline Top-1 Tokens | TreeDB Tokens | Reduction (vs Top-3 / Top-1) | Baseline `hit@1` | TreeDB `hit@1` | TreeDB ms | Overlay Files |
| --- | --- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: |
| `sym-search-unified` | `symbol` | `22584` | `8130` | **`280`** | `80.7×` / `29.0×` | no | yes | `36.65` | `0` |
| `sym-get-file-context-ref` | `symbol` | `28721` | `12011` | **`298`** | `96.4×` / `40.3×` | no | yes | `27.79` | `0` |
| `sym-resolve-repo-configs` | `symbol` | `17908` | `6776` | **`287`** | `62.4×` / `23.6×` | no | yes | `24.68` | `0` |
| `sym-scan-secrets` | `symbol` | `10724` | `7368` | **`1095`** | `9.8×` / `6.7×` | no | yes | `21.13` | `0` |
| `code-sync-durable` | `code` | `22303` | `3780` | **`1352`** | `16.5×` / `2.8×` | no | yes | `19.57` | `0` |
| `code-invalidate-clean-base` | `code` | `34040` | `12022` | **`1185`** | `28.7×` / `10.2×` | yes | no | `15.98` | `0` |
| `code-scalar-prefilter-memories` | `code` | `38077` | `7340` | **`1288`** | `29.6×` / `5.7×` | yes | yes | `18.41` | `0` |
| `code-interspersed-flags` | `code` | `3189` | `3189` | **`1164`** | `2.7×` / `2.7×` | yes | yes | `13.46` | `0` |
| `code-commit-drift-diff` | `code` | `7268` | `7268` | **`1110`** | `6.5×` / `6.5×` | yes | yes | `13.31` | `0` |
| `phrase-ref-repo-source` | `phrase` | `30781` | `30781` | **`503`** | `61.2×` / `61.2×` | yes | yes | `11.76` | `0` |
| `phrase-40-64-hex` | `phrase` | `7228` | `7228` | **`488`** | `14.8×` / `14.8×` | yes | yes | `11.41` | `0` |
| `phrase-uncommitted-changes` | `phrase` | `4056` | `4056` | **`688`** | `5.9×` / `5.9×` | yes | yes | `11.08` | `0` |
| `phrase-exceeds-max-file-bytes` | `phrase` | `14996` | `11912` | **`886`** | `16.9×` / `13.4×` | yes | yes | `12.82` | `0` |
| `overlay-v020-server-version` | `overlay` | `18850` | `1394` | **`1024`** | `18.4×` / `1.4×` | no | yes | `87.61` | `12` |
| `overlay-v020-build-status` | `overlay` | `18356` | `6375` | **`545`** | `33.7×` / `11.7×` | no | yes | `46.53` | `12` |

## Methodology & Transparency Notes

- **Deterministic tool-output measurement (not noisy LLM-loop guessing):** This benchmark measures the exact bytes returned by retrieval tools into an agent's context window for identical ground-truth tasks at the exact same pinned git commit. End-to-end LLM session token savings also depend on model planning behavior and follow-up turns.
- **Apples-to-apples context delivery:** For symbol and historical overlay tasks (`fetch_context: true`), the TreeDB arm counts **both** the `find_symbol` JSON response **and** a targeted commit-pinned `get_file_context` (`31`-line window) call so both arms deliver inspectable source code.
- **Conservative baseline included:** Because some agents read only the first grep-matched file while others read 2–4 candidates, we report both Top-3 file reads and Top-1-only file reads.
- **Token estimator:** `ceil(utf8_bytes / 4)` is used as a deterministic cross-model token estimator alongside exact raw UTF-8 byte counts in [`results.json`](results.json).

## Reproduce

```bash
go run ./cmd/token-diet-bench \
  --repo . \
  --tasks benchmarks/token-diet/tasks.json \
  --out-json benchmarks/token-diet/results.json \
  --out-md benchmarks/token-diet/README.md
```
