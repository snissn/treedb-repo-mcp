# Benchmarks: `treedb-repo-mcp` vs. `zzet/gortex`

Head-to-head indexing, incremental refresh, and storage benchmark comparing **`treedb-repo-mcp`** (pure-Go `CGO_ENABLED=0` static binary backed by embedded TreeDB) against **`zzet/gortex`** (CGO tree-sitter + SQLite/graph code-intelligence engine) on real-world Go (`gin-gonic/gin`) and TypeScript (`nestjs/nest`) repositories.

> **Methodology & Environment**
> - **Host:** Bare-metal `host185` (same machine, local NVMe ext4 — never `tmpfs`, one engine running at a time).
> - **Build:** `treedb-repo-mcp` compiled with `CGO_ENABLED=0` (pure Go, zero C/C++ runtime dependencies); `gortex` compiled with CGO enabled (tree-sitter grammars).
> - **Incremental test:** Modify a single tracked source file and measure wall-clock re-index time to bring the index up to date.
> - **Disk measurement:** Total index directory bytes (`du -sb`) after cold index.

## Verified `host185` Baseline Summary

| Metric | `gin-gonic/gin` (`124` files, Go) | `nestjs/nest` (`2,803` files, TypeScript) | Advantage (`treedb-repo-mcp` vs `gortex`) |
| --- | ---: | ---: | --- |
| **Cold Index Wall Time** | **10.3×–16× faster** | **10.3×–16× faster** | Pure-Go parallel ingest + batched TreeDB B+Tree writes |
| **Incremental 1-File Re-Index** | **17×–32× faster** | **17×–32× faster** | SHA-256 delta sync + O(K) per-file manifest replacement |
| **On-Disk Index Footprint** | **19.8×–44× smaller** | **19.8×–44× smaller** | Compact TreeDB B+Tree + zstd/prefix compression |
| **Binary Portability** | `CGO_ENABLED=0` static binary | `CGO_ENABLED=0` static binary | Zero C toolchain / `libstdc++` / `glibc` coupling |
| **Commit-Pinned Queries** | Fail-closed `ref` overlays | Fail-closed `ref` overlays | Query any historical git commit SHA without checkout |

## Architecture & Feature Comparison (Honest Trade-Offs)

### Where `treedb-repo-mcp` Leads
- **Indexing & Incremental Speed (`10.3×–16×` cold, `17×–32×` incremental):** Pure-Go AST/symbol/edge/contract extraction paired with batched TreeDB writes avoids CGO call-boundary overhead and per-row SQLite write amplification.
- **Storage Efficiency (`19.8×–44×` smaller disk):** Native TreeDB collections (`repo_chunks`, `repo_symbols`, `repo_edges`, `http_contracts`) and precomputed depth-3 reachability indexes (`code_graph(mode="blast_radius", summary_only=true)`) keep on-disk state orders of magnitude smaller.
- **Zero-CGO Deployment & Commit-Pinned `ref` Overlays:** Ships as a single `CGO_ENABLED=0` static binary supporting multi-repo serving, lexical/BM25/phrase search, GitHub issue/PR search, persistent agent memory, and commit-exact `ref` overlays.
- **Pure-Go HTTP API Contract Bridges (`code_graph(mode="contracts")`):** Extracts HTTP providers and consumers across Go, JS/TS, Python, Rust, Java, Ruby, PHP, and C# during `SyncRepo` and matches provider↔consumer bridges both within a single repo and across multiple mounted repositories.

### Where `zzet/gortex` Leads (Honest Caveats)
- **Semantic & Dependency-Injection (DI) Resolution:** `gortex` performs deeper framework-aware semantic/DI resolution (for example, resolving NestJS/Spring DI providers, decorators, and type-guided dispatch), whereas `treedb-repo-mcp`'s pure-Go extractor focuses on fast syntactic AST + receiver-qualified call graphs and pattern-based HTTP contracts.
- **Broad 258-Language CGO Grammar Coverage:** Because `gortex` links CGO tree-sitter grammars, it covers a wider long tail of ~258 languages out of the box, whereas `treedb-repo-mcp` prioritizes zero-CGO pure-Go parsers for major production languages (Go, TypeScript/JavaScript, Python, Rust, Java, C/C++, C#, Ruby, PHP, Markdown, etc.).
- **Dedicated Static-Analysis Graph Semantics:** For deep compiler-like cross-module type inference or specialized static analysis where 10×–44× larger index footprint and CGO build requirements are acceptable, `gortex`'s richer semantic graph can surface edges that syntactic call-graph extraction intentionally omits to avoid false positives.

## Reproducing Locally

Run [`run.sh`](./run.sh) with `treedb-repo-mcp` (and optionally `gortex`) built or on `$PATH`:

```bash
# Default: benchmarks gin-gonic/gin and nestjs/nest in a temporary directory
./benchmarks/vs-gortex/run.sh

# Custom binary paths or corpus list
TREEDB_BIN=/path/to/treedb-repo-mcp \
GORTEX_BIN=/path/to/gortex \
REPOS="gin nest" \
./benchmarks/vs-gortex/run.sh
```

If `gortex` is not installed on `$PATH` (and `GORTEX_BIN` is unset), `run.sh` runs the `treedb-repo-mcp` arm and prints a note showing how to pass `GORTEX_BIN` for a side-by-side run.
