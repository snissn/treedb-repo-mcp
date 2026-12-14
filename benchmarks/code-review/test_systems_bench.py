#!/usr/bin/env python3
"""Unit tests for benchmarks/code-review/run_systems_bench.py (Wave 1B, #430)."""

from __future__ import annotations

import json
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import run_systems_bench as rsb  # noqa: E402


class FakeMCPServer:
    """In-process fake Streamable HTTP MCP server for offline unit testing."""

    def __init__(self, expose_review_context: bool = False, inject_drift: bool = False):
        self.expose_review_context = expose_review_context
        self.inject_drift = inject_drift
        self.seen_profiles: list[str] = []
        self.seen_tools: list[str] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                req = json.loads(raw.decode("utf-8"))
                prof = self.headers.get("X-TreeDB-Profile", "")
                outer.seen_profiles.append(prof)
                method = req.get("method")
                req_id = req.get("id", 1)
                if method == "initialize":
                    result = {"protocolVersion": "2024-11-05", "serverInfo": {"name": "fake"}}
                elif method == "tools/list":
                    tools = [
                        {"name": "find_symbol"},
                        {"name": "code_graph"},
                        {"name": "memory_pack"},
                        {"name": "get_file_context"},
                    ]
                    if outer.expose_review_context:
                        tools.append({"name": "review_context"})
                    result = {"tools": tools}
                elif method == "tools/call":
                    params = req.get("params") or {}
                    tname = str(params.get("name") or "")
                    args = params.get("arguments") or {}
                    outer.seen_tools.append(tname)
                    ref = str(args.get("ref") or "deadbeef")
                    snap = {"verified_commit": ref, "drift": outer.inject_drift}
                    if tname == "review_context":
                        payload = {
                            "snapshot": snap,
                            "changed_symbols": [{"name": "CalculatePrice"}],
                            "impact": {
                                "untouched_callers": [
                                    {"path": "invoice/invoice.go", "line": 50},
                                    {"path": "api/handler.go", "line": 50},
                                ]
                            },
                        }
                    elif tname == "find_symbol":
                        payload = {
                            "snapshot": snap,
                            "hits": [
                                {
                                    "name": "CalculatePrice",
                                    "kind": "function",
                                    "path": "pricing/pricing.go",
                                    "start_line": 4,
                                    "end_line": 10,
                                }
                            ],
                        }
                    elif tname == "code_graph":
                        payload = {
                            "snapshot": snap,
                            "blast_radius": [
                                {"path": "invoice/invoice.go", "line": 50},
                                {"path": "api/handler.go", "line": 50},
                            ],
                        }
                    elif tname == "memory_pack":
                        payload = {"snapshot": snap, "packed_markdown": "Keep rounding invariant."}
                    elif tname == "get_file_context":
                        payload = {"snapshot": snap, "files": [{"path": "invoice/invoice.go", "content": "..."}]}
                    else:
                        payload = {"snapshot": snap}
                    result = {"content": [{"type": "text", "text": json.dumps(payload)}]}
                else:
                    result = {}

                body = json.dumps({"jsonrpc": "2.0", "id": req_id, "result": result}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/mcp"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self) -> "FakeMCPServer":
        self.thread.start()
        return self

    def __exit__(self, *args: object) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


class TestSystemsBench(unittest.TestCase):
    def test_percentiles_and_tokens(self) -> None:
        self.assertEqual(rsb.percentile([10.0, 20.0, 30.0, 40.0, 50.0], 50), 30.0)
        self.assertEqual(rsb.percentile([10.0, 20.0, 30.0, 40.0, 50.0], 95), 48.0)
        self.assertEqual(rsb.est_tokens(0), 0)
        self.assertEqual(rsb.est_tokens(1), 1)
        self.assertEqual(rsb.est_tokens(8), 2)

    def test_verify_snapshot_no_drift(self) -> None:
        ok, _ = rsb.verify_snapshot_no_drift(
            {"snapshot": {"verified_commit": "abcdef1234567890", "drift": False}},
            "abcdef123456",
        )
        self.assertTrue(ok)
        ok_drift, err = rsb.verify_snapshot_no_drift(
            {"snapshot": {"verified_commit": "abcdef1234567890", "drift": True}},
            "abcdef123456",
        )
        self.assertFalse(ok_drift)
        self.assertIn("drift=false", err)
        ok_mismatch, err2 = rsb.verify_snapshot_no_drift(
            {"snapshot": {"verified_commit": "11111111", "drift": False}},
            "22222222",
        )
        self.assertFalse(ok_mismatch)
        self.assertIn("does not match", err2)

    def test_synthetic_repo_legacy_and_review_context_modes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="test_sysbench_") as td:
            info = rsb.create_synthetic_test_repo(Path(td))
            repo_dir = info["repo_dir"]
            base_sha = info["base_sha"]
            head_sha = info["head_shas"][0]

            # 1. Legacy multi-call mode
            with FakeMCPServer(expose_review_context=False) as srv:
                client = rsb.MCPClient(srv.url)
                res = rsb.run_treedb_review_query(client, repo_dir, base_sha, head_sha, False)
                self.assertEqual(res["drift_failures"], 0)
                self.assertEqual(res["mode"], "legacy_multi_call")
                self.assertIn("CalculatePrice", res["symbols_used"])
                self.assertEqual(res["untouched_callers"], ["api/handler.go", "invoice/invoice.go"])
                self.assertIn("find_symbol", srv.seen_tools)
                self.assertIn("code_graph", srv.seen_tools)
                self.assertIn("memory_pack", srv.seen_tools)

            # 2. Upgraded review_context mode with X-TreeDB-Profile: review
            with FakeMCPServer(expose_review_context=True) as srv:
                client = rsb.MCPClient(srv.url, profile="review")
                res = rsb.run_treedb_review_query(client, repo_dir, base_sha, head_sha, True)
                self.assertEqual(res["drift_failures"], 0)
                self.assertEqual(res["mode"], "review_context")
                self.assertEqual(res["untouched_callers"], ["api/handler.go", "invoice/invoice.go"])
                self.assertIn("review_context", srv.seen_tools)
                self.assertIn("review", srv.seen_profiles)

            # 3. Fail-closed on drift=True
            with FakeMCPServer(expose_review_context=True, inject_drift=True) as srv:
                client = rsb.MCPClient(srv.url)
                res = rsb.run_treedb_review_query(client, repo_dir, base_sha, head_sha, True)
                self.assertGreater(res["drift_failures"], 0)

            # 4. Naive baseline reads diff + full files (> targeted TreeDB response)
            naive = rsb.run_naive_baseline_for_pr(repo_dir, base_sha, head_sha, ["CalculatePrice"])
            self.assertGreater(naive["payload_bytes"], 1500)
            self.assertGreaterEqual(naive["files_read"], 3)

    def test_render_markdown(self) -> None:
        md = rsb.render_markdown(
            {
                "repo_dir": "/tmp/demo",
                "base_sha": "abcdef1234567890",
                "head_shas_count": 3,
                "iters": 5,
                "concurrent_prs": 10,
                "mode": "review_context",
                "server_capabilities": {
                    "has_review_context": True,
                    "review_profile_supported": True,
                    "full_tools_list_bytes": 24000,
                    "review_tools_list_bytes": 7500,
                },
                "base_cold_sync_ms": 120.5,
                "overlay_latency_ms": {
                    "p50": 8.2,
                    "p95": 15.1,
                    "naive_grep_read_p50": 22.4,
                    "naive_grep_read_p95": 31.0,
                },
                "token_diet": {
                    "treedb_bytes": 2000,
                    "treedb_est_tokens": 500,
                    "naive_bytes": 20000,
                    "naive_est_tokens": 5000,
                    "reduction_x": 10.0,
                    "reduction_pct": 90.0,
                },
                "concurrent_stress": {
                    "requests": 10,
                    "errors": 0,
                    "drift_failures": 0,
                    "p50_ms": 11.5,
                    "p95_ms": 21.3,
                    "steady_rss_mib": 48.2,
                    "peak_rss_mib": 54.0,
                },
                "total_drift_failures": 0,
                "drift_errors": [],
                "per_pr": [],
            }
        )
        self.assertIn("Deterministic PR-Review Systems Benchmark", md)
        self.assertIn("10.0x", md)
        self.assertIn("-90.0%", md)
        self.assertNotIn("--90.0%", md)
        self.assertIn("Total Drift Failures:** `0`", md)

        neg_md = rsb.render_markdown(
            {
                "repo_dir": "/tmp/tiny",
                "base_sha": "abcdef1234567890",
                "head_shas_count": 1,
                "iters": 1,
                "concurrent_prs": 1,
                "mode": "legacy_multi_call",
                "server_capabilities": {
                    "has_review_context": False,
                    "review_profile_supported": False,
                    "full_tools_list_bytes": 24000,
                    "review_tools_list_bytes": 0,
                },
                "base_cold_sync_ms": 100.0,
                "overlay_latency_ms": {"p50": 10.0, "p95": 10.0, "naive_grep_read_p50": 5.0, "naive_grep_read_p95": 5.0},
                "token_diet": {
                    "treedb_bytes": 1500,
                    "treedb_est_tokens": 375,
                    "naive_bytes": 1000,
                    "naive_est_tokens": 250,
                    "reduction_x": 0.67,
                    "reduction_pct": -50.0,
                },
                "concurrent_stress": {
                    "requests": 1, "errors": 0, "drift_failures": 0,
                    "p50_ms": 10.0, "p95_ms": 10.0, "steady_rss_mib": 40.0, "peak_rss_mib": 40.0,
                },
                "total_drift_failures": 0,
                "drift_errors": [],
                "per_pr": [],
            }
        )
        self.assertIn("+50.0%", neg_md)
        self.assertNotIn("--50.0%", neg_md)


if __name__ == "__main__":
    unittest.main()
