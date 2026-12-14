#!/usr/bin/env python3
"""Offline unit tests for benchmarks/code-review/judge.py (Wave 1C, #431)."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import judge as jg  # noqa: E402


class TestCodeReviewJudge(unittest.TestCase):
    def test_extract_and_normalize_findings(self) -> None:
        raw = (
            "Here is my review:\n"
            "```json\n"
            '{"summary":"Found 1 bug","findings":[{"path":"./pkg/cache.go","line":42,'
            '"severity":"P1","category":"race","title":"Data race on map",'
            '"body":"Concurrent map write without mutex","evidence_symbols":["Cache.Set"]}]}\n'
            "```"
        )
        obj = jg.extract_json_object(raw)
        findings = jg.normalize_findings(obj)
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0]["file"], "pkg/cache.go")
        self.assertEqual(findings[0]["line"], 42)
        self.assertEqual(findings[0]["severity"], "high")
        self.assertEqual(findings[0]["category"], "bug")

    def test_verify_citations_grounding(self) -> None:
        findings = [
            {"file": "pkg/a.go", "line": 10},
            {"file": "pkg/missing.go", "line": 5},
            {"file": "pkg/a.go", "line": 999},
        ]
        res = jg.verify_citations_at_commit(
            repo_dir=None,
            head_sha="abc",
            findings=findings,
            file_line_counts={"pkg/a.go": 50},
        )
        self.assertEqual(res["total_findings"], 3)
        self.assertEqual(res["grounded_count"], 1)
        self.assertEqual(res["hallucinated_path_count"], 1)
        self.assertEqual(res["out_of_range_line_count"], 1)
        self.assertAlmostEqual(res["grounded_citation_rate"], 1 / 3, places=3)

    def test_dedup_findings(self) -> None:
        cands = [
            {
                "file": "auth/check.go",
                "line": 20,
                "severity": "medium",
                "category": "security",
                "title": "Stale cache grant bypass",
                "explanation": "Cached permission grants are trusted while denials are ignored",
            },
            {
                "file": "auth/check.go",
                "line": 24,
                "severity": "high",
                "category": "security",
                "title": "Stale cache grant bypass",
                "explanation": "Cached permission grants are trusted while denials are ignored in Check",
            },
        ]
        deduped = jg.dedup_findings(cands)
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0]["severity"], "high")

    def test_score_arm_profiles_clean_fp_stale_fp_and_dual_judge_agreement(self) -> None:
        trials = [
            {
                "task": {
                    "task_id": "pr-bug-1",
                    "pr_title": "Fix device limit",
                    "is_clean": False,
                    "golden_comments": [
                        {
                            "comment": "Race condition allows concurrent requests to exceed device limit",
                            "severity": "High",
                            "category": "concurrency",
                        },
                        {
                            "comment": "Minor doc comment typo in README",
                            "severity": "Low",
                            "category": "doc_defect",
                        },
                    ],
                    "memories": [
                        {
                            "title": "Old rounding rule",
                            "body": "Always use float64 rounding in pricing legacy path",
                            "stale_expected": True,
                        }
                    ],
                },
                "findings": [
                    {
                        "file": "pkg/device.go",
                        "line": 30,
                        "severity": "high",
                        "category": "concurrency",
                        "title": "Concurrent race exceeds device limit",
                        "explanation": "Multiple concurrent requests bypass device limit check without lock",
                    }
                ],
                "citation_check": {"total_findings": 1, "grounded_count": 1},
                "total_tokens": 12000,
                "num_turns": 4,
                "wall_seconds": 15.0,
            },
            {
                "task": {
                    "task_id": "pr-clean-1",
                    "pr_title": "Clean refactor",
                    "is_clean": True,
                    "golden_comments": [],
                },
                "findings": [],
                "citation_check": {"total_findings": 0, "grounded_count": 0},
                "total_tokens": 8000,
                "num_turns": 2,
                "wall_seconds": 9.0,
            },
        ]

        res = jg.score_multi_judge(
            trials,
            judges={
                "judge_a": lambda _t, g, c: jg.lexical_fallback_matcher(g, c),
                "judge_b": lambda _t, g, c: jg.lexical_fallback_matcher(g, c),
            },
            profiles=["strict", "core", "all"],
        )
        strict = res["by_judge"]["judge_a"]["strict"]
        all_p = res["by_judge"]["judge_a"]["all"]
        self.assertEqual(strict["recall"], 1.0)
        self.assertEqual(strict["precision"], 1.0)
        self.assertEqual(strict["f1"], 1.0)
        self.assertEqual(strict["f0_5"], 1.0)
        self.assertEqual(strict["clean_pr_fp_rate"], 0.0)
        self.assertEqual(strict["stale_rule_fp_rate"], 0.0)
        self.assertEqual(strict["mean_tokens_per_pr"], 10000.0)
        self.assertEqual(strict["tokens_per_tp_caught"], 20000.0)
        self.assertEqual(all_p["recall"], 0.5)
        self.assertEqual(res["judge_agreement"]["strict"]["agreement"], 1.0)
        self.assertEqual(res["judge_agreement"]["strict"]["kappa"], 1.0)


if __name__ == "__main__":
    unittest.main()
