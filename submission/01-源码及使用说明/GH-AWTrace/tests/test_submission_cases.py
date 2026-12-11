"""The submitted app opens the four recorded cases without a cluster configuration."""
import importlib.util
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(importlib.util.find_spec("streamlit"), "Streamlit is required")
class SubmittedCasesTest(unittest.TestCase):
    def test_browse_packaged_results(self):
        from streamlit.testing.v1 import AppTest

        cases = json.loads((ROOT / "reports/p08/p08_course_demo.json").read_text())["cases"]
        app_path = ROOT / "ghawtrace/p08/app.py"
        with patch.object(sys, "argv", [str(app_path)]):
            page = AppTest.from_file(str(app_path), default_timeout=30).run()
            for case in cases:
                with self.subTest(run_id=case["run_id"]):
                    page.selectbox[0].set_value(case["run_id"]).run()
                    self.assertFalse(page.exception or page.error)
                    self.assertEqual(page.header[0].value, f"运行 {case['run_id']}")
                    self.assertTrue(any(f"{case['alarms']} 次区间告警" in c.value for c in page.caption))
                    ranking = case["model_ranking"]
                    metrics = {m.label: m.value for m in page.metric}
                    if ranking["status"] == "paired":
                        self.assertEqual(metrics["加入日志后"], str(ranking["joint_rank"]))
                        self.assertEqual(metrics["只看运行记录"], str(ranking["structured_rank"]))
                    else:
                        self.assertNotIn("加入日志后", metrics)
                    lines = case["log_evidence"]["lines"]
                    self.assertEqual([b.value for b in page.code], [line["redacted_excerpt"] for line in lines])
                    for line in lines:
                        self.assertTrue(any(f"{line['member']} 第 {line['line_no']} 行" in c.value
                                            for c in page.caption))
