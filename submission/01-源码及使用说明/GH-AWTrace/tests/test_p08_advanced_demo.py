"""P08 advanced-query smoke test and repeatable checks on exported course batches.

Run with python -m tests.test_p08_advanced_demo --help from the repository root for the optional course check.
"""
import argparse
import datetime as dt
from importlib.util import find_spec
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file, write_json


def cli(module, *args):
    return subprocess.run([sys.executable, "-m", f"ghawtrace.p08.{module}", *map(str, args)],
                          capture_output=True, text=True)


def result(response):
    if response.returncode:
        raise RuntimeError(response.stderr)
    return json.loads(response.stdout)


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_page(app, rid):
    app.radio[0].set_value("按 run ID").run()
    app.text_input[0].set_value(str(rid)).run()
    if app.exception or app.error:
        raise RuntimeError(f"App could not display run {rid}: {list(app.exception)} {list(app.error)}")


def open_app(config):
    from streamlit.testing.v1 import AppTest
    source = ("import sys\n" + f"sys.argv=['app','--config',{str(config)!r}]\n"
              + "from ghawtrace.p08.app import main\nmain()")
    return AppTest.from_string(source, default_timeout=90).run()


def displayed_evidence(app):
    return [row for table in app.dataframe if "脱敏摘录" in table.value.columns
            for row in table.value.to_dict("records")]


@unittest.skipUnless(all(find_spec(name) for name in ("duckdb", "streamlit", "plotly")),
                     "P08 requires requirements-p08.txt")
class AdvancedPage(unittest.TestCase):
    def test_ui_switches_attempt_without_reading_raw_column(self):
        if __package__:
            from .test_p08_query import sample_batches
        else:
            from test_p08_query import sample_batches
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = sample_batches(root)
            config = root / "advanced.json"
            fp = root / "p06"
            fp.mkdir()
            records = {
                "run_fingerprint.parquet": [{"repo_id": 11, "run_id": 100, "archive_count": 2, "parsed_attempts": 1,
                                             "eligible_lines": 10, "available_at_utc": dt.datetime(2026, 8, 11),
                                             "fp_demo": 0.1}],
                "log_evidence.parquet": [{"run_id": 100, "attempt": 2, "member": "fixture/job.txt", "line_no": 3,
                                          "redacted_excerpt": "synthetic masked line", "raw": "fixture-raw-field"}],
            }
            outputs = {}
            for name, rows in records.items():
                path = fp / name
                pq.write_table(pa.Table.from_pylist(rows), path)
                outputs[name] = {"rows": len(rows), "bytes": path.stat().st_size, "sha256": sha256_file(path)}
            write_json(fp / "manifest.json", {"batch_id": "fixture-ui", "status": "success", "source_kind": "fixture",
                       "p01_batch": "01", "p02_batch": "p02", "feature_groups": {"demo": ["fp_demo"]},
                       "attempt_index_sha256": sha256_file(root / "p01/attempt_index.parquet"), "outputs": outputs})
            result(cli("configure", "--from-config", base, "--p06", fp, "--output", config))
            app = open_app(config)
            read_page(app, 100)
            self.assertEqual([v["脱敏摘录"] for v in displayed_evidence(app)], ["synthetic masked line"])
            self.assertTrue(all("fixture-raw-field" not in table.value.to_string() for table in app.dataframe))
            control = next(box for box in app.selectbox if box.label == "证据 attempt")
            control.set_value(1).run()
            self.assertEqual(displayed_evidence(app), [])
            self.assertFalse(app.exception)
            self.assertTrue(any("当前 attempt 没有" in x.value for x in app.info))


def course_check(paired, structured, other, output):
    """Exercise the public CLI, Streamlit controls and wrong-batch guard on saved exports."""
    paired, structured, other = (p.resolve() for p in (paired, structured, other))
    config = read(paired)
    case_ids = read(paired.parent / config["p06"] / "cases.json")
    names = ("hit", "no_match", "unparsed", "no_eligible_lines", "hit_without_evidence", "missing_fingerprint", "no_archive")
    args = [part for name in names for part in ("--run-id", case_ids[name])]
    joined = result(cli("query", "--config", paired, *args))
    statuses = ["evidence_available", "no_match", "unparsed", "no_eligible_lines", "hit_without_evidence",
                "missing_fingerprint", "no_archive"]
    rank_statuses = ["paired", "paired", "excluded", "excluded", "paired", "excluded", "outside_cohort"]
    if len(joined["cases"]) != len(names):
        raise AssertionError("The public query did not return all requested cases")
    observed = list(zip(names, joined["cases"]))
    for (name, entry), expected, rank_status in zip(observed, statuses, rank_statuses):
        if (entry["run_id"] != case_ids[name] or entry["evidence_status"] != expected
                or entry["model_ranking"]["status"] != rank_status):
            raise AssertionError((name, entry["run_id"], entry["evidence_status"]))
    hit = case_ids["hit"]
    limited = result(cli("query", "--config", paired, "--run-id", hit, "--attempt", case_ids["hit_attempt"],
                         "--evidence-offset", 1, "--evidence-limit", 1))["cases"][0]["log_evidence"]
    lines = limited["lines"]
    if len(lines) != 1 or (lines[0]["attempt"], lines[0]["line_no"], lines[0]["member"],
                           lines[0]["redacted_excerpt"]) != (case_ids["hit_attempt"], 2, "fixture/job.txt",
                                                             "[simulated] masked example line 2"):
        raise AssertionError(lines)
    base = result(cli("query", "--config", structured, "--run-id", hit, "--run-id", case_ids["no_archive"]))
    primary, outside = base["cases"]
    if (primary["evidence_status"], primary["model_ranking"]["status"],
            outside["model_ranking"]["status"]) != ("awaiting_p06", "structured_only", "outside_cohort"):
        raise AssertionError("Unexpected baseline statuses")
    for entry, file in ((primary, structured), (joined["cases"][0], paired)):
        ranking = entry["model_ranking"]
        model_dir = file.parent / read(file)["p07"]
        row, = pq.read_table(model_dir / "rankings.parquet", filters=[("run_id", "=", hit)]).to_pylist()
        for key in ("structured_rank", "joint_rank", "structured_score", "joint_score", "split"):
            if ranking[key] != row[key]:
                raise AssertionError((key, ranking[key], row[key]))
        expected = row["structured_rank"] - row["joint_rank"] if row["joint_rank"] is not None else None
        if ranking["rank_change"] != expected:
            raise AssertionError("Ranking movement differs from exported ranks")
    with TemporaryDirectory() as temp:
        target = Path(temp) / "should-remain-absent.json"
        refusal = cli("configure", "--from-config", other, "--p07",
                      structured.parent / read(structured)["p07"], "--output", target)
        if refusal.returncode == 0 or "P07" not in refusal.stderr or target.exists():
            raise AssertionError("A different P02/P03/P05 batch was accepted or partially published")

    app = open_app(paired)
    read_page(app, hit)
    metrics = {m.label: m.value for m in app.metric}
    ranked = joined["cases"][0]["model_ranking"]
    for label, key in (("结构化排名", "structured_rank"), ("联合排名", "joint_rank")):
        if str(metrics[label]) != str(ranked[key]):
            raise AssertionError((label, metrics[label], ranked[key]))
    if not any("模拟" in alert.value for alert in list(app.warning) + list(app.info) + list(app.caption)):
        raise AssertionError("Fixture badge is missing")
    attempt_box = next(box for box in app.selectbox if box.label == "证据 attempt")
    attempt_box.set_value(case_ids["hit_attempt"]).run()
    displayed = displayed_evidence(app)
    if any(row["attempt"] != case_ids["hit_attempt"] for row in displayed) or \
            [row["原始行号"] for row in displayed] != [1, 2] or app.exception:
        raise AssertionError("The selected attempt does not display the expected locators")
    other_attempt = next(a["attempt"] for a in joined["cases"][0]["attempts"] if a["attempt"] != case_ids["hit_attempt"])
    attempt_box = next(box for box in app.selectbox if box.label == "证据 attempt")
    attempt_box.set_value(other_attempt).run()
    if displayed_evidence(app) or not any("当前 attempt 没有" in x.value for x in app.info):
        raise AssertionError("Evidence appeared for an attempt without fixture rows")
    manifest = read(paired.parent / config["p06"] / "manifest.json")
    if manifest["source_kind"] != "fixture" or joined["sources"]["p07"]["source_kind"] != "fixture":
        raise AssertionError("The artificial signals or model were not marked as fixtures")
    write_json(output, {
        "task": "P08-T02", "status": "success", "formal_p06_p07_acceptance": False, "independent_human_review": False,
        "scope": "Course structured baseline; synthetic P06 signals, redacted lines and paired development model.",
        "base": {k: joined["sources"][k] for k in ("p01", "p02", "p03", "scores", "cluster_engine", "rows")},
        "structured": {"source": base["sources"]["p07"], "run_id": hit, "ranking": primary["model_ranking"]},
        "fixture": {"source": joined["sources"]["p06"], "outputs": manifest["outputs"], "model": joined["sources"]["p07"],
                    "example_rank": ranked},
        "cases": {n: {"run_id": c["run_id"], "evidence_status": c["evidence_status"],
                      "ranking_status": c["model_ranking"]["status"]} for n, c in observed},
        "public_cli_filtered_line": lines[0], "ui_selected_attempt": case_ids["hit_attempt"],
        "ui_no_evidence_attempt": other_attempt, "ui_checked_rank_values": True,
        "wrong_base_rejected_before_publish": True,
    })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=course_check.__doc__)
    for name in ("paired", "structured", "other", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    opts = parser.parse_args()
    course_check(opts.paired, opts.structured, opts.other, opts.output)
