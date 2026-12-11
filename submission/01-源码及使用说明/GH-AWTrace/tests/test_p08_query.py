"""Two identically named workflows belong to distinct repositories."""
import datetime as dt
import json
from contextlib import redirect_stdout
from importlib.util import find_spec
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file

if find_spec("duckdb"):
    from ghawtrace.p08.query import Explorer


def write_json(path, data):
    path.write_text(json.dumps(data), encoding="utf-8")


def write_table(path, rows):
    pq.write_table(pa.Table.from_pylist(rows), path)


def sample_batches(root):
    paths = {k: root / k for k in ("p01", "p03", "p04", "scores", "lifecycle")}
    for p in paths.values():
        p.mkdir()
    monday = dt.date(2026, 8, 10)
    ids = [{"repo_id": repo, "workflow_path": "ci.yml"} for repo in (11, 22)]
    runs = [{**w, "run_id": 100+i, "event": "push", "status": "completed", "conclusion": "skipped",
             "created_at": "2026-08-10T00:00:00Z", "updated_at": None, "run_attempts": 2-i}
            for i, w in enumerate(ids)]
    write_table(paths["p01"] / "runs_input.parquet", runs)
    attempts = [{"repo_id": 11, "run_id": 100, "attempt": n, "tar_path": "logs/11.tar",
                 "tar_member": f"100/attempt-{n}.zip", "archive_bytes": n*100} for n in (1, 2)]
    write_table(paths["p01"] / "attempt_index.parquet", attempts)
    run_file = paths["p01"] / "runs_input.parquet"
    write_json(paths["p01"] / "sample_manifest.json", {"run_ids": [100, 101]})
    sample = sha256_file(paths["p01"] / "sample_manifest.json")
    profile = paths["p03"] / "workflow_profile.parquet"
    weeks = paths["p03"] / "workflow_week.parquet"
    write_table(profile, [{**w, "run_count": 1, "active_day_count": 1, "failure_rate": 0.0} for w in ids])
    write_table(weeks, [{**w, "week_start_utc": monday, "observation_state": "partial",
                         "run_count": 1, "failure_count": 0} for w in ids])
    write_table(paths["p04"] / "workflow_clusters.parquet",
                [{**w, "run_count": 1, "cluster_status": "isolated_single_run", "cluster_id": -1,
                  "distance_to_center": None, "boundary_margin": None} for w in ids])
    write_json(paths["p04"] / "prototypes.json", {"clusters": [], "isolated_single_run_group":
               {"cluster_id": -1, "count": 2, "prototype_name_zh": "单次运行", "rationale": "仅一次"}})
    data = paths["scores"] / "run_scores"
    data.mkdir()
    write_table(data / "part.parquet",
                [{**w, "run_id": 100+i, "score": None, "score_status": "unscored", "reason": "skipped",
                  "created_at_utc": dt.datetime(2026, 8, 10), "run_attempts": 2-i, "score_at_utc": None,
                  "n_history": 0, "n_attempts": 0, "n_elapsed": 0, "history_start_utc": None,
                  "history_end_utc": None, "elapsed_score": None, "retry_score": None, "median_seconds": None,
                  "mad_seconds": None, "elapsed_seconds": None, "tail_count": None} for i, w in enumerate(ids)])
    write_table(paths["lifecycle"] / "lifecycle_intervals.parquet",
                [{**ids[1], "start_week_utc": monday, "alarm_week_utc": None, "interval_type": "dormancy",
                  "detection_status": "low_support"}])
    meta = {
        "p01": {"batch_id": "01", "parameters": {"mode": "sample"}, "outputs": {
            "runs_input.parquet": {"rows": 2}, "attempt_index.parquet": {"rows": 2}}},
        "p03": {"batch_id": "03", "parameters": {"coverage": {"sha256": sample}},
                "inputs": [{"path": run_file.name, "bytes": run_file.stat().st_size,
                            "sha256": sha256_file(run_file)}], "outputs": {
            profile.name: {"rows": 2}, weeks.name: {"rows": 2}}},
        "p04": {"engine": "scikit-learn", "mode": "sample", "p03_batch_id": "03", "batch_id": "04",
                "p03_profile_sha256": sha256_file(profile), "rows": 2},
        "scores": {"mode": "sample", "rows": 2, "application_id": "app-id", "p02_batch": "p02",
                   "scorer_sha256": "c"*64, "sample_manifest_sha256": sample},
        "lifecycle": {"batch_id": "life", "upstream": {"verified": False}, "task": "P05-T02", "rows": 1,
                      "count_column": "run_count", "inputs": [{"path": weeks.name, "bytes": weeks.stat().st_size,
                                                               "sha256": sha256_file(weeks)}]}}
    for key, fields in meta.items():
        write_json(paths[key] / "manifest.json", {"status": "success", **fields})
    config = root / "sample.json"
    write_json(config, {"mode": "sample", **{k: p.name for k, p in paths.items()}})
    return config


@unittest.skipUnless(find_spec("duckdb"), "P08 requires requirements-p08.txt")
class QueryEvidence(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = sample_batches(self.root)

    def test_workflow_and_run_follow_the_complete_key(self):
        ex = Explorer(self.config)
        self.addCleanup(ex.close)
        self.assertEqual([r["repo_id"] for r in ex.find_workflows("ci.yml")], [11, 22])
        self.assertEqual([r["repo_id"] for r in ex.find_workflows("CI.YML", limit=1, repo_id=22)], [22])
        self.assertEqual(ex.find_workflows("%"), [])
        self.assertEqual([r["run_id"] for r in ex.runs(22, "ci.yml")], [101])
        self.assertEqual(ex.workflow(22, "ci.yml")["alarms"], [])
        self.assertEqual(ex.workflow(22, "ci.yml")["interval_statuses"], {"low_support": 1})
        self.assertEqual(ex.workflow(11, "ci.yml")["weeks"][0]["observation_state"], "partial")
        self.assertEqual([a["attempt"] for a in ex.run(100)["attempts"]], [1, 2])
        self.assertEqual(ex.run(100)["evidence_status"], "awaiting_p06")
        self.assertEqual(ex.run(101)["archive_status"], "no_archive")
        self.assertIsNone(ex.run(101)["run"]["score"])
        self.assertIsNone(ex.run(999))

    def test_existing_config_is_rebased_and_failed_update_preserves_output(self):
        from ghawtrace.p08.configure import main
        target = self.root / "handoff" / "query.json"
        argv = ["configure", "--from-config", str(self.config), "--output", str(target)]
        with patch("sys.argv", argv), redirect_stdout(StringIO()):
            main()
        saved = target.read_bytes()
        self.assertEqual(json.loads(saved)["p01"], "../p01")
        explorer = Explorer(target)
        self.addCleanup(explorer.close)
        self.assertEqual(explorer.run(100)["evidence_status"], "awaiting_p06")
        bad = self.root / "p06"
        bad.mkdir()
        write_json(bad / "manifest.json", {"status": "failed"})
        with patch("sys.argv", argv + ["--p06", str(bad)]), self.assertRaises(ValueError):
            main()
        self.assertEqual(target.read_bytes(), saved)
        self.assertEqual(list(target.parent.iterdir()), [target])

    def test_mixed_batch_or_wrong_repo_is_rejected(self):
        p = self.root / "p04/manifest.json"
        original = json.loads(p.read_text())
        write_json(p, {**original, "p03_batch_id": "other"})
        with self.assertRaisesRegex(ValueError, "P04 画像来源"):
            Explorer(self.config)
        write_json(p, original)
        a = self.root / "p01/attempt_index.parquet"
        rows = pq.read_table(a).to_pylist()
        rows[0]["repo_id"] = 22
        write_table(a, rows)
        with self.assertRaisesRegex(ValueError, "归档索引"):
            Explorer(self.config)

    def test_duplicate_run_is_not_collapsed(self):
        path = self.root / "scores/run_scores/part.parquet"
        rows = pq.read_table(path).to_pylist()
        write_table(path, [rows[0], rows[0]])
        with self.assertRaisesRegex(ValueError, "scores 主键"):
            Explorer(self.config)

    def test_archive_locator_must_match_identity_and_empty_member_is_not_evidence(self):
        path = self.root / "p01/attempt_index.parquet"
        rows = pq.read_table(path).to_pylist()
        for changes in ({"tar_path": "logs/22.tar"}, {"tar_member": "101/attempt-1.zip"}):
            write_table(path, [{**rows[0], **changes}, rows[1]])
            with self.assertRaisesRegex(ValueError, "TAR、ZIP"):
                Explorer(self.config)
        write_table(path, [{**row, "archive_bytes": 0} for row in rows])
        explorer = Explorer(self.config)
        self.addCleanup(explorer.close)
        self.assertEqual(explorer.run(100)["evidence_status"], "no_archive")

    def test_same_keys_cannot_mask_a_different_input_projection(self):
        path = self.root / "p01/runs_input.parquet"
        rows = pq.read_table(path).to_pylist()
        write_table(path, [{**rows[0], "event": "schedule"}, rows[1]])
        with self.assertRaisesRegex(ValueError, "样本运行表与计算画像"):
            Explorer(self.config)

    def test_matching_ids_cannot_mask_a_score_for_a_different_time(self):
        path = self.root / "scores/run_scores/part.parquet"
        rows = pq.read_table(path).to_pylist()
        write_table(path, [{**rows[0], "created_at_utc": dt.datetime(2026, 8, 11)}, rows[1]])
        with self.assertRaisesRegex(ValueError, "运行键、时间或尝试次数"):
            Explorer(self.config)

    def test_coverage_receipt_binds_both_exported_tables(self):
        cfg = json.loads(self.config.read_text())
        write_json(self.config, {**cfg, "coverage_report": "coverage.json"})
        names = ("runs_input.parquet", "attempt_index.parquet")
        hashes = {name: sha256_file(self.root / "p01" / name) for name in names}
        receipt = {"status": "success", "mode": "sample", "p01_batch": "01", "input_sha256": hashes}
        write_json(self.root / "coverage.json", receipt)
        explorer = Explorer(self.config)
        explorer.close()
        receipt["input_sha256"]["attempt_index.parquet"] = "0" * 64
        write_json(self.root / "coverage.json", receipt)
        with self.assertRaisesRegex(ValueError, "统计覆盖率时使用的文件"):
            Explorer(self.config)

    def test_spark_prototypes_follow_the_exact_application(self):
        p04 = self.root / "p04"
        clusters = p04 / "workflow_clusters"
        clusters.mkdir()
        (p04 / "workflow_clusters.parquet").rename(clusters / "part-00000.parquet")
        manifest = json.loads((p04 / "manifest.json").read_text())
        manifest.pop("batch_id")
        write_json(p04 / "manifest.json", {**manifest, "engine": "spark2_jvm_mllib", "application_id": "app-04"})
        path = p04 / "prototypes.json"
        prototypes = json.loads(path.read_text())
        config = json.loads(self.config.read_text())
        write_json(self.config, {**config, "spark_prototypes": "p04/prototypes.json"})
        write_json(path, {**prototypes, "source_application_id": "wrong-app"})
        with self.assertRaisesRegex(ValueError, "Spark 原型"):
            Explorer(self.config)
        write_json(path, {**prototypes, "source_application_id": "app-04"})
        explorer = Explorer(self.config)
        self.addCleanup(explorer.close)
        self.assertEqual(explorer.sources["p04"], "app-04")
        self.assertEqual(explorer.workflow(22, "ci.yml")["prototype"]["workflows"], 2)

    @unittest.skipUnless(find_spec("streamlit") and find_spec("plotly"), "P08 UI dependencies not installed")
    def test_streamlit_follows_workflow_and_run_without_exposing_unparsed_evidence(self):
        from streamlit.testing.v1 import AppTest
        script = ("import sys\n"
                  f"sys.argv = ['app', '--config', {str(self.config)!r}]\n"
                  "from ghawtrace.p08.app import main\nmain()")
        app = AppTest.from_string(script, default_timeout=20).run()
        self.assertFalse(app.exception)
        self.assertEqual(len(app.get("plotly_chart")), 1)
        self.assertTrue(any("已找到日志压缩包" in text.value and "加载解析结果" in text.value
                            for text in app.info))
        app.radio[0].set_value("按运行编号").run()
        app.text_input[0].set_value("101").run()
        self.assertFalse(app.exception)
        self.assertTrue(any("没有可用的日志归档" in text.value for text in app.info))
