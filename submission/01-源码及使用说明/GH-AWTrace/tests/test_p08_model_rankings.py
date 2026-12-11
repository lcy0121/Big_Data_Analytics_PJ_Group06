"""P08 reads P07 ranks only for the immutable course inputs and eligible cohort."""
from datetime import datetime, timezone
import hashlib
from importlib.util import find_spec
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file

if find_spec("duckdb"):
    import duckdb
    from ghawtrace.p08 import model_rankings


@unittest.skipUnless(find_spec("duckdb"), "P08 rankings use requirements-p08.txt")
class P07QueryTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.db = duckdb.connect(config={"threads": 2})
        self.addCleanup(self.db.close)
        self.db.execute("SET TimeZone='UTC'")
        self.paths = {"p03": self.root/"profile", "scores": self.root/"scores"}
        self.paths["p03"].mkdir()
        score_dir = self.paths["scores"] / "run_scores"
        score_dir.mkdir(parents=True)
        (self.paths["p03"] / "workflow_asof.parquet").write_bytes(b"upstream asof")
        scorefile = score_dir / "part-0.parquet"
        scorefile.write_bytes(b"upstream scores")
        inventory = [[scorefile.name, sha256_file(scorefile)]]
        self.projection = {"runs_input.parquet": "a"*64, "attempt_index.parquet": "b"*64}
        self.inputs = {"p01_batch": "p01", "p02_batch": "p02", "p03_batch": "p03", "p05_application": "score",
                       "asof_sha256": sha256_file(self.paths["p03"] / "workflow_asof.parquet"),
                       "run_scores_sha256": hashlib.sha256(json.dumps(inventory).encode()).hexdigest(),
                       "p01_inputs": self.projection, "p06": None}
        self.sources = {"p01": "p01", "p02": "p02", "p03": "p03", "scores": "score",
                        "p01_artifact_sha256": self.projection, "mode": "full", "rows": {"runs": 6}}
        self.candidates, self.rankings = [], []
        for i, month in enumerate([7, 7, 8, 9, 9, 9], 1):
            clock = datetime(2026, month, 5, tzinfo=timezone.utc)
            split = {7:"train", 8:"validation", 9:"evaluation"}[month]
            common = {"run_id": 10*i, "repo_id": 7, "workflow_path": "shared.yml", "score_at_utc": clock, "split": split}
            self.candidates.append({**common, "archive_count": 1, "created_at_utc": clock,
                                    "cutoff_utc":clock if i != 6 else None,
                                    "exclusion":"no_prior_asof" if i==6 else None,
                                    "structured_exclusion":"no_prior_asof" if i==6 else None})
            if i < 6:
                rank = 2 if i in (2,5) else 1
                self.rankings.append({**common, "structured_score":0.8, "structured_rank":rank,
                                      "joint_score":None, "joint_rank":None})
        self.db.from_arrow(pa.Table.from_pylist(self.candidates)).project(
            "run_id, repo_id, workflow_path, created_at_utc, score_at_utc, 'scored' AS score_status, 'ok' AS reason"
        ).create_view("scores")
        self.db.from_arrow(pa.Table.from_pylist(self.candidates)).project(
            "run_id, repo_id, 1 AS archive_bytes"
        ).create_view("attempts")
        self.record = {"status":"success", "experiment":"structured_only", "mode":"full",
                       "inputs":self.inputs, "environment":{}, "code_sha256":{},
                       "config":{"mode":"full", "sampling":"all", "clock":"score_at_utc",
                                 "validation_start_utc":"2026-08-01T00:00:00+00:00",
                                 "evaluation_start_utc":"2026-09-01T00:00:00+00:00"},
                       "universe":{"runs":6,"without_archive":0,"archived":6,"outside_sample":0},
                       "model_rows_by_split":{"train":2,"validation":1,"evaluation":2}, "outputs":{}}

    def write(self):
        for name, rows in (("candidates", self.candidates), ("rankings", self.rankings),
                           ("ablations", [])):
            path = self.root / (name + ".parquet")
            pq.write_table(pa.Table.from_pylist(rows), path)
            self.record["outputs"][path.name] = {"rows":len(rows), "bytes":path.stat().st_size,
                                                "sha256":sha256_file(path)}
        identity = [self.record[k] for k in ("inputs","config","environment","code_sha256")]
        self.record["batch_id"] = "p07-" + hashlib.sha256(
            json.dumps(identity, separators=(",",":"), sort_keys=True).encode()).hexdigest()
        (self.root / "manifest.json").write_text(json.dumps(self.record))

    def attach(self, **kwargs):
        return model_rankings.attach(self.db, self.root, self.sources, self.paths, **kwargs)

    def paired(self, kind="fixture"):
        p06 = self.root/"p06"
        p06.mkdir()
        table = p06/"run_fingerprint.parquet"
        table.write_bytes(b"fingerprints")
        manifest = p06/"manifest.json"
        manifest.write_text(json.dumps({"status":"success", "batch_id":"one", "source_kind":kind}))
        self.record["experiment"] = "paired"
        self.inputs["p06"] = {"batch_id":"one", "source_kind":kind, "manifest_sha256":sha256_file(manifest),
                              "table_sha256":sha256_file(table), "feature_groups":{"tool":["fp_tool"]}}
        self.sources["p06"] = {"batch_id":"one", "source_kind":kind, "manifest_sha256":sha256_file(manifest),
                               "run_fingerprint_sha256":sha256_file(table), "feature_groups":{"tool":["fp_tool"]}}
        for row in self.candidates:
            row.update(p06_exclusion=None, parsed_attempts=1, eligible_lines=1,
                       fingerprint_available_at_utc=row["created_at_utc"])
        for row in self.rankings:
            rank = row["structured_rank"]
            joint = 3-rank if row["split"] == "evaluation" else rank
            row.update(joint_score=1.0/joint, joint_rank=joint)
        return p06

    def test_baseline_keeps_exclusions_separate_from_outside_and_joint(self):
        self.write()
        self.assertEqual(self.attach()["source_kind"],"course")
        self.assertEqual(model_rankings.for_run(self.db,10)["status"],"structured_only")
        self.assertIsNone(model_rankings.for_run(self.db,10)["rank_change"])
        self.assertEqual(model_rankings.for_run(self.db,60)["exclusion"],"no_prior_asof")
        self.assertEqual(model_rankings.for_run(self.db,777)["status"],"outside_cohort")

    def test_paired_rank_changes_are_signed_and_fixture_is_identified(self):
        p06 = self.paired()
        self.write()
        meta = self.attach(p06=p06)
        self.assertEqual(meta["source_kind"],"fixture")
        self.assertEqual(meta["p06_batch"],"one")
        self.assertEqual(model_rankings.for_run(self.db,40)["rank_change"],-1)
        self.assertEqual(model_rankings.for_run(self.db,50)["rank_change"],1)
        self.assertEqual(model_rankings.for_run(self.db,50)["status"],"paired")

    def test_unsupported_or_mismatched_p06_is_rejected(self):
        p06 = self.paired(kind="unknown")
        self.write()
        with self.assertRaisesRegex(ValueError,"指纹来源"):
            self.attach()
        self.inputs["p06"]["source_kind"]="fixture"
        self.write()
        with self.assertRaisesRegex(ValueError,"指纹批次"):
            self.attach(p06=p06)

    def test_classroom_replay_using_new_p05_application_cannot_borrow_old_model(self):
        self.write()
        self.sources["scores"]="new"
        with self.assertRaisesRegex(ValueError,"P01/P02/P03/P05"):
            self.attach()

    def test_replaced_score_shard_is_rejected(self):
        self.write()
        (self.paths["scores"]/"run_scores/part-0.parquet").write_bytes(b"new")
        with self.assertRaisesRegex(ValueError,"评分分片"):
            self.attach()

    def test_replaced_ranking_file_is_rejected(self):
        self.write()
        (self.root/"rankings.parquet").write_bytes(b"different")
        with self.assertRaisesRegex(ValueError,"内容与模型记录不同"):
            self.attach()

    def test_external_link_is_rejected_even_with_identical_manifest_bytes(self):
        self.write()
        external = self.root / "other"
        external.mkdir()
        path = self.root / "rankings.parquet"
        path.rename(external / path.name)
        path.symlink_to(external / path.name)
        with self.assertRaisesRegex(ValueError,"不属于当前批次"):
            self.attach()

    def test_pair_binds_to_snapshot_even_after_its_p06_files_are_removed(self):
        p06 = self.paired()
        self.write()
        (p06 / "manifest.json").unlink()
        self.assertEqual(self.attach(p06=p06)["source_kind"], "fixture")
        self.sources["p06"]["manifest_sha256"] = "a"*64
        with self.assertRaisesRegex(ValueError, "指纹批次"):
            self.attach(p06=p06)

    def test_standalone_pair_identifies_its_declared_fixture_origin(self):
        self.paired()
        del self.sources["p06"]
        self.write()
        self.assertEqual(self.attach()["source_kind"], "fixture")

    def test_pair_rejects_unavailable_log_evidence_for_ranked_row(self):
        self.paired()
        self.candidates[0]["parsed_attempts"] = 0
        self.write()
        with self.assertRaisesRegex(ValueError,"指纹支持"):
            self.attach()

    def test_wrong_split_cannot_pass_with_a_new_file_checksum(self):
        self.candidates[0]["split"]="evaluation"
        self.write()
        with self.assertRaisesRegex(ValueError,"时间段"):
            self.attach()

    def test_equal_score_ranks_follow_run_id(self):
        self.rankings[0]["structured_rank"],self.rankings[1]["structured_rank"]=2,1
        self.write()
        with self.assertRaisesRegex(ValueError,"同分运行"):
            self.attach()

    def test_rank_for_different_workflow_is_rejected(self):
        self.rankings[0]["workflow_path"]="other.yml"
        self.write()
        with self.assertRaisesRegex(ValueError,"排名键"):
            self.attach()
