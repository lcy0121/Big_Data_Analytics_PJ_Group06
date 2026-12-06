import copy
import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.p07.cohort import (ASOF, archive_keys, make_candidate, matching_rows, prior_index, split_at,
                                 VALIDATION_START, EVALUATION_START)
from ghawtrace.p07.model import STRUCTURED, attach_fingerprints, fingerprint_contract, rank_candidates
from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p07.pipeline import prepare
from ghawtrace.p07.verify import verify


def stamp(month, day=1):
    return datetime(2026, month, day, tzinfo=timezone.utc)


def candidates():
    result = []
    for index in range(120):
        month = (7, 8, 9)[index // 40]
        result.append({"run_id": 100 + index, "repo_id": 5, "workflow_path": "WF", "created_at_utc": stamp(month),
                       "score_at_utc": stamp(month, 2), "split": split_at(stamp(month)), "exclusion": None,
                       "elapsed_score": (index % 7) / 7.0, "retry_score": 0.0, "n_history": 11,
                       **{k: index % 5 for k in ASOF}})
    return result


class CohortTests(unittest.TestCase):
    def test_duplicate_and_inter_repository_attempts(self):
        base = {"run_id": 1, "repo_id": 2, "attempt": 1, "archive_bytes": 10}
        self.assertEqual(archive_keys([base, dict(base, attempt=2)]), {1: (2, 2)})
        for second in (base, dict(base, repo_id=3, attempt=2), dict(base, archive_bytes=0)):
            with self.assertRaises(ValueError):
                archive_keys([base, second])

    def test_missing_or_duplicate_run_join(self):
        with TemporaryDirectory() as tmp:
            p = Path(tmp) / "scores.parquet"
            pq.write_table(pa.table({"run_id": [1, 1, 2]}), p)
            for keys in ({1}, {2, 3}):
                with self.assertRaises(ValueError):
                    matching_rows(p, keys, ["run_id"])

    def test_latest_asof_before_creation_not_after_observation(self):
        base = {"repo_id": 5, "workflow_path": "WF"}
        priors = prior_index([dict(base, cutoff_utc=stamp(8, day), window_end_utc=stamp(8, day), n_prior_runs=n)
                              for day, n in ((8, 999), (1, 8), (4, 14))])
        run = dict(base, run_id=7, created_at=stamp(8, 4), updated_at=stamp(9))
        score = dict(base, run_id=7, created_at_utc=stamp(8, 4), score_at_utc=stamp(9),
                     elapsed_score=0.7, retry_score=0.0, n_history=12, score_status="scored")
        item = make_candidate((5, 2), run, score, priors)
        self.assertEqual((item["n_prior_runs"], item["split"]), (14, "evaluation"))
        self.assertEqual(make_candidate((5, 2), run, score, {})["structured_exclusion"], "no_prior_asof")
        for bad in (dict(score, workflow_path="wf"), dict(score, score_at_utc=stamp(10))):
            with self.assertRaises(ValueError):
                make_candidate((5, 2), run, bad, priors)
        with self.assertRaises(ValueError):
            prior_index([dict(base, cutoff_utc=stamp(8), window_end_utc=stamp(9))])
        self.assertEqual([split_at(t) for t in (VALIDATION_START - timedelta(microseconds=1), VALIDATION_START,
                                                EVALUATION_START - timedelta(microseconds=1), EVALUATION_START, None)],
                         ["train", "validation", "validation", "evaluation", "unassigned"])


class ComparisonTests(unittest.TestCase):
    def test_missing_zero_visibility_and_archive_lineage(self):
        records = candidates()[:6]
        keys = {r["run_id"]: (r["repo_id"], 1) for r in records}
        groups = {"tools": ["fp_denial"]}
        def fp(i, parsed, lines, value, time):
            return {"run_id": 100 + i, "repo_id": 5, "archive_count": 1, "parsed_attempts": parsed,
                    "eligible_lines": lines, "available_at_utc": time, "fp_denial": value}
        source = [fp(0, 1, 10, 0, stamp(7, 2)), fp(1, 0, 0, None, None), fp(2, 1, 0, None, stamp(7)),
                  fp(3, 1, 4, 1, stamp(7, 3))]
        attach_fingerprints(records, source, groups, keys)
        self.assertEqual([(r["p06_exclusion"], r["fp_denial"]) for r in records[:5]],
                         [(None, 0), ("p06_unparsed", None), ("p06_no_eligible_lines", None),
                          ("p06_not_yet_visible", None), ("p06_missing_run", None)])
        for invalid in (source + [source[0]], [dict(source[0], archive_count=2)], [dict(source[0], run_id=999999)],
                        [dict(source[1], fp_denial=0)], [dict(source[0], available_at_utc=stamp(6))]):
            with self.assertRaises(ValueError):
                attach_fingerprints(records, invalid, groups, keys)
        with self.assertRaises(ValueError):
            fingerprint_contract({"g": ["run_id"]})

    def test_future_changes_do_not_fit_preprocessing_or_model(self):
        rows = candidates()
        for r in rows:
            r["prior_retry_rate"] = None if r["split"] == "train" else 0.6
        baseline, ablations, models, counts = rank_candidates(rows)
        self.assertFalse(ablations)
        self.assertEqual(counts, {"train": 40, "validation": 40, "evaluation": 40})
        self.assertTrue(all(r["joint_rank"] is None and r["joint_score"] is None for r in baseline))
        self.assertEqual(models["structured"]["dropped_all_missing"], ["prior_retry_rate"])
        future = copy.deepcopy(rows)
        for r in future:
            if r["split"] == "evaluation":
                r["elapsed_score"] = 999999
                r["prior_retry_rate"] = 999999
        second, _, new_models, _ = rank_candidates(list(reversed(future)))
        self.assertEqual(models, new_models)
        self.assertEqual(baseline[:80], second[:80])
        with self.assertRaises(ValueError):
            rank_candidates(rows[:80])

    def test_constant_and_copied_fingerprints_cannot_change_rankings(self):
        rows = candidates()
        for row in rows:
            row["fp_zero"] = 0
            row["fp_copy"] = row["elapsed_score"]
            row["fp_reversed"] = 7.0 - 2.0 * row["elapsed_score"]
        groups = {"constant": ["fp_zero"], "duplicates": ["fp_copy", "fp_reversed"]}
        rankings, ablated, models, _ = rank_candidates(rows, groups)
        self.assertEqual(models["joint"]["added_columns"], [])
        self.assertIn("fp_zero", models["joint"]["dropped_constant"])
        self.assertEqual(models["joint"]["dropped_affine_duplicate"]["fp_copy"], "elapsed_score")
        self.assertEqual(models["joint"]["dropped_affine_duplicate"]["fp_reversed"], "elapsed_score")
        self.assertTrue(all(r["joint_rank"] == r["structured_rank"] and r["joint_score"] == r["structured_score"]
                            for r in rankings))
        expected = {r["run_id"]: (r["structured_rank"], r["structured_score"]) for r in rankings}
        self.assertTrue(all((r["ablated_rank"], r["ablated_score"]) == expected[r["run_id"]] for r in ablated))

    def test_constant_or_all_missing_training_yields_neutral_ties(self):
        rows = candidates()
        for row in rows:
            for name in STRUCTURED:
                row[name] = None
            row["n_history"] = 4 if row["split"] == "train" else row["run_id"]
            row["fp_hidden"] = 0 if row["split"] == "train" else row["run_id"]
        ranks, ablated, models, _ = rank_candidates(rows, {"late": ["fp_hidden"]})
        self.assertTrue(all(r["joint_score"] == r["structured_score"] == 0.5 for r in ranks))
        self.assertTrue(all(r["ablated_score"] == 0.5 for r in ablated))
        self.assertEqual(models["joint"]["fit_status"], "no_varying_training_features")
        self.assertEqual(models["joint"]["design_columns"], [])
        self.assertEqual([r["joint_rank"] for r in ranks if r["split"] == "evaluation"], list(range(1,41)))
        for row in rows:
            row["n_history"] = None
        new, _, all_missing, _ = rank_candidates(rows)
        self.assertEqual(all_missing["structured"]["dropped_all_missing"], list(STRUCTURED))
        self.assertTrue(all(r["structured_score"] == 0.5 for r in new))

    def test_constant_observed_value_retains_informative_training_missingness(self):
        rows = candidates()
        for i, row in enumerate(rows):
            for name in STRUCTURED:
                row[name] = 0
            row["prior_skip_rate"] = None if i % 6 == 0 else 1.0
            row["fp_duplicate_indicator"] = float(row["prior_skip_rate"] is None)
        ranks, _, models, _ = rank_candidates(rows, {"duplicate": ["fp_duplicate_indicator"]})
        self.assertEqual(models["structured"]["design_columns"], ["prior_skip_rate__missing"])
        self.assertIn("prior_skip_rate", models["structured"]["dropped_constant"])
        self.assertEqual(models["joint"]["added_columns"], [])
        self.assertEqual(models["joint"]["dropped_affine_duplicate"]["fp_duplicate_indicator"], "prior_skip_rate__missing")
        self.assertEqual(len({r["structured_score"] for r in ranks}), 2)
        self.assertTrue(all(r["joint_rank"] == r["structured_rank"] for r in ranks))

    def test_paired_ranking_ties_and_leave_group_out_refits(self):
        rows = candidates()
        for i, r in enumerate(rows):
            r["fp_denial"] = 0.9 if i == 119 else (i % 10) / 20.0
        rows[-2]["exclusion"] = "p06_unparsed"
        ranks, ablated, _, _ = rank_candidates(rows, {"tool": ["fp_denial"]})
        by_id = {r["run_id"]: r for r in ranks}
        self.assertNotIn(rows[-2]["run_id"], by_id)
        self.assertTrue(any(r["joint_rank"] != r["structured_rank"] for r in ranks if r["split"] == "evaluation"))
        self.assertEqual(len(ablated), 39)
        for r in ablated:
            baseline = by_id[r["run_id"]]
            self.assertEqual((r["ablated_score"], r["ablated_rank"]),
                             (baseline["structured_score"], baseline["structured_rank"]))
        for part in ("train", "validation", "evaluation"):
            items = [r for r in ranks if r["split"] == part]
            for model in ("structured", "joint"):
                ordered = sorted(items, key=lambda r: (-r[model + "_score"], r["run_id"]))
                self.assertEqual([r[model + "_rank"] for r in ordered], list(range(1, len(items) + 1)))


class BatchTests(unittest.TestCase):
    def test_normal_batch_entrypoints_provenance_reuse_and_tamper(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            p01, p03, p05, fp, reports = [root / n for n in ("p01", "p03", "p05", "fingerprints", "reports")]
            for directory in (p01, p03, p05 / "run_scores", fp, reports/"p02", reports/"p03", reports/"p05"):
                directory.mkdir(parents=True)
            def parquet(path, rows):
                pq.write_table(pa.Table.from_pylist(rows), path)
                return {"rows": len(rows), "bytes": path.stat().st_size, "sha256": sha256_file(path)}
            def manifest(folder, **values):
                write_json(folder/"manifest.json", {"status": "success", **values})
            rows = candidates()
            times = {r["created_at_utc"] for r in rows}
            prior = parquet(p03/"workflow_asof.parquet", [
                {"repo_id": 5, "workflow_path": "WF", "cutoff_utc": t, "window_end_utc": t, **{k: 1. for k in ASOF}}
                for t in sorted(times)])
            attempts = parquet(p01/"attempt_index.parquet", [
                {"run_id": r["run_id"], "repo_id": 5, "attempt": 1, "archive_bytes": 4000} for r in rows])
            runs = parquet(p01/"runs_input.parquet", [
                {"run_id": r["run_id"], "repo_id": 5, "workflow_path": "WF",
                 "created_at": r["created_at_utc"].isoformat(), "updated_at": r["score_at_utc"].isoformat()} for r in rows])
            score_file = p05/"run_scores"/"part-00.parquet"
            table = parquet(score_file, [{**{k: r[k] for k in ("run_id","repo_id","workflow_path","created_at_utc",
                            "score_at_utc","elapsed_score","retry_score","n_history")}, "score_status": "scored",
                            "reason": "within_baseline"} for r in rows])
            score_sha = hashlib.sha256(json.dumps([[score_file.name, table["sha256"]]]).encode()).hexdigest()
            manifest(p01, batch_id="index", parameters={"mode": "full"},
                     outputs={"runs_input.parquet": runs, "attempt_index.parquet": attempts})
            manifest(p03, batch_id="features", outputs={"workflow_asof.parquet": prior})
            manifest(p05, mode="full", timezone="UTC", p02_batch="clean", clean_inventory_sha256="same",
                     rows=120, unique_runs=120, scorer_sha256="scorer", application_id="test-app")
            write_json(reports/"p02/p02_t04_coverage.json", {"status":"success", "p01_batch":"index",
                "input_sha256":{"runs_input.parquet":runs["sha256"],"attempt_index.parquet":attempts["sha256"]},
                "totals":{"total_runs":120, "covered_runs":120, "zip_members":120}})
            write_json(reports/"p03/p03_t02_acceptance.json", {"status":"success", "p02_batch":"clean",
                "p03_batch":"features","clean_inventory_sha256":"same","outputs":{"workflow_asof.parquet":prior}})
            write_json(reports/"p05/p05_t03_acceptance.json", {"status":"success","inputs":{"run_scores":{
                "expected_p02_batch":"clean","rows":120,"manifest":{"scorer_sha256":"scorer"},
                "sha256":score_sha,"parquet_files":1}}})
            fp_file = fp/"run_fingerprint.parquet"
            fp_output = parquet(fp_file, [{"run_id":r["run_id"],"repo_id":5,"archive_count":1,"parsed_attempts":1,
                "eligible_lines":10,"available_at_utc":r["score_at_utc"],"fp_signal":r["run_id"]%5/10}
                for r in rows])
            manifest(fp, batch_id="fixture-p06", source_kind="fixture", p01_batch="index", p02_batch="clean",
                     attempt_index_sha256=attempts["sha256"],feature_groups={"logs":["fp_signal"]},
                     outputs={fp_file.name:fp_output})
            with patch("ghawtrace.p07.cohort.REPORTS", reports):
                out = root/"outputs"
                baseline, reused = prepare(p01,p03,p05,out)
                self.assertFalse(reused)
                self.assertEqual(verify(baseline)["verified_rank_rows"], 120)
                paired, _ = prepare(p01,p03,p05,out,fingerprints=fp)
                self.assertEqual(verify(paired)["verified_ablation_rows"], 40)
                self.assertEqual(prepare(p01,p03,p05,out,fingerprints=fp), (paired, True))
                rank_file = paired/"rankings.parquet"
                raw = rank_file.read_bytes()
                rank_file.write_bytes(raw[:30] + bytes([raw[30]^1]) + raw[31:])
                with self.assertRaises(ValueError):
                    prepare(p01,p03,p05,out,fingerprints=fp)
                wrong = json.loads((fp/"manifest.json").read_text())
                wrong["p01_batch"] = "another"
                write_json(fp/"manifest.json", wrong)
                with self.assertRaisesRegex(ValueError, "universe"):
                    prepare(p01,p03,p05,out,fingerprints=fp)

if __name__ == "__main__":
    unittest.main()
