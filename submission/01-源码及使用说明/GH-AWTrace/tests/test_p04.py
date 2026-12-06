"""Unit and regression tests for P04 workflow clustering and verification."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p04.cluster_pipeline import preprocess_profile, run_local_pipeline
from ghawtrace.p04.spec import (
    CLUSTERED_STATUS,
    FEATURE_NAMES,
    FEATURE_SPEC,
    INTERPRETATION_COLUMNS,
    OBSERVATION_WINDOW_UTC,
    SINGLE_RUN_CLUSTER_ID,
    SINGLE_RUN_REASON,
    SINGLE_RUN_STATUS,
    VERSION,
    canonical_cluster_permutation,
    exact_median,
    infer_prototype_label,
    transform_value,
    unscale_center,
)
from ghawtrace.p04.verify_clusters import verify_p04


def _make_profile_row(
    repo_id,
    workflow_path,
    run_count=20,
    observation_span_days=30,
    active_day_rate=0.8,
    mean_runs_per_active_day=1.5,
    interval_median_seconds=86400.0,
    elapsed_median_seconds=60.0,
    elapsed_p90_seconds=120.0,
    failure_rate=0.1,
    skipped_rate=0.0,
    retry_rate=0.0,
    hour_entropy_bits=1.5,
    night_share_utc=0.0,
    schedule_share=1.0,
    dispatch_share=0.0,
    webhook_share=0.0,
    event_entropy_bits=0.0,
):
    return {
        "repo_id": int(repo_id),
        "workflow_path": workflow_path,
        "run_count": int(run_count),
        "observation_span_days": int(observation_span_days),
        "active_day_rate": float(active_day_rate),
        "mean_runs_per_active_day": float(mean_runs_per_active_day),
        "interval_median_seconds": float(interval_median_seconds) if interval_median_seconds is not None else None,
        "elapsed_median_seconds": float(elapsed_median_seconds) if elapsed_median_seconds is not None else None,
        "elapsed_p90_seconds": float(elapsed_p90_seconds) if elapsed_p90_seconds is not None else None,
        "failure_rate": float(failure_rate) if failure_rate is not None else None,
        "skipped_rate": float(skipped_rate),
        "retry_rate": float(retry_rate) if retry_rate is not None else None,
        "hour_entropy_bits": float(hour_entropy_bits),
        "night_share_utc": float(night_share_utc),
        "schedule_share": float(schedule_share),
        "dispatch_share": float(dispatch_share),
        "webhook_share": float(webhook_share),
        "event_entropy_bits": float(event_entropy_bits),
    }


def _write_profile_parquet(path, rows):
    schema = pa.schema([
        ("repo_id", pa.int64()),
        ("workflow_path", pa.string()),
        ("run_count", pa.int64()),
        ("observation_span_days", pa.int32()),
        ("active_day_rate", pa.float64()),
        ("mean_runs_per_active_day", pa.float64()),
        ("interval_median_seconds", pa.float64()),
        ("elapsed_median_seconds", pa.float64()),
        ("elapsed_p90_seconds", pa.float64()),
        ("failure_rate", pa.float64()),
        ("skipped_rate", pa.float64()),
        ("retry_rate", pa.float64()),
        ("hour_entropy_bits", pa.float64()),
        ("night_share_utc", pa.float64()),
        ("schedule_share", pa.float64()),
        ("dispatch_share", pa.float64()),
        ("webhook_share", pa.float64()),
        ("event_entropy_bits", pa.float64()),
    ])
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, path)


def _synthetic_three_cluster_rows():
    rows = []
    # Cluster A: daily scheduled failing
    for i in range(8):
        rows.append(_make_profile_row(
            100 + i, f".github/workflows/sched_{i}.yml",
            run_count=50 + i, active_day_rate=0.95, interval_median_seconds=86400.0 + i * 10,
            elapsed_median_seconds=40.0 + i, failure_rate=0.95, skipped_rate=0.0,
            hour_entropy_bits=1.2, night_share_utc=0.05, schedule_share=1.0, webhook_share=0.0,
        ))
    # Cluster B: webhook high-skip fast
    for i in range(8):
        rows.append(_make_profile_row(
            200 + i, f".github/workflows/skip_{i}.yml",
            run_count=200 + i * 2, active_day_rate=0.80, interval_median_seconds=600.0 + i * 5,
            elapsed_median_seconds=2.0 + 0.1 * i, failure_rate=0.10, skipped_rate=0.90,
            hour_entropy_bits=2.8, night_share_utc=0.25, schedule_share=0.0, webhook_share=1.0,
        ))
    # Cluster C: UTC night scheduled
    for i in range(8):
        rows.append(_make_profile_row(
            300 + i, f".github/workflows/night_{i}.yml",
            run_count=12 + i, active_day_rate=0.60, interval_median_seconds=86500.0 + i * 20,
            elapsed_median_seconds=120.0 + i, failure_rate=0.85, skipped_rate=0.0,
            hour_entropy_bits=0.5, night_share_utc=0.98, schedule_share=1.0, webhook_share=0.0,
        ))
    # Isolated single-run rows
    for i in range(4):
        rows.append(_make_profile_row(
            400 + i, f".github/workflows/single_{i}.yml",
            run_count=1, observation_span_days=1, active_day_rate=1.0,
            interval_median_seconds=None, elapsed_median_seconds=30.0,
            failure_rate=0.0, skipped_rate=0.0,
        ))
    return rows


class P04SpecTest(unittest.TestCase):
    def test_spec_helpers_and_labels(self):
        self.assertEqual(exact_median([5.0, 1.0, None, 3.0, float("nan")]), 3.0)
        self.assertEqual(exact_median([1.0, 2.0, 3.0, 4.0]), 2.5)
        self.assertIsNone(exact_median([None, float("nan")]))

        t = transform_value(99.0, "log1p")
        orig = unscale_center([0.0] * len(FEATURE_SPEC), [t] + [0.0] * (len(FEATURE_SPEC) - 1), [1.0] * len(FEATURE_SPEC))
        self.assertAlmostEqual(orig["run_count"], 99.0, places=9)

        perm = canonical_cluster_permutation({0: 5, 1: 20, 2: 10}, [[1.0], [2.0], [3.0]])
        self.assertEqual(perm, {1: 0, 2: 1, 0: 2})

        slug, zh, rat = infer_prototype_label({}, SINGLE_RUN_CLUSTER_ID)
        self.assertEqual(slug, "single_run_observed_once")
        self.assertIn("当前输入批次观测期", rat)

        _, _, custom_rat = infer_prototype_label({}, SINGLE_RUN_CLUSTER_ID, observation_window="2026-01-01 to 2026-02-01 UTC")
        self.assertIn("2026-01-01 to 2026-02-01 UTC", custom_rat)

        _, _, night_rat = infer_prototype_label(
            {"schedule_share": 1.0, "night_share_utc": 0.95, "failure_rate": 0.9}, 0
        )
        self.assertIn("UTC", night_rat)

        # Counterexample 1: scheduled + high skip + long duration must NOT be labeled Webhook/高频/短
        skip_slug, skip_zh, _ = infer_prototype_label(
            {
                "skipped_rate": 0.8,
                "schedule_share": 1.0,
                "webhook_share": 0.0,
                "elapsed_median_seconds": 3600.0,
                "run_count": 10.0,
            },
            0,
        )
        self.assertNotIn("Webhook", skip_zh)
        self.assertNotIn("高频", skip_zh)
        self.assertNotIn("短", skip_zh)
        self.assertIn("高跳过率", skip_zh)
        self.assertEqual(skip_slug, "scheduled_high_skip_long")

        # Counterexample 2: UTC night with low failure must NOT be labeled 高失败
        _, night_low_zh, _ = infer_prototype_label(
            {"schedule_share": 1.0, "night_share_utc": 0.9, "failure_rate": 0.1}, 1
        )
        self.assertIn("UTC深夜", night_low_zh)
        self.assertNotIn("高失败", night_low_zh)


class P04PipelineTest(unittest.TestCase):
    def test_synthetic_multicluster_pipeline_and_reproducibility(self):
        rows = _synthetic_three_cluster_rows()
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile_path = root / "workflow_profile.parquet"
            _write_profile_parquet(profile_path, rows)

            out_root = root / "p04"
            res1 = run_local_pipeline(
                profile_path, out_root, k_values=(2, 3, 4), seeds=(42, 102, 202), selected_k=3, primary_seed=42
            )
            res2 = run_local_pipeline(
                profile_path, out_root, k_values=(2, 3, 4), seeds=(42, 102, 202), selected_k=3, primary_seed=42
            )
            self.assertFalse(res1["reused"])
            self.assertTrue(res2["reused"])

            batch = Path(res1["batch_dir"])
            manifest = res1["manifest"]
            self.assertEqual(manifest["rows"], len(rows))
            self.assertEqual(manifest["multi_run_workflows"], 24)
            self.assertEqual(manifest["single_run_workflows"], 4)

            clusters = pq.read_table(batch / "workflow_clusters.parquet").to_pylist()
            self.assertEqual(len(clusters), len(rows))
            single_items = [r for r in clusters if r["run_count"] == 1]
            self.assertEqual(len(single_items), 4)
            for item in single_items:
                self.assertEqual(item["cluster_id"], SINGLE_RUN_CLUSTER_ID)
                self.assertEqual(item["cluster_status"], SINGLE_RUN_STATUS)
                self.assertEqual(item["single_run_reason"], SINGLE_RUN_REASON)

            k_sel = json.loads((batch / "k_selection.json").read_text(encoding="utf-8"))
            k3 = next(r for r in k_sel["summary_by_k"] if r["k"] == 3)
            self.assertGreater(k3["silhouette_mean"], 0.65)
            self.assertAlmostEqual(k3["cross_seed_ari_mean"], 1.0, places=9)

    def test_missing_values_zero_variance_and_sample_k_adaptation(self):
        # 5 multi-run rows with constant night_share_utc=0.0 (zero variance) and missing failure_rate
        rows = [
            _make_profile_row(1, "a.yml", run_count=10, failure_rate=None, night_share_utc=0.0, schedule_share=1.0, webhook_share=0.0),
            _make_profile_row(2, "b.yml", run_count=12, failure_rate=0.2, night_share_utc=0.0, schedule_share=1.0, webhook_share=0.0),
            _make_profile_row(3, "c.yml", run_count=100, failure_rate=0.8, night_share_utc=0.0, schedule_share=0.0, webhook_share=1.0),
            _make_profile_row(4, "d.yml", run_count=110, failure_rate=0.9, night_share_utc=0.0, schedule_share=0.0, webhook_share=1.0),
            _make_profile_row(5, "e.yml", run_count=105, failure_rate=None, night_share_utc=0.0, schedule_share=0.0, webhook_share=1.0),
            _make_profile_row(6, "single.yml", run_count=1, interval_median_seconds=None, night_share_utc=0.0),
        ]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile_path = root / "workflow_profile.parquet"
            _write_profile_parquet(profile_path, rows)
            prep = preprocess_profile(profile_path)
            self.assertEqual(prep.missing_counts["failure_rate"], 2)
            # Exact median of [0.2, 0.8, 0.9] is 0.8
            self.assertAlmostEqual(prep.imputation_medians["failure_rate"], 0.8)
            self.assertEqual(prep.scaler_std["night_share_utc"], 0.0)
            self.assertTrue(np.all(prep.standardized_matrix[:, FEATURE_NAMES.index("night_share_utc")] == 0.0))

            res = run_local_pipeline(
                profile_path, root / "out", k_values=(2, 6, 8), seeds=(42, 102, 202), selected_k=6, mode="sample"
            )
            self.assertEqual(res["manifest"]["evaluated_k_values"], [2])
            self.assertEqual(res["manifest"]["selected_k"], 2)

    def test_representatives_and_boundary_detection(self):
        rows = _synthetic_three_cluster_rows()
        # Add an explicit midpoint workflow halfway between Cluster A (sched, fail=0.95) and Cluster C (night=0.98)
        rows.append(_make_profile_row(
            999, ".github/workflows/boundary_mid.yml",
            run_count=28, active_day_rate=0.775, interval_median_seconds=86450.0,
            elapsed_median_seconds=70.0, failure_rate=0.90, skipped_rate=0.0,
            hour_entropy_bits=0.85, night_share_utc=0.515, schedule_share=1.0, webhook_share=0.0,
        ))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile_path = root / "workflow_profile.parquet"
            _write_profile_parquet(profile_path, rows)
            res = run_local_pipeline(
                profile_path, root / "out", k_values=(3,), seeds=(42, 102, 202), selected_k=3, primary_seed=42
            )
            protos = json.loads((Path(res["batch_dir"]) / "prototypes.json").read_text(encoding="utf-8"))
            for c in protos["clusters"]:
                self.assertEqual(len(c["representative_workflows"]), 3)
            boundary_ids = {b["repo_id"] for b in protos["boundary_examples"]}
            self.assertIn(999, boundary_ids)
            b999 = next(b for b in protos["boundary_examples"] if b["repo_id"] == 999)
            self.assertGreater(b999["distance_ratio"], 0.85)


    def test_observation_window_derived_and_incomplete_batch_rejected(self):
        rows = _synthetic_three_cluster_rows()
        t_start = datetime(2026, 3, 1, 0, 0, tzinfo=timezone.utc)
        t_end = datetime(2026, 4, 15, 12, 0, tzinfo=timezone.utc)
        for idx, r in enumerate(rows):
            r["first_seen_utc"] = t_start
            r["last_seen_utc"] = t_end if idx == 0 else datetime(2026, 3, 20, 0, 0, tzinfo=timezone.utc)

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile_path = root / "workflow_profile.parquet"
            # Keep exact float64/int types while preserving timestamp('us', tz='UTC')
            schema = pa.schema([
                ("repo_id", pa.int64()),
                ("workflow_path", pa.string()),
                ("run_count", pa.int64()),
                ("observation_span_days", pa.int32()),
                ("active_day_rate", pa.float64()),
                ("mean_runs_per_active_day", pa.float64()),
                ("interval_median_seconds", pa.float64()),
                ("elapsed_median_seconds", pa.float64()),
                ("elapsed_p90_seconds", pa.float64()),
                ("failure_rate", pa.float64()),
                ("skipped_rate", pa.float64()),
                ("retry_rate", pa.float64()),
                ("hour_entropy_bits", pa.float64()),
                ("night_share_utc", pa.float64()),
                ("schedule_share", pa.float64()),
                ("dispatch_share", pa.float64()),
                ("webhook_share", pa.float64()),
                ("event_entropy_bits", pa.float64()),
                ("first_seen_utc", pa.timestamp("us", tz="UTC")),
                ("last_seen_utc", pa.timestamp("us", tz="UTC")),
            ])
            pq.write_table(pa.Table.from_pylist(rows, schema=schema), profile_path)

            out_root = root / "p04"
            res = run_local_pipeline(
                profile_path, out_root, k_values=(3,), seeds=(42, 102), selected_k=3, primary_seed=42
            )
            batch = Path(res["batch_dir"])
            protos = json.loads((batch / "prototypes.json").read_text(encoding="utf-8"))
            self.assertEqual(protos["observation_window_utc"], "2026-03-01 to 2026-04-15 UTC")
            self.assertIn("2026-03-01 to 2026-04-15 UTC", protos["isolated_single_run_group"]["rationale"])

            # Delete workflow_clusters.parquet -> reuse must fail loudly rather than returning reused=True
            clusters_file = batch / "workflow_clusters.parquet"
            backup = root / "clusters.parquet.bak"
            shutil.move(str(clusters_file), str(backup))
            with self.assertRaisesRegex(ValueError, "valid completed batch"):
                run_local_pipeline(
                    profile_path, out_root, k_values=(3,), seeds=(42, 102), selected_k=3, primary_seed=42
                )

            # Corrupt concurrent publish branch when target exists without required output file
            with mock.patch.object(Path, "rename", side_effect=OSError("exists")):
                with self.assertRaisesRegex(ValueError, "valid completed batch"):
                    run_local_pipeline(
                        profile_path, out_root, k_values=(3,), seeds=(42, 102), selected_k=3, primary_seed=42
                    )

            # Restore file but alter bytes -> size check rejects
            shutil.move(str(backup), str(clusters_file))
            ok_again = run_local_pipeline(
                profile_path, out_root, k_values=(3,), seeds=(42, 102), selected_k=3, primary_seed=42
            )
            self.assertTrue(ok_again["reused"])
            (batch / "k_selection.json").write_text("{}", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "valid completed batch"):
                run_local_pipeline(
                    profile_path, out_root, k_values=(3,), seeds=(42, 102), selected_k=3, primary_seed=42
                )

    def test_in_place_local_upgrade_preserves_v1_and_reuses_v2(self):
        rows = _synthetic_three_cluster_rows()
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile_path = root / "workflow_profile.parquet"
            _write_profile_parquet(profile_path, rows)
            out_root = root / "p04"
            out_root.mkdir()

            # Simulate an old v1 complete batch directory (no local_format_version, no outputs field).
            v1_digest = hashlib.sha256(
                json.dumps(
                    {
                        "version": VERSION,
                        "mode": "full",
                        "profile_sha256": sha256_file(profile_path),
                        "k_values": [2, 3, 4],
                        "seeds": [42, 102, 202],
                        "selected_k": 3,
                        "primary_seed": 42,
                    },
                    sort_keys=True,
                ).encode("utf-8")
            ).hexdigest()[:12]
            v1_dir = out_root / f"p04-local-{v1_digest}"
            v1_dir.mkdir()
            for fname in ("workflow_clusters.parquet", "k_selection.json", "prototypes.json"):
                (v1_dir / fname).write_text("legacy-v1-artifact", encoding="utf-8")
            v1_manifest = {"status": "success", "version": VERSION, "batch_id": v1_dir.name, "rows": len(rows)}
            (v1_dir / "manifest.json").write_text(json.dumps(v1_manifest), encoding="utf-8")

            # New pipeline writes a separate v2 batch in the same output_root and keeps v1 intact.
            res1 = run_local_pipeline(
                profile_path, out_root, k_values=(2, 3, 4), seeds=(42, 102, 202), selected_k=3, primary_seed=42
            )
            self.assertFalse(res1["reused"])
            self.assertNotEqual(Path(res1["batch_dir"]).name, v1_dir.name)
            self.assertEqual((v1_dir / "workflow_clusters.parquet").read_text(encoding="utf-8"), "legacy-v1-artifact")

            # Subsequent run with the same v2 format reuses the new batch cleanly.
            res2 = run_local_pipeline(
                profile_path, out_root, k_values=(2, 3, 4), seeds=(42, 102, 202), selected_k=3, primary_seed=42
            )
            self.assertTrue(res2["reused"])
            self.assertEqual(res2["batch_dir"], res1["batch_dir"])


class P04VerifyCounterexampleTest(unittest.TestCase):
    def _build_mock_spark_batch(self, root, profile_path):
        prep = preprocess_profile(profile_path)
        local_res = run_local_pipeline(
            profile_path,
            root / "local",
            k_values=(2, 3, 4),
            seeds=(42, 102, 202),
            selected_k=3,
            primary_seed=42,
        )
        local_dir = Path(local_res["batch_dir"])
        local_clusters = pq.read_table(local_dir / "workflow_clusters.parquet").to_pylist()
        local_by_key = {(r["repo_id"], r["workflow_path"]): r for r in local_clusters}

        spark_dir = root / "spark_batch"
        (spark_dir / "workflow_clusters").mkdir(parents=True)
        (spark_dir / "grid_assignments").mkdir(parents=True)
        (spark_dir / "standardized_features").mkdir(parents=True)

        workers = ["node2", "node3", "node4"]
        cluster_rows = []
        breakdown = {}
        for idx, (k, r) in enumerate(local_by_key.items()):
            w = workers[idx % len(workers)]
            row = dict(r)
            row.pop("silhouette_sample", None)
            row["worker"] = w
            cluster_rows.append(row)
            bkey = (w, row["cluster_status"], int(row["cluster_id"]))
            breakdown[bkey] = breakdown.get(bkey, 0) + 1

        pq.write_table(
            pa.Table.from_pylist(cluster_rows),
            spark_dir / "workflow_clusters" / "part-00000.parquet",
        )

        # Build standardized_features matching prep.standardized_matrix and 3x3 formal grid
        std_rows = []
        grid_rows = []
        for i, (repo_id, wf_path) in enumerate(prep.multi_keys):
            srow = {"repo_id": int(repo_id), "workflow_path": wf_path}
            for j, name in enumerate(FEATURE_NAMES):
                srow["z_" + name] = float(prep.standardized_matrix[i, j])
            std_rows.append(srow)
            cid = int(local_by_key[(repo_id, wf_path)]["cluster_id"])
            grid_rows.append({
                "repo_id": int(repo_id),
                "workflow_path": wf_path,
                "k2_s42": cid % 2,
                "k2_s102": cid % 2,
                "k2_s202": cid % 2,
                "k3_s42": cid,
                "k3_s102": cid,
                "k3_s202": cid,
                "k4_s42": cid,
                "k4_s102": cid,
                "k4_s202": cid,
            })
        pq.write_table(pa.Table.from_pylist(std_rows), spark_dir / "standardized_features" / "part-00000.parquet")
        pq.write_table(pa.Table.from_pylist(grid_rows), spark_dir / "grid_assignments" / "part-00000.parquet")

        centers = {}
        for cid in range(3):
            idxs = [i for i, k in enumerate(prep.multi_keys) if local_by_key[k]["cluster_id"] == cid]
            centers[str(cid)] = np.mean(prep.standardized_matrix[idxs], axis=0).tolist()

        manifest = {
            "status": "success",
            "version": VERSION,
            "engine": "spark2_jvm_mllib",
            "spark_version": "2.0.0",
            "application_id": "app-20261128000000-0001",
            "master": "spark://10.176.62.226:7077",
            "output_uri": "hdfs://10.176.62.230:9000/data/ghawtrace/test/full/p04-app-20261128000000-0001",
            "mode": "full",
            "p03_batch_id": None,
            "p03_profile_sha256": sha256_file(profile_path),
            "rows": prep.total_rows,
            "unique_workflows": prep.total_rows,
            "partitions": 24,
            "k_values": [2, 3, 4],
            "seeds": [42, 102, 202],
            "selected_k": 3,
            "primary_seed": 42,
            "canonical_cluster_sizes": {str(c): sum(1 for k in prep.multi_keys if local_by_key[k]["cluster_id"] == c) for c in range(3)},
            "canonical_centers_scaled": centers,
            "k_grid_summary": [
                {"k": k, "seed": s, "wsse": float(k * 10)}
                for k in (2, 3, 4)
                for s in (42, 102, 202)
            ],
            "worker_breakdown": [
                {"worker": w, "cluster_status": st, "cluster_id": cid, "count": cnt}
                for (w, st, cid), cnt in sorted(breakdown.items())
            ],
        }
        (spark_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        return spark_dir, local_dir, manifest

    def test_verify_p04_passes_and_rejects_tampering(self):
        rows = _synthetic_three_cluster_rows()
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            profile_path = root / "workflow_profile.parquet"
            _write_profile_parquet(profile_path, rows)
            spark_dir, local_dir, manifest = self._build_mock_spark_batch(root, profile_path)

            ok = verify_p04(profile_path, spark_dir, local_batch=local_dir)
            self.assertEqual(ok["acceptance"]["status"], "success")
            self.assertLess(ok["acceptance"]["max_standardized_feature_diff"], 1e-12)
            self.assertAlmostEqual(ok["acceptance"]["cross_engine"]["spark2_vs_sklearn_ari"], 1.0, places=9)

            # 1. Standardized feature NaN, Inf, and numeric drift > 1e-9 rejected
            std_path = spark_dir / "standardized_features" / "part-00000.parquet"
            std_rows = pq.read_table(std_path).to_pylist()
            orig_val = std_rows[0]["z_run_count"]
            for bad_val, pattern in (
                (float("nan"), "Non-finite"),
                (float("inf"), "Non-finite"),
                (orig_val + 1e-3, "Standardized feature drift"),
            ):
                std_rows[0]["z_run_count"] = bad_val
                pq.write_table(pa.Table.from_pylist(std_rows), std_path)
                with self.assertRaisesRegex(ValueError, pattern):
                    verify_p04(profile_path, spark_dir)
            std_rows[0]["z_run_count"] = orig_val
            pq.write_table(pa.Table.from_pylist(std_rows), std_path)

            # 1b. Negative distance (-5.0), tampered margin, ratio, or second_nearest_cluster rejected
            c_path = spark_dir / "workflow_clusters" / "part-00000.parquet"
            c_rows = pq.read_table(c_path).to_pylist()
            c_idx = next(i for i, r in enumerate(c_rows) if r["cluster_status"] == CLUSTERED_STATUS)
            orig_row = dict(c_rows[c_idx])

            c_rows[c_idx]["distance_to_center"] = -5.0
            pq.write_table(pa.Table.from_pylist(c_rows), c_path)
            with self.assertRaisesRegex(ValueError, "Negative distance"):
                verify_p04(profile_path, spark_dir)

            c_rows[c_idx] = dict(orig_row)
            c_rows[c_idx]["boundary_margin"] = orig_row["boundary_margin"] + 0.5
            pq.write_table(pa.Table.from_pylist(c_rows), c_path)
            with self.assertRaisesRegex(ValueError, "Stored distance metrics mismatch"):
                verify_p04(profile_path, spark_dir)

            c_rows[c_idx] = dict(orig_row)
            c_rows[c_idx]["distance_ratio"] = orig_row["distance_ratio"] + 0.2
            pq.write_table(pa.Table.from_pylist(c_rows), c_path)
            with self.assertRaisesRegex(ValueError, "Stored distance metrics mismatch"):
                verify_p04(profile_path, spark_dir)

            c_rows[c_idx] = dict(orig_row)
            c_rows[c_idx]["second_nearest_cluster"] = (orig_row["second_nearest_cluster"] + 1) % 3
            pq.write_table(pa.Table.from_pylist(c_rows), c_path)
            with self.assertRaisesRegex(ValueError, "Second nearest|equals cluster_id"):
                verify_p04(profile_path, spark_dir)

            c_rows[c_idx] = dict(orig_row)
            pq.write_table(pa.Table.from_pylist(c_rows), c_path)

            # 1c. Reject passing same Spark job / same application_id / same output_uri as repeat;
            # accept distinct Spark job (even with single K=3, seed=42 and identical assignments -> ARI=1.0).
            with self.assertRaisesRegex(ValueError, "Repeat batch path must differ"):
                verify_p04(profile_path, spark_dir, repeat_batch=spark_dir)

            rep_dir = root / "repeat_batch"
            shutil.copytree(spark_dir, rep_dir)
            with self.assertRaisesRegex(ValueError, "distinct Spark application_id"):
                verify_p04(profile_path, spark_dir, repeat_batch=rep_dir)

            rep_same_uri = dict(manifest)
            rep_same_uri["application_id"] = "app-20261128000000-0002"
            (rep_dir / "manifest.json").write_text(json.dumps(rep_same_uri), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "output_uri must differ"):
                verify_p04(profile_path, spark_dir, repeat_batch=rep_dir)

            # Distinct application_id + distinct output_uri + single K/seed in repeat passes cleanly
            rep_ok = dict(manifest)
            rep_ok["application_id"] = "app-20261128000000-0002"
            rep_ok["output_uri"] = "hdfs://10.176.62.230:9000/data/ghawtrace/test/repeat/p04-app-20261128000000-0002"
            rep_ok["partitions"] = 17
            rep_ok["k_values"] = [3]
            rep_ok["seeds"] = [42]
            rep_ok["k_grid_summary"] = [{"k": 3, "seed": 42, "wsse": 30.0}]
            (rep_dir / "manifest.json").write_text(json.dumps(rep_ok), encoding="utf-8")
            ok_rep = verify_p04(profile_path, spark_dir, repeat_batch=rep_dir, local_batch=local_dir)
            self.assertAlmostEqual(ok_rep["acceptance"]["repeat_run"]["ari_vs_primary"], 1.0, places=9)
            self.assertEqual(ok_rep["acceptance"]["repeat_run"]["application_id"], "app-20261128000000-0002")

            # 1d. Formal full primary batch with insufficient grid (<3 K or <3 seeds or missing col) rejected
            for bad_k, bad_s, err_pat in (
                ([3], [42], "at least 3 K values"),
                ([2, 3], [42, 102, 202], "at least 3 K values"),
                ([2, 3, 4], [42, 102], "at least 3 K values"),
            ):
                bad_grid_m = dict(manifest)
                bad_grid_m["k_values"] = bad_k
                bad_grid_m["seeds"] = bad_s
                bad_grid_m["k_grid_summary"] = [
                    {"k": k, "seed": s, "wsse": 10.0} for k in bad_k for s in bad_s
                ]
                (spark_dir / "manifest.json").write_text(json.dumps(bad_grid_m), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, err_pat):
                    verify_p04(profile_path, spark_dir)
            (spark_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

            grid_p = spark_dir / "grid_assignments" / "part-00000.parquet"
            full_grid_tbl = pq.read_table(grid_p)
            pq.write_table(full_grid_tbl.drop(["k4_s202"]), grid_p)
            with self.assertRaisesRegex(ValueError, "Missing grid assignment column"):
                verify_p04(profile_path, spark_dir)
            pq.write_table(full_grid_tbl, grid_p)

            # 1e. Repeat batch duplicate key (extra row, unchanged unique key set & updated breakdown)
            # and mismatched selected_k / primary_seed rejected
            rep_c_path = rep_dir / "workflow_clusters" / "part-00000.parquet"
            rep_rows = pq.read_table(rep_c_path).to_pylist()
            dup_row = dict(rep_rows[0])
            rep_rows.append(dup_row)
            pq.write_table(pa.Table.from_pylist(rep_rows), rep_c_path)
            rep_bd = {}
            for r in rep_rows:
                bk = (r["worker"], r["cluster_status"], int(r["cluster_id"]))
                rep_bd[bk] = rep_bd.get(bk, 0) + 1
            rep_manifest = dict(rep_ok)
            rep_manifest["rows"] = len(rep_rows)
            rep_manifest["unique_workflows"] = len(rep_rows)
            rep_manifest["worker_breakdown"] = [
                {"worker": w, "cluster_status": st, "cluster_id": cid, "count": cnt}
                for (w, st, cid), cnt in sorted(rep_bd.items())
            ]
            (rep_dir / "manifest.json").write_text(json.dumps(rep_manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "rows, selected_k, or primary_seed|row count mismatch|duplicate workflow key"):
                verify_p04(profile_path, spark_dir, repeat_batch=rep_dir)

            # Even if manifest rows stays equal to expected while parquet secretly has duplicate key
            rep_manifest["rows"] = manifest["rows"]
            rep_manifest["unique_workflows"] = manifest["rows"]
            (rep_dir / "manifest.json").write_text(json.dumps(rep_manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "breakdown differs|row count mismatch|Incomplete multi-worker"):
                verify_p04(profile_path, spark_dir, repeat_batch=rep_dir)

            # Restore repeat rows, mismatch selected_k -> rejected
            pq.write_table(pa.Table.from_pylist(rep_rows[:-1]), rep_c_path)
            rep_manifest = dict(rep_ok)
            rep_manifest["selected_k"] = 2
            (rep_dir / "manifest.json").write_text(json.dumps(rep_manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "selected_k"):
                verify_p04(profile_path, spark_dir, repeat_batch=rep_dir)

            # Local batch duplicate key rejected
            loc_copy = root / "local_bad"
            shutil.copytree(local_dir, loc_copy)
            loc_pq = loc_copy / "workflow_clusters.parquet"
            loc_rows = pq.read_table(loc_pq).to_pylist()
            pq.write_table(pa.Table.from_pylist(loc_rows + [dict(loc_rows[0])]), loc_pq)
            with self.assertRaisesRegex(ValueError, "row count mismatch"):
                verify_p04(profile_path, spark_dir, local_batch=loc_copy)

            # 2. Manifest worker_breakdown mismatch rejected
            bad_manifest = dict(manifest)
            bad_manifest["worker_breakdown"] = [
                {"worker": "node2", "cluster_status": CLUSTERED_STATUS, "cluster_id": 0, "count": manifest["rows"]}
            ]
            (spark_dir / "manifest.json").write_text(json.dumps(bad_manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "breakdown differs"):
                verify_p04(profile_path, spark_dir)

            # 3. Single-worker masquerading as multi-worker full run rejected
            c_path = spark_dir / "workflow_clusters" / "part-00000.parquet"
            c_rows = pq.read_table(c_path).to_pylist()
            single_bd = {}
            for r in c_rows:
                r["worker"] = "node2"
                bk = ("node2", r["cluster_status"], int(r["cluster_id"]))
                single_bd[bk] = single_bd.get(bk, 0) + 1
            pq.write_table(pa.Table.from_pylist(c_rows), c_path)
            bad_manifest["worker_breakdown"] = [
                {"worker": w, "cluster_status": st, "cluster_id": cid, "count": cnt}
                for (w, st, cid), cnt in sorted(single_bd.items())
            ]
            (spark_dir / "manifest.json").write_text(json.dumps(bad_manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Incomplete multi-worker"):
                verify_p04(profile_path, spark_dir)

            # 4. Dropped workflow key rejected
            pq.write_table(pa.Table.from_pylist(c_rows[:-1]), c_path)
            with self.assertRaisesRegex(ValueError, "breakdown differs|Row count mismatch"):
                verify_p04(profile_path, spark_dir)


if __name__ == "__main__":
    unittest.main()
