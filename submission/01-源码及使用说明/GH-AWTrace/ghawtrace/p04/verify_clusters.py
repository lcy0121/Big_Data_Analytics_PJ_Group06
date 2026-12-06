"""Cross-engine verification, exact Silhouette/ARI scoring, and prototype reporting for P04."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from sklearn.metrics import adjusted_rand_score, silhouette_samples

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p04.cluster_pipeline import (
    build_prototype_report,
    evaluate_k_grid,
    preprocess_profile,
    resolve_profile_path,
)
from ghawtrace.p04.spec import (
    CLUSTERED_STATUS,
    FEATURE_NAMES,
    SINGLE_RUN_CLUSTER_ID,
    SINGLE_RUN_STATUS,
    VERSION,
    nearest_and_second_distances,
)

MIN_FORMAL_K = 3
MIN_FORMAL_SEEDS = 3


def _require_finite(value, context):
    if value is None:
        raise ValueError(f"Null numeric value for {context}")
    val = float(value)
    if not math.isfinite(val):
        raise ValueError(f"Non-finite numeric value {value!r} for {context}")
    return val


def _validate_cluster_rows(rows, all_key_set, single_key_set, label):
    """Validate total rows, unique keys, and single-run isolation before building lookup dicts."""
    if len(rows) != len(all_key_set):
        raise ValueError(f"{label} row count mismatch: {len(rows)} vs {len(all_key_set)}")
    seen_keys = {}
    single_keys = set()
    for row in rows:
        key = (row["repo_id"], row["workflow_path"])
        if key[0] is None or key[1] is None:
            raise ValueError(f"{label} null workflow key: {key}")
        if key in seen_keys:
            raise ValueError(f"{label} duplicate workflow key: {key}")
        seen_keys[key] = row
        status = row["cluster_status"]
        if status == SINGLE_RUN_STATUS:
            if int(row["cluster_id"]) != SINGLE_RUN_CLUSTER_ID:
                raise ValueError(f"{label} single-run workflow must have cluster_id=-1: {key}")
            single_keys.add(key)
        elif status == CLUSTERED_STATUS:
            if int(row["cluster_id"]) < 0:
                raise ValueError(f"{label} clustered workflow has negative cluster_id: {key}")
        else:
            raise ValueError(f"{label} unknown cluster_status: {status!r}")
    if set(seen_keys) != all_key_set:
        raise ValueError(f"{label} workflow key set differs from P03 workflow_profile")
    if single_keys != single_key_set:
        raise ValueError(f"{label} single-run isolated workflow set differs from run_count == 1 rows")
    return seen_keys


def _validate_canonical_centers(manifest, selected_k):
    raw_centers = manifest.get("canonical_centers_scaled")
    if not isinstance(raw_centers, dict):
        raise ValueError("Missing canonical_centers_scaled in manifest")
    expected_keys = {str(cid) for cid in range(selected_k)}
    if set(raw_centers.keys()) != expected_keys:
        raise ValueError(f"canonical_centers_scaled keys {sorted(raw_centers)} != {sorted(expected_keys)}")
    centers = []
    for cid in range(selected_k):
        vec = raw_centers[str(cid)]
        if len(vec) != len(FEATURE_NAMES):
            raise ValueError(f"Cluster {cid} center dim {len(vec)} != {len(FEATURE_NAMES)}")
        centers.append([_require_finite(v, f"center[{cid}][{j}]") for j, v in enumerate(vec)])
    return centers


def _point_distance(point, center):
    return math.sqrt(sum((float(a) - float(b)) ** 2 for a, b in zip(point, center)))


def _read_parquet_rows(path):
    dataset = ds.dataset(path, format="parquet")
    return dataset.to_table()


def verify_worker_breakdown(clusters_table, manifest, mode):
    """Reconcile persisted (worker, cluster_status, cluster_id) counts with manifest."""
    if not manifest.get("worker_breakdown"):
        raise ValueError("Missing worker_breakdown in cluster manifest")
    stored = Counter()
    for row in clusters_table.select(["worker", "cluster_status", "cluster_id"]).to_pylist():
        stored[(row["worker"], row["cluster_status"], int(row["cluster_id"]))] += 1

    reported = Counter()
    for item in manifest["worker_breakdown"]:
        reported[(item["worker"], item["cluster_status"], int(item["cluster_id"]))] += int(item["count"])

    if dict(stored) != dict(reported):
        raise ValueError(f"Worker/status/cluster breakdown differs from manifest for {mode}")

    workers = Counter()
    for (worker, _, _), count in stored.items():
        if not worker:
            raise ValueError("Empty worker name in persisted cluster rows")
        workers[worker] += count

    if sum(workers.values()) != manifest["rows"] or (mode != "sample" and len(workers) < 2):
        raise ValueError(f"Incomplete multi-worker evidence for {mode}: {dict(workers)}")
    return dict(workers)


def _load_spark_batch(batch_dir, profile_sha256, p03_batch_id):
    batch_dir = Path(batch_dir)
    manifest = json.loads((batch_dir / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("status") != "success" or manifest.get("version") != VERSION:
        raise ValueError(f"Invalid P04 manifest in {batch_dir}")
    if p03_batch_id and manifest.get("p03_batch_id") != p03_batch_id:
        raise ValueError(f"P03 batch ID mismatch: {manifest.get('p03_batch_id')} vs {p03_batch_id}")
    if manifest.get("p03_profile_sha256") != profile_sha256:
        raise ValueError(
            f"P03 profile SHA-256 mismatch: {manifest.get('p03_profile_sha256')} vs {profile_sha256}"
        )
    if manifest.get("mode") != "sample" and not str(manifest.get("master", "")).startswith("spark://"):
        raise ValueError(f"Expected Spark Standalone master for full run, got {manifest.get('master')}")

    clusters_table = _read_parquet_rows(batch_dir / "workflow_clusters")
    grid_table = _read_parquet_rows(batch_dir / "grid_assignments")
    std_table = _read_parquet_rows(batch_dir / "standardized_features")
    return manifest, clusters_table, grid_table, std_table


def verify_p04(
    profile_input,
    spark_batch,
    repeat_batch=None,
    local_batch=None,
    z_tol=1e-9,
):
    """Verify Spark 2 P04 clustering batch against P03 profile and optional repeat/sklearn batches."""
    profile_path, p03_manifest_path = resolve_profile_path(profile_input)
    p03_manifest = json.loads(p03_manifest_path.read_text(encoding="utf-8")) if p03_manifest_path else None
    p03_batch_id = p03_manifest["batch_id"] if p03_manifest else None
    profile_sha256 = sha256_file(profile_path)

    prep = preprocess_profile(profile_path)
    multi_index = {key: idx for idx, key in enumerate(prep.multi_keys)}
    single_key_set = {(r["repo_id"], r["workflow_path"]) for r in prep.single_rows}
    all_key_set = set(multi_index) | single_key_set

    manifest, clusters_tbl, grid_tbl, std_tbl = _load_spark_batch(
        spark_batch, profile_sha256, p03_batch_id
    )
    mode = manifest.get("mode", "full")
    worker_rows = verify_worker_breakdown(clusters_tbl, manifest, mode)

    # 1. Verify row/key conservation and single-run isolation.
    cluster_rows = clusters_tbl.to_pylist()
    seen_cluster_keys = _validate_cluster_rows(cluster_rows, all_key_set, single_key_set, "Spark batch")

    # 2. Element-wise check of Spark standardized features against Python 3 reference.
    std_rows = std_tbl.to_pylist()
    if len(std_rows) != len(prep.multi_rows):
        raise ValueError(f"Standardized feature row mismatch: {len(std_rows)} vs {len(prep.multi_rows)}")
    max_z_diff = 0.0
    z_cols = ["z_" + name for name in FEATURE_NAMES]
    seen_std = set()
    for row in std_rows:
        key = (row["repo_id"], row["workflow_path"])
        if key not in multi_index or key in seen_std:
            raise ValueError(f"Unexpected or duplicate standardized feature key: {key}")
        seen_std.add(key)
        idx = multi_index[key]
        for j, col in enumerate(z_cols):
            actual_val = _require_finite(row[col], f"standardized[{key}].{col}")
            ref_val = _require_finite(prep.standardized_matrix[idx, j], f"reference[{key}].{col}")
            diff = abs(actual_val - ref_val)
            if diff > max_z_diff:
                max_z_diff = diff
    if max_z_diff > z_tol:
        raise ValueError(f"Standardized feature drift {max_z_diff:.3e} exceeds {z_tol:.1e}")

    # 3. Exact Silhouette and cross-seed ARI over Spark 2 K x seed grid.
    raw_k_values = [int(k) for k in manifest.get("k_values", [])]
    raw_seeds = [int(s) for s in manifest.get("seeds", [])]
    if not raw_k_values or len(raw_k_values) != len(set(raw_k_values)):
        raise ValueError(f"Expected non-empty unique k_values in manifest, got {raw_k_values}")
    if not raw_seeds or len(raw_seeds) != len(set(raw_seeds)):
        raise ValueError(f"Expected non-empty unique seeds in manifest, got {raw_seeds}")
    if any(k < 2 or k >= len(prep.multi_rows) for k in raw_k_values):
        raise ValueError(f"Invalid k_values {raw_k_values} for {len(prep.multi_rows)} multi-run rows")
    if mode == "full" and (len(raw_k_values) < MIN_FORMAL_K or len(raw_seeds) < MIN_FORMAL_SEEDS):
        raise ValueError(
            f"Formal full clustering requires at least {MIN_FORMAL_K} K values and "
            f"{MIN_FORMAL_SEEDS} seeds; got k_values={raw_k_values}, seeds={raw_seeds}"
        )
    sel_k = int(manifest["selected_k"])
    pri_seed = int(manifest["primary_seed"])
    if sel_k not in raw_k_values or pri_seed not in raw_seeds:
        raise ValueError(f"selected_k={sel_k} or primary_seed={pri_seed} not in evaluated grid")

    grid_rows = grid_tbl.to_pylist()
    if len(grid_rows) != len(prep.multi_rows):
        raise ValueError("Grid assignment row count mismatch")
    grid_by_key = {}
    for row in grid_rows:
        key = (row["repo_id"], row["workflow_path"])
        if key not in multi_index or key in grid_by_key:
            raise ValueError(f"Unexpected or duplicate grid key: {key}")
        grid_by_key[key] = row

    labels_by_k_seed = {}
    wsse_by_k_seed = {
        (int(item["k"]), int(item["seed"])): _require_finite(item.get("wsse"), f"wsse(k={item.get('k')},seed={item.get('seed')})")
        for item in manifest.get("k_grid_summary", [])
    }
    grid_cols = set(grid_tbl.column_names)
    for k in raw_k_values:
        for seed in raw_seeds:
            col = f"k{k}_s{seed}"
            if col not in grid_cols:
                raise ValueError(f"Missing grid assignment column {col!r}")
            if (k, seed) not in wsse_by_k_seed:
                raise ValueError(f"Missing k_grid_summary entry for k={k}, seed={seed}")
            vals = []
            for key in prep.multi_keys:
                raw_lbl = grid_by_key[key][col]
                if raw_lbl is None:
                    raise ValueError(f"Null grid assignment in {col} for {key}")
                lbl = int(raw_lbl)
                if not (0 <= lbl < k):
                    raise ValueError(f"Out-of-range grid label {lbl} in {col} for k={k}")
                vals.append(lbl)
            labels_by_k_seed[(k, seed)] = np.asarray(vals, dtype=np.int32)

    k_selection = evaluate_k_grid(prep.standardized_matrix, labels_by_k_seed, inertias=wsse_by_k_seed)
    sel_grid_row = next((r for r in k_selection["summary_by_k"] if int(r["k"]) == sel_k), None)
    if sel_grid_row is None:
        raise ValueError(f"Missing evaluation summary for selected_k={sel_k}")
    if mode == "full":
        _require_finite(sel_grid_row.get("silhouette_mean"), f"silhouette_mean(k={sel_k})")
        _require_finite(sel_grid_row.get("cross_seed_ari_mean"), f"cross_seed_ari_mean(k={sel_k})")

    k_selection.update({
        "engine": manifest["engine"],
        "spark_version": manifest["spark_version"],
        "application_id": manifest["application_id"],
        "p03_batch_id": manifest.get("p03_batch_id"),
        "selected_k": sel_k,
        "primary_seed": pri_seed,
        "multi_run_workflows": len(prep.multi_rows),
        "single_run_workflows": len(prep.single_rows),
    })

    # Verify canonical distance assignments match raw primary model predictions (ARI == 1.0)
    # and independently recompute nearest/second-nearest centers, distances, margin, and ratio.
    ordered_centers = _validate_canonical_centers(manifest, sel_k)
    canonical_centers_scaled = {cid: ordered_centers[cid] for cid in range(sel_k)}

    for key in single_key_set:
        srow = seen_cluster_keys[key]
        for field in (
            "distance_to_center", "second_nearest_cluster",
            "second_nearest_distance", "boundary_margin", "distance_ratio",
        ):
            if srow.get(field) is not None:
                raise ValueError(f"Single-run workflow {key} must have null {field}, got {srow.get(field)!r}")

    max_dist_diff = 0.0
    max_margin_diff = 0.0
    max_ratio_diff = 0.0
    for idx, key in enumerate(prep.multi_keys):
        crow = seen_cluster_keys[key]
        c1 = int(crow["cluster_id"])
        if crow["second_nearest_cluster"] is None:
            raise ValueError(f"Missing second_nearest_cluster for {key}")
        c2 = int(crow["second_nearest_cluster"])
        if not (0 <= c1 < sel_k) or not (0 <= c2 < sel_k):
            raise ValueError(f"Cluster index out of range for {key}: c1={c1}, c2={c2}, k={sel_k}")
        if sel_k > 1 and c1 == c2:
            raise ValueError(f"second_nearest_cluster equals cluster_id={c1} for {key}")
        d1 = _require_finite(crow["distance_to_center"], f"distance_to_center[{key}]")
        d2 = _require_finite(crow["second_nearest_distance"], f"second_nearest_distance[{key}]")
        margin = _require_finite(crow["boundary_margin"], f"boundary_margin[{key}]")
        ratio = _require_finite(crow["distance_ratio"], f"distance_ratio[{key}]")
        if d1 < 0.0 or d2 < 0.0 or margin < -z_tol or ratio < 0.0:
            raise ValueError(f"Negative distance/margin/ratio for {key}: d1={d1}, d2={d2}, margin={margin}, ratio={ratio}")

        point = prep.standardized_matrix[idx].tolist()
        exp_c1, exp_d1, exp_c2, exp_d2, exp_margin, exp_ratio = nearest_and_second_distances(point, ordered_centers)
        d1_diff = abs(d1 - exp_d1)
        d2_diff = abs(d2 - exp_d2)
        m_diff = abs(margin - exp_margin)
        r_diff = abs(ratio - exp_ratio)
        if d1_diff > z_tol or d2_diff > z_tol or m_diff > z_tol or r_diff > z_tol:
            raise ValueError(
                f"Stored distance metrics mismatch recomputed values for {key}: "
                f"d1=({d1},{exp_d1}), d2=({d2},{exp_d2}), margin=({margin},{exp_margin}), ratio=({ratio},{exp_ratio})"
            )
        if c1 != exp_c1 and abs(_point_distance(point, ordered_centers[c1]) - exp_d1) > z_tol:
            raise ValueError(f"Cluster assignment {c1} != nearest center {exp_c1} for {key}")
        if c2 != exp_c2 and abs(_point_distance(point, ordered_centers[c2]) - exp_d2) > z_tol:
            raise ValueError(f"Second nearest {c2} != recomputed {exp_c2} for {key}")
        max_dist_diff = max(max_dist_diff, d1_diff, d2_diff)
        max_margin_diff = max(max_margin_diff, m_diff)
        max_ratio_diff = max(max_ratio_diff, r_diff)

    canon_labels = np.asarray(
        [int(seen_cluster_keys[k]["cluster_id"]) for k in prep.multi_keys], dtype=np.int32
    )
    raw_primary_labels = labels_by_k_seed[(sel_k, pri_seed)]
    canon_vs_raw_ari = float(adjusted_rand_score(canon_labels, raw_primary_labels))
    if canon_vs_raw_ari < 1.0 - 1e-12:
        raise ValueError(f"Canonical cluster IDs diverge from primary model predictions: ARI={canon_vs_raw_ari}")

    # Build full prototype report from Spark 2 final assignments.
    distances = np.asarray([float(seen_cluster_keys[k]["distance_to_center"]) for k in prep.multi_keys])
    sec_clusters = np.asarray([int(seen_cluster_keys[k]["second_nearest_cluster"]) for k in prep.multi_keys])
    sec_distances = np.asarray([float(seen_cluster_keys[k]["second_nearest_distance"]) for k in prep.multi_keys])
    margins = np.asarray([float(seen_cluster_keys[k]["boundary_margin"]) for k in prep.multi_keys])
    ratios = np.asarray([float(seen_cluster_keys[k]["distance_ratio"]) for k in prep.multi_keys])
    sil_samples = (
        silhouette_samples(prep.standardized_matrix, canon_labels)
        if 2 <= len(set(canon_labels.tolist())) < len(canon_labels)
        else None
    )
    prototypes = build_prototype_report(
        prep,
        canon_labels,
        distances,
        sec_clusters,
        sec_distances,
        margins,
        ratios,
        sil_samples,
        canonical_centers_scaled,
    )
    prototypes["source_application_id"] = manifest["application_id"]
    prototypes["selected_k"] = sel_k
    prototypes["primary_seed"] = pri_seed

    # 4. Optional repeat batch comparison (e.g. 24 vs 17 partitions).
    repeat_report = None
    if repeat_batch is not None:
        if Path(spark_batch).resolve() == Path(repeat_batch).resolve():
            raise ValueError("Repeat batch path must differ from primary Spark batch")
        rep_manifest, rep_clusters_tbl, _, _ = _load_spark_batch(
            repeat_batch, profile_sha256, p03_batch_id
        )
        primary_app = str(manifest.get("application_id") or "").strip()
        repeat_app = str(rep_manifest.get("application_id") or "").strip()
        if not primary_app or not repeat_app or repeat_app == primary_app:
            raise ValueError(
                f"Repeat batch must come from a distinct Spark application_id: {repeat_app!r} vs {primary_app!r}"
            )
        if manifest.get("output_uri") and rep_manifest.get("output_uri") == manifest.get("output_uri"):
            raise ValueError(f"Repeat batch output_uri must differ from primary batch: {rep_manifest.get('output_uri')!r}")
        if (
            int(rep_manifest.get("rows", -1)) != prep.total_rows
            or int(rep_manifest.get("unique_workflows", -1)) != prep.total_rows
            or int(rep_manifest.get("selected_k", -1)) != sel_k
            or int(rep_manifest.get("primary_seed", -1)) != pri_seed
        ):
            raise ValueError("Repeat batch manifest rows, selected_k, or primary_seed differs from primary batch")
        rep_workers = verify_worker_breakdown(rep_clusters_tbl, rep_manifest, rep_manifest.get("mode", "full"))
        rep_rows = rep_clusters_tbl.select(["repo_id", "workflow_path", "cluster_status", "cluster_id"]).to_pylist()
        rep_seen = _validate_cluster_rows(rep_rows, all_key_set, single_key_set, "Repeat batch")
        rep_multi = np.asarray([int(rep_seen[k]["cluster_id"]) for k in prep.multi_keys], dtype=np.int32)
        repeat_ari = float(adjusted_rand_score(canon_labels, rep_multi))
        exact_matches = int(np.sum(canon_labels == rep_multi))
        repeat_report = {
            "application_id": rep_manifest["application_id"],
            "output_uri": rep_manifest.get("output_uri"),
            "partitions": rep_manifest.get("partitions"),
            "worker_rows": rep_workers,
            "ari_vs_primary": repeat_ari,
            "exact_canonical_matches": exact_matches,
            "exact_match_rate": exact_matches / len(prep.multi_keys),
        }

    # 5. Optional local scikit-learn batch cross-engine comparison.
    cross_engine_report = None
    if local_batch is not None:
        local_batch = Path(local_batch)
        loc_manifest = json.loads((local_batch / "manifest.json").read_text(encoding="utf-8"))
        if loc_manifest.get("status") != "success":
            raise ValueError(f"Local sklearn batch status is not success: {loc_manifest.get('status')!r}")
        if loc_manifest.get("p03_profile_sha256") != profile_sha256:
            raise ValueError("Local sklearn batch P03 profile SHA-256 differs")
        if (
            int(loc_manifest.get("rows", -1)) != prep.total_rows
            or int(loc_manifest.get("unique_workflows", -1)) != prep.total_rows
            or int(loc_manifest.get("selected_k", -1)) != sel_k
            or int(loc_manifest.get("primary_seed", -1)) != pri_seed
        ):
            raise ValueError("Local sklearn batch rows, selected_k, or primary_seed differs from primary batch")
        loc_tbl = pq.read_table(local_batch / "workflow_clusters.parquet")
        loc_rows = loc_tbl.select(["repo_id", "workflow_path", "cluster_status", "cluster_id"]).to_pylist()
        loc_seen = _validate_cluster_rows(loc_rows, all_key_set, single_key_set, "Local sklearn batch")
        loc_multi = np.asarray([int(loc_seen[k]["cluster_id"]) for k in prep.multi_keys], dtype=np.int32)
        cross_ari = float(adjusted_rand_score(canon_labels, loc_multi))
        loc_k_sel = json.loads((local_batch / "k_selection.json").read_text(encoding="utf-8"))
        loc_sel_row = next(
            (r for r in loc_k_sel["summary_by_k"] if int(r["k"]) == sel_k), None
        )
        cross_engine_report = {
            "local_batch_id": loc_manifest["batch_id"],
            "selected_k": sel_k,
            "spark2_vs_sklearn_ari": cross_ari,
            "sklearn_silhouette_mean": loc_sel_row["silhouette_mean"] if loc_sel_row else None,
            "sklearn_cross_seed_ari_mean": loc_sel_row["cross_seed_ari_mean"] if loc_sel_row else None,
        }

    sel_row = next(r for r in k_selection["summary_by_k"] if int(r["k"]) == sel_k)
    acceptance = {
        "status": "success",
        "p03_batch_id": p03_batch_id,
        "p03_profile_sha256": profile_sha256,
        "observation_window_utc": prep.observation_window_utc,
        "spark_application_id": manifest["application_id"],
        "spark_version": manifest["spark_version"],
        "spark_master": manifest["master"],
        "output_uri": manifest.get("output_uri"),
        "partitions": manifest.get("partitions"),
        "rows": prep.total_rows,
        "unique_workflows": prep.total_rows,
        "multi_run_workflows": len(prep.multi_rows),
        "single_run_workflows": len(prep.single_rows),
        "key_differences": 0,
        "single_run_set_exact_match": True,
        "max_standardized_feature_diff": float(max_z_diff),
        "max_distance_diff": float(max_dist_diff),
        "max_margin_diff": float(max_margin_diff),
        "max_ratio_diff": float(max_ratio_diff),
        "canonical_vs_raw_primary_ari": canon_vs_raw_ari,
        "selected_k": sel_k,
        "primary_seed": pri_seed,
        "selected_k_silhouette_mean": sel_row["silhouette_mean"],
        "selected_k_cross_seed_ari_mean": sel_row["cross_seed_ari_mean"],
        "selected_k_cross_seed_ari_min": sel_row["cross_seed_ari_min"],
        "canonical_cluster_sizes": manifest["canonical_cluster_sizes"],
        "worker_rows": worker_rows,
        "repeat_run": repeat_report,
        "cross_engine": cross_engine_report,
    }
    return {
        "acceptance": acceptance,
        "k_selection": k_selection,
        "prototypes": prototypes,
    }


def _write_atomic(path, payload):
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as tmp:
        tmp_file = Path(tmp) / path.name
        write_json(tmp_file, payload)
        tmp_file.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile-input", type=Path, required=True)
    parser.add_argument("--spark-batch", type=Path, required=True)
    parser.add_argument("--repeat-batch", type=Path)
    parser.add_argument("--local-batch", type=Path)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()

    result = verify_p04(
        args.profile_input,
        args.spark_batch,
        repeat_batch=args.repeat_batch,
        local_batch=args.local_batch,
    )
    _write_atomic(args.report_dir / "p04_cluster_acceptance.json", result["acceptance"])
    _write_atomic(args.report_dir / "p04_k_selection.json", result["k_selection"])
    _write_atomic(args.report_dir / "p04_prototypes.json", result["prototypes"])
    print(json.dumps({
        "status": result["acceptance"]["status"],
        "rows": result["acceptance"]["rows"],
        "selected_k": result["acceptance"]["selected_k"],
        "max_standardized_feature_diff": result["acceptance"]["max_standardized_feature_diff"],
        "worker_rows": result["acceptance"]["worker_rows"],
    }))


if __name__ == "__main__":
    main()
