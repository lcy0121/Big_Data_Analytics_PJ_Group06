"""Local Python 3 P04 clustering pipeline (PyArrow + NumPy + scikit-learn)."""
import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import timezone
import hashlib
import json
import math
from pathlib import Path
import shutil
import uuid

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sklearn.cluster import KMeans
from sklearn.metrics import adjusted_rand_score, silhouette_samples, silhouette_score

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p04.spec import (
    CLUSTERED_STATUS,
    DEFAULT_K_VALUES,
    DEFAULT_MAX_ITER,
    DEFAULT_PRIMARY_SEED,
    DEFAULT_SEEDS,
    DEFAULT_SELECTED_K,
    DEFAULT_TOL,
    FEATURE_NAMES,
    FEATURE_SPEC,
    INTERPRETATION_COLUMNS,
    SINGLE_RUN_CLUSTER_ID,
    SINGLE_RUN_REASON,
    SINGLE_RUN_STATUS,
    VERSION,
    canonical_cluster_permutation,
    exact_median,
    infer_prototype_label,
    nearest_and_second_distances,
    transform_value,
    unscale_center,
)


LOCAL_OUTPUT_FILES = ("workflow_clusters.parquet", "k_selection.json", "prototypes.json")
LOCAL_FORMAT_VERSION = 2


@dataclass(frozen=True)
class PreprocessedData:
    total_rows: int
    single_rows: list
    multi_rows: list
    multi_keys: list
    raw_matrix: np.ndarray
    transformed_matrix: np.ndarray
    standardized_matrix: np.ndarray
    imputation_medians: dict
    missing_counts: dict
    scaler_mean: dict
    scaler_std: dict
    observation_window_utc: str | None = None


def resolve_profile_path(path):
    path = Path(path)
    if path.is_dir():
        candidate = path / "workflow_profile.parquet"
        if candidate.is_file():
            return candidate, path / "manifest.json"
        raise ValueError(f"Expected workflow_profile.parquet inside {path}")
    if path.is_file():
        manifest = path.parent / "manifest.json"
        return path, manifest if manifest.is_file() else None
    raise ValueError(f"Profile path does not exist: {path}")


def _extract_observation_window(table):
    """Derive UTC date range string from first_seen_utc / last_seen_utc if present."""
    if "first_seen_utc" not in table.column_names or "last_seen_utc" not in table.column_names:
        return None
    min_ts = pc.min(table["first_seen_utc"]).as_py()
    max_ts = pc.max(table["last_seen_utc"]).as_py()
    if min_ts is None or max_ts is None:
        return None
    start_dt = min_ts.astimezone(timezone.utc) if getattr(min_ts, "tzinfo", None) else min_ts
    end_dt = max_ts.astimezone(timezone.utc) if getattr(max_ts, "tzinfo", None) else max_ts
    return f"{start_dt.date().isoformat()} to {end_dt.date().isoformat()} UTC"


def preprocess_profile(profile_path):
    """Load workflow_profile Parquet and produce exact median-imputed, ddof=1 scaled matrix."""
    table = pq.read_table(profile_path)
    observation_window_utc = _extract_observation_window(table)
    needed = ["repo_id", "workflow_path", "run_count"] + [
        c for c in INTERPRETATION_COLUMNS if c not in ("run_count",) and c in table.column_names
    ]
    missing_req = [c for c in ("repo_id", "workflow_path", "run_count", *FEATURE_NAMES) if c not in table.column_names]
    if missing_req:
        raise ValueError(f"Missing required columns in {profile_path}: {missing_req}")

    rows = table.select(list(dict.fromkeys(needed))).to_pylist()
    seen_keys = set()
    single_rows = []
    multi_rows = []
    for row in rows:
        key = (row["repo_id"], row["workflow_path"])
        if key[0] is None or key[1] is None:
            raise ValueError(f"Null key encountered in {profile_path}: {key}")
        if key in seen_keys:
            raise ValueError(f"Duplicate workflow key in {profile_path}: {key}")
        seen_keys.add(key)
        rc = int(row["run_count"])
        if rc < 1:
            raise ValueError(f"Invalid run_count={rc} for {key}")
        if rc == 1:
            single_rows.append(row)
        else:
            multi_rows.append(row)

    n_multi = len(multi_rows)
    n_feat = len(FEATURE_SPEC)
    raw_mat = np.full((n_multi, n_feat), np.nan, dtype=np.float64)
    tfm_mat = np.full((n_multi, n_feat), np.nan, dtype=np.float64)
    imp_medians = {}
    missing_counts = {}

    for j, (name, tfm) in enumerate(FEATURE_SPEC):
        valid_tfm = []
        miss = 0
        for i, row in enumerate(multi_rows):
            raw_v = row.get(name)
            if raw_v is not None:
                fv = float(raw_v)
                if not (math.isnan(fv) or math.isinf(fv)):
                    raw_mat[i, j] = fv
            tv = transform_value(raw_v, tfm)
            if tv is None:
                miss += 1
            else:
                tfm_mat[i, j] = tv
                valid_tfm.append(tv)
        med = exact_median(valid_tfm)
        if med is None:
            med = 0.0
        imp_medians[name] = float(med)
        missing_counts[name] = int(miss)
        if miss:
            mask = np.isnan(tfm_mat[:, j])
            tfm_mat[mask, j] = float(med)

    means = np.mean(tfm_mat, axis=0) if n_multi > 0 else np.zeros(n_feat, dtype=np.float64)
    stds = np.std(tfm_mat, axis=0, ddof=1) if n_multi > 1 else np.zeros(n_feat, dtype=np.float64)
    z_mat = np.zeros_like(tfm_mat)
    for j in range(n_feat):
        if stds[j] > 0.0:
            z_mat[:, j] = (tfm_mat[:, j] - means[j]) / stds[j]
        else:
            z_mat[:, j] = 0.0

    return PreprocessedData(
        total_rows=len(rows),
        single_rows=single_rows,
        multi_rows=multi_rows,
        multi_keys=[(r["repo_id"], r["workflow_path"]) for r in multi_rows],
        raw_matrix=raw_mat,
        transformed_matrix=tfm_mat,
        standardized_matrix=z_mat,
        imputation_medians=imp_medians,
        missing_counts=missing_counts,
        scaler_mean={name: float(means[i]) for i, (name, _) in enumerate(FEATURE_SPEC)},
        scaler_std={name: float(stds[i]) for i, (name, _) in enumerate(FEATURE_SPEC)},
        observation_window_utc=observation_window_utc,
    )


def evaluate_k_grid(z_matrix, labels_by_k_seed, inertias=None):
    """Compute exact Silhouette, cluster size distribution, and cross-seed ARI per K."""
    inertias = inertias or {}
    by_k = {}
    for (k, seed), labels in sorted(labels_by_k_seed.items()):
        arr = np.asarray(labels, dtype=np.int32)
        unique_cnt = len(np.unique(arr))
        sil = float(silhouette_score(z_matrix, arr)) if 2 <= unique_cnt < len(arr) else None
        counts = Counter(int(x) for x in arr)
        sizes = [int(counts.get(c, 0)) for c in range(k)]
        non_empty = [s for s in sizes if s > 0]
        total = len(arr)
        probs = [s / total for s in non_empty] if total else []
        size_entropy = float(-sum(p * math.log(p, 2) for p in probs)) if probs else 0.0
        by_k.setdefault(int(k), {})[int(seed)] = {
            "k": int(k),
            "seed": int(seed),
            "silhouette": sil,
            "inertia": inertias.get((k, seed)),
            "cluster_sizes_sorted": sorted(sizes, reverse=True),
            "min_cluster_size": min(sizes) if sizes else 0,
            "max_cluster_share": (max(sizes) / total) if total and sizes else 0.0,
            "size_entropy_bits": size_entropy,
            "labels": arr,
        }

    runs = []
    summary_by_k = []
    for k, seed_map in sorted(by_k.items()):
        seeds = sorted(seed_map)
        pairwise_ari = []
        for i in range(len(seeds)):
            for j in range(i + 1, len(seeds)):
                ari = float(adjusted_rand_score(seed_map[seeds[i]]["labels"], seed_map[seeds[j]]["labels"]))
                pairwise_ari.append({"seed_a": seeds[i], "seed_b": seeds[j], "ari": ari})
        sils = [seed_map[s]["silhouette"] for s in seeds if seed_map[s]["silhouette"] is not None]
        wsse_vals = [seed_map[s]["inertia"] for s in seeds if seed_map[s]["inertia"] is not None]
        ari_vals = [p["ari"] for p in pairwise_ari]
        for s in seeds:
            item = dict(seed_map[s])
            item.pop("labels", None)
            runs.append(item)
        summary_by_k.append({
            "k": int(k),
            "seeds": seeds,
            "silhouette_mean": float(np.mean(sils)) if sils else None,
            "silhouette_min": float(np.min(sils)) if sils else None,
            "silhouette_max": float(np.max(sils)) if sils else None,
            "cross_seed_ari_mean": float(np.mean(ari_vals)) if ari_vals else None,
            "cross_seed_ari_min": float(np.min(ari_vals)) if ari_vals else None,
            "pairwise_ari": pairwise_ari,
            "inertia_mean": float(np.mean(wsse_vals)) if wsse_vals else None,
            "min_cluster_size_across_seeds": min(seed_map[s]["min_cluster_size"] for s in seeds),
            "max_cluster_share_across_seeds": max(seed_map[s]["max_cluster_share"] for s in seeds),
        })
    return {"runs": runs, "summary_by_k": summary_by_k}


def _summarize_raw_columns(rows):
    summary = {}
    for col in INTERPRETATION_COLUMNS:
        vals = []
        for r in rows:
            v = r.get(col)
            if v is not None:
                fv = float(v)
                if not (math.isnan(fv) or math.isinf(fv)):
                    vals.append(fv)
        if vals:
            arr = np.asarray(vals, dtype=np.float64)
            summary[col] = {
                "non_null": int(len(arr)),
                "median": float(np.median(arr)),
                "mean": float(np.mean(arr)),
                "p25": float(np.percentile(arr, 25)),
                "p75": float(np.percentile(arr, 75)),
                "p90": float(np.percentile(arr, 90)),
            }
        else:
            summary[col] = {
                "non_null": 0, "median": None, "mean": None,
                "p25": None, "p75": None, "p90": None,
            }
    return summary


def _row_brief(row, extra=None):
    cols = (
        "repo_id", "workflow_path", "run_count", "observation_span_days",
        "active_day_rate", "interval_median_seconds", "elapsed_median_seconds",
        "failure_rate", "skipped_rate", "hour_entropy_bits", "night_share_utc",
        "schedule_share", "webhook_share",
    )
    out = {}
    for c in cols:
        if c in row:
            v = row[c]
            if c in ("repo_id", "run_count", "observation_span_days") and v is not None:
                out[c] = int(v)
            elif isinstance(v, float):
                out[c] = None if math.isnan(v) else float(v)
            else:
                out[c] = v
    if extra:
        out.update(extra)
    return out


def build_prototype_report(
    preprocessed,
    labels,
    distances,
    second_clusters,
    second_distances,
    margins,
    ratios,
    sil_samples,
    canonical_centers_scaled,
    top_representatives=3,
    top_boundaries=5,
):
    """Build raw-unit prototype profiles, representative workflows, and boundary cases."""
    total = preprocessed.total_rows
    n_multi = len(preprocessed.multi_rows)
    means = [preprocessed.scaler_mean[n] for n in FEATURE_NAMES]
    stds = [preprocessed.scaler_std[n] for n in FEATURE_NAMES]

    clusters_out = []
    for cid in sorted(set(int(x) for x in labels)):
        idx_list = [i for i, lbl in enumerate(labels) if int(lbl) == cid]
        rows = [preprocessed.multi_rows[i] for i in idx_list]
        raw_stats = _summarize_raw_columns(rows)
        meds = {col: raw_stats[col]["median"] for col in INTERPRETATION_COLUMNS}
        slug, zh_name, rationale = infer_prototype_label(
            meds, cid, observation_window=preprocessed.observation_window_utc
        )
        rep_indices = sorted(
            idx_list,
            key=lambda i: (float(distances[i]), int(preprocessed.multi_rows[i]["repo_id"]),
                           preprocessed.multi_rows[i]["workflow_path"]),
        )[:top_representatives]
        reps = [
            _row_brief(
                preprocessed.multi_rows[i],
                {
                    "distance_to_center": float(distances[i]),
                    "silhouette_sample": float(sil_samples[i]) if sil_samples is not None else None,
                },
            )
            for i in rep_indices
        ]
        center_orig = unscale_center(canonical_centers_scaled[cid], means, stds, FEATURE_SPEC)
        clusters_out.append({
            "cluster_id": int(cid),
            "cluster_status": CLUSTERED_STATUS,
            "prototype_slug": slug,
            "prototype_name_zh": zh_name,
            "rationale": rationale,
            "count": len(rows),
            "share_of_total": len(rows) / total if total else 0.0,
            "share_of_clustered": len(rows) / n_multi if n_multi else 0.0,
            "center_original_units": center_orig,
            "raw_stats": raw_stats,
            "representative_workflows": reps,
        })

    # Isolated single-run group.
    single_rows = preprocessed.single_rows
    single_stats = _summarize_raw_columns(single_rows)
    s_slug, s_zh, s_rat = infer_prototype_label(
        {}, SINGLE_RUN_CLUSTER_ID, observation_window=preprocessed.observation_window_utc
    )
    single_reps = [
        _row_brief(r, {"cluster_status": SINGLE_RUN_STATUS, "single_run_reason": SINGLE_RUN_REASON})
        for r in sorted(single_rows, key=lambda r: (int(r["repo_id"]), r["workflow_path"]))[:top_representatives]
    ]
    isolated_group = {
        "cluster_id": SINGLE_RUN_CLUSTER_ID,
        "cluster_status": SINGLE_RUN_STATUS,
        "single_run_reason": SINGLE_RUN_REASON,
        "prototype_slug": s_slug,
        "prototype_name_zh": s_zh,
        "rationale": s_rat,
        "count": len(single_rows),
        "share_of_total": len(single_rows) / total if total else 0.0,
        "raw_stats": single_stats,
        "representative_workflows": single_reps,
    }

    # Boundary samples: smallest margin and lowest |silhouette_sample| among multi-run workflows.
    boundary_candidates = sorted(
        range(n_multi),
        key=lambda i: (
            abs(float(sil_samples[i])) if sil_samples is not None else float(margins[i]),
            float(margins[i]),
            int(preprocessed.multi_rows[i]["repo_id"]),
            preprocessed.multi_rows[i]["workflow_path"],
        ),
    )[:top_boundaries]
    boundaries = [
        _row_brief(
            preprocessed.multi_rows[i],
            {
                "assigned_cluster_id": int(labels[i]),
                "second_nearest_cluster": int(second_clusters[i]),
                "distance_to_center": float(distances[i]),
                "second_nearest_distance": float(second_distances[i]),
                "boundary_margin": float(margins[i]),
                "distance_ratio": float(ratios[i]),
                "silhouette_sample": float(sil_samples[i]) if sil_samples is not None else None,
            },
        )
        for i in boundary_candidates
    ]

    return {
        "observation_window_utc": preprocessed.observation_window_utc,
        "total_workflows": total,
        "clustered_workflows": n_multi,
        "isolated_single_run_workflows": len(single_rows),
        "clusters": clusters_out,
        "isolated_single_run_group": isolated_group,
        "boundary_examples": boundaries,
    }


def _load_verified_local_batch(batch_dir, expected_batch_id):
    """Return verified manifest for an existing local batch, or raise on partial/corrupt dir."""
    if not batch_dir.exists():
        return None
    try:
        manifest = json.loads((batch_dir / "manifest.json").read_text(encoding="utf-8"))
        outputs = manifest["outputs"]
        expected = set(LOCAL_OUTPUT_FILES)
        if (
            manifest.get("status") == "success"
            and manifest.get("local_format_version") == LOCAL_FORMAT_VERSION
            and manifest.get("batch_id") == expected_batch_id
            and set(outputs) == expected
            and all(
                (batch_dir / name).is_file()
                and (batch_dir / name).stat().st_size == int(outputs[name]["bytes"])
                for name in expected
            )
        ):
            return manifest
    except (OSError, ValueError, TypeError, KeyError):
        pass
    raise ValueError(f"Output already exists without a valid completed batch: {batch_dir}")


def run_local_pipeline(
    profile_input,
    output_root,
    k_values=DEFAULT_K_VALUES,
    seeds=DEFAULT_SEEDS,
    selected_k=DEFAULT_SELECTED_K,
    primary_seed=DEFAULT_PRIMARY_SEED,
    mode="full",
):
    """Run local Python 3 + scikit-learn P04 pipeline and publish an immutable batch."""
    profile_path, p03_manifest_path = resolve_profile_path(profile_input)
    p03_manifest = json.loads(p03_manifest_path.read_text(encoding="utf-8")) if p03_manifest_path else None
    profile_sha256 = sha256_file(profile_path)

    prep = preprocess_profile(profile_path)
    n_multi = len(prep.multi_rows)
    if n_multi < 2:
        raise ValueError(f"Need at least 2 multi-run workflows to cluster, got {n_multi}")

    feasible_ks = [int(k) for k in k_values if 2 <= int(k) < n_multi]
    if not feasible_ks:
        feasible_ks = [min(2, n_multi)]
    eff_k = int(selected_k) if int(selected_k) in feasible_ks else feasible_ks[min(len(feasible_ks) - 1, 0)]
    seeds = [int(s) for s in seeds]
    eff_seed = int(primary_seed) if int(primary_seed) in seeds else seeds[0]

    labels_by_k_seed = {}
    inertias = {}
    primary_centers = None
    primary_raw_labels = None
    for k in feasible_ks:
        for seed in seeds:
            km = KMeans(
                n_clusters=k,
                random_state=seed,
                init="k-means++",
                n_init=10,
                max_iter=DEFAULT_MAX_ITER,
                tol=DEFAULT_TOL,
            )
            lbl = km.fit_predict(prep.standardized_matrix)
            labels_by_k_seed[(k, seed)] = lbl
            inertias[(k, seed)] = float(km.inertia_)
            if k == eff_k and seed == eff_seed:
                primary_centers = [c.tolist() for c in km.cluster_centers_]
                primary_raw_labels = lbl

    grid_eval = evaluate_k_grid(prep.standardized_matrix, labels_by_k_seed, inertias=inertias)
    raw_counts = Counter(int(x) for x in primary_raw_labels)
    raw_to_canonical = canonical_cluster_permutation(raw_counts, primary_centers)
    canonical_centers = [None] * eff_k
    for raw_id, can_id in raw_to_canonical.items():
        canonical_centers[can_id] = primary_centers[raw_id]

    canon_labels = np.empty(n_multi, dtype=np.int32)
    distances = np.empty(n_multi, dtype=np.float64)
    second_clusters = np.empty(n_multi, dtype=np.int32)
    second_distances = np.empty(n_multi, dtype=np.float64)
    margins = np.empty(n_multi, dtype=np.float64)
    ratios = np.empty(n_multi, dtype=np.float64)

    for i in range(n_multi):
        c1, d1, c2, d2, margin, ratio = nearest_and_second_distances(
            prep.standardized_matrix[i].tolist(), canonical_centers
        )
        canon_labels[i] = c1
        distances[i] = d1
        second_clusters[i] = c2
        second_distances[i] = d2
        margins[i] = margin
        ratios[i] = ratio

    sil_samples = (
        silhouette_samples(prep.standardized_matrix, canon_labels)
        if 2 <= len(set(canon_labels.tolist())) < n_multi
        else None
    )

    prototypes = build_prototype_report(
        prep,
        canon_labels,
        distances,
        second_clusters,
        second_distances,
        margins,
        ratios,
        sil_samples,
        canonical_centers,
    )

    # Build full workflow_clusters Parquet table (row count strictly conserved).
    records = []
    for i, row in enumerate(prep.multi_rows):
        records.append({
            "repo_id": int(row["repo_id"]),
            "workflow_path": row["workflow_path"],
            "run_count": int(row["run_count"]),
            "cluster_status": CLUSTERED_STATUS,
            "single_run_reason": None,
            "cluster_id": int(canon_labels[i]),
            "distance_to_center": float(distances[i]),
            "second_nearest_cluster": int(second_clusters[i]),
            "second_nearest_distance": float(second_distances[i]),
            "boundary_margin": float(margins[i]),
            "distance_ratio": float(ratios[i]),
            "silhouette_sample": float(sil_samples[i]) if sil_samples is not None else None,
        })
    for row in prep.single_rows:
        records.append({
            "repo_id": int(row["repo_id"]),
            "workflow_path": row["workflow_path"],
            "run_count": int(row["run_count"]),
            "cluster_status": SINGLE_RUN_STATUS,
            "single_run_reason": SINGLE_RUN_REASON,
            "cluster_id": SINGLE_RUN_CLUSTER_ID,
            "distance_to_center": None,
            "second_nearest_cluster": None,
            "second_nearest_distance": None,
            "boundary_margin": None,
            "distance_ratio": None,
            "silhouette_sample": None,
        })

    schema = pa.schema([
        ("repo_id", pa.int64()),
        ("workflow_path", pa.string()),
        ("run_count", pa.int64()),
        ("cluster_status", pa.string()),
        ("single_run_reason", pa.string()),
        ("cluster_id", pa.int32()),
        ("distance_to_center", pa.float64()),
        ("second_nearest_cluster", pa.int32()),
        ("second_nearest_distance", pa.float64()),
        ("boundary_margin", pa.float64()),
        ("distance_ratio", pa.float64()),
        ("silhouette_sample", pa.float64()),
    ])
    out_table = pa.Table.from_pylist(records, schema=schema)

    spec_digest = hashlib.sha256(
        json.dumps(
            {
                "version": VERSION,
                "local_format_version": LOCAL_FORMAT_VERSION,
                "mode": mode,
                "profile_sha256": profile_sha256,
                "k_values": feasible_ks,
                "seeds": seeds,
                "selected_k": eff_k,
                "primary_seed": eff_seed,
            },
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()[:12]

    output_root = Path(output_root)
    output_root.mkdir(parents=True, exist_ok=True)
    batch_id = f"p04-local-{spec_digest}"
    batch_dir = output_root / batch_id
    existing_manifest = _load_verified_local_batch(batch_dir, batch_id)
    if existing_manifest is not None:
        return {"batch_dir": str(batch_dir), "reused": True, "manifest": existing_manifest}

    staging = output_root / f".staging-{batch_id}-{uuid.uuid4().hex[:8]}"
    staging.mkdir(parents=True, exist_ok=False)
    try:
        pq.write_table(out_table, staging / "workflow_clusters.parquet", compression="snappy")
        k_selection_payload = {
            "engine": "scikit-learn",
            "mode": mode,
            "requested_k_values": [int(k) for k in k_values],
            "evaluated_k_values": feasible_ks,
            "seeds": seeds,
            "selected_k": eff_k,
            "primary_seed": eff_seed,
            **grid_eval,
        }
        write_json(staging / "k_selection.json", k_selection_payload)
        write_json(staging / "prototypes.json", prototypes)

        outputs = {
            name: {"bytes": (staging / name).stat().st_size}
            for name in LOCAL_OUTPUT_FILES
        }
        outputs["workflow_clusters.parquet"]["rows"] = int(len(out_table))

        manifest = {
            "status": "success",
            "version": VERSION,
            "local_format_version": LOCAL_FORMAT_VERSION,
            "engine": "scikit-learn",
            "mode": mode,
            "batch_id": batch_id,
            "p03_batch_id": p03_manifest["batch_id"] if p03_manifest else None,
            "p03_profile_sha256": profile_sha256,
            "observation_window_utc": prep.observation_window_utc,
            "rows": prep.total_rows,
            "unique_workflows": prep.total_rows,
            "multi_run_workflows": n_multi,
            "single_run_workflows": len(prep.single_rows),
            "single_run_cluster_id": SINGLE_RUN_CLUSTER_ID,
            "single_run_status": SINGLE_RUN_STATUS,
            "single_run_reason": SINGLE_RUN_REASON,
            "requested_k_values": [int(k) for k in k_values],
            "evaluated_k_values": feasible_ks,
            "seeds": seeds,
            "selected_k": eff_k,
            "primary_seed": eff_seed,
            "feature_spec": [{"name": n, "transform": t} for n, t in FEATURE_SPEC],
            "imputation_medians": prep.imputation_medians,
            "missing_counts": prep.missing_counts,
            "scaler": {
                "with_mean": True,
                "with_std": True,
                "std_ddof": 1,
                "mean": prep.scaler_mean,
                "std": prep.scaler_std,
            },
            "canonical_cluster_sizes": {
                str(c["cluster_id"]): c["count"] for c in prototypes["clusters"]
            },
            "outputs": outputs,
        }
        write_json(staging / "manifest.json", manifest)
        try:
            staging.rename(batch_dir)
            reused = False
        except OSError:
            verified_manifest = _load_verified_local_batch(batch_dir, batch_id)
            if verified_manifest is not None:
                reused = True
                manifest = verified_manifest
            else:
                raise
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)

    return {"batch_dir": str(batch_dir), "reused": reused, "manifest": manifest}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile-input", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--k-values", default=",".join(str(k) for k in DEFAULT_K_VALUES))
    parser.add_argument("--seeds", default=",".join(str(s) for s in DEFAULT_SEEDS))
    parser.add_argument("--selected-k", type=int, default=DEFAULT_SELECTED_K)
    parser.add_argument("--primary-seed", type=int, default=DEFAULT_PRIMARY_SEED)
    parser.add_argument("--mode", choices=("full", "sample"), default="full")
    args = parser.parse_args()
    k_values = [int(x) for x in args.k_values.split(",") if x.strip()]
    seeds = [int(x) for x in args.seeds.split(",") if x.strip()]
    result = run_local_pipeline(
        args.profile_input,
        args.output_root,
        k_values=k_values,
        seeds=seeds,
        selected_k=args.selected_k,
        primary_seed=args.primary_seed,
        mode=args.mode,
    )
    print(json.dumps({
        "batch_dir": result["batch_dir"],
        "reused": result["reused"],
        "rows": result["manifest"]["rows"],
        "selected_k": result["manifest"]["selected_k"],
    }))


if __name__ == "__main__":
    main()
