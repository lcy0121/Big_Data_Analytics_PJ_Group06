"""Recheck the actual P04 Parquet exports against their own model and P03 input."""
from collections import Counter
import json
import math

from ghawtrace.p04.cluster_pipeline import preprocess_profile
from ghawtrace.p04.spec import (
    CLUSTERED_STATUS, FEATURE_NAMES, SINGLE_RUN_CLUSTER_ID, SINGLE_RUN_REASON, SINGLE_RUN_STATUS,
    nearest_and_second_distances,
)
from ghawtrace.p04.verify_clusters import _validate_canonical_centers
from ghawtrace.p08.verify_replay import batch, load, markers, need, unique, view


KEYS = ("repo_id", "workflow_path")
# Same absolute tolerance as ghawtrace.p04.verify_clusters.verify_p04.
TOLERANCE = 1e-9


def verify_batch(db, folder, profile):
    manifest = load(folder / "manifest.json", True)
    centers = _validate_canonical_centers(manifest, manifest["selected_k"])
    grid = {(int(k), int(seed)): Counter() for k in manifest["k_values"] for seed in manifest["seeds"]}
    need(len(centers) >= 2 and grid, "Missing P04 grid or centers")
    primary = (manifest["selected_k"], manifest["primary_seed"])
    need(primary in grid and manifest["primary_prediction_col"] == "k%d_s%d" % primary, "Invalid P04 primary grid")
    raw_map = {int(k): int(v) for k, v in manifest["canonical_cluster_map"].items()}
    need(set(raw_map) == set(raw_map.values()) == set(range(len(centers))), "Invalid P04 canonical cluster map")
    for table, directory, expected in (("outputs", "workflow_clusters", profile.total_rows),
                                       ("scaled", "standardized_features", len(profile.multi_keys)),
                                       ("assignments", "grid_assignments", len(profile.multi_keys))):
        view(db, table, folder / directory)
        need(unique(db, table, KEYS) == expected, "P04 export lost workflow keys: " + directory)

    expected_z = dict(zip(profile.multi_keys, profile.standardized_matrix))
    counts = {(r["repo_id"], r["workflow_path"]): r["run_count"] for r in profile.single_rows + profile.multi_rows}
    features = ", ".join("s.z_" + name for name in FEATURE_NAMES)
    grid_columns = ", ".join("g.k%d_s%d" % config for config in grid)
    rows = db.execute(f"""
        SELECT c.repo_id, c.workflow_path, c.run_count, c.cluster_status, c.single_run_reason,
               c.cluster_id, c.distance_to_center, c.second_nearest_cluster, c.second_nearest_distance,
               c.boundary_margin, c.distance_ratio, {features}, {grid_columns}
        FROM outputs c LEFT JOIN scaled s USING (repo_id,workflow_path)
        LEFT JOIN assignments g USING (repo_id,workflow_path)
    """).fetchall()
    max_z = max_distance = 0.0
    for repo, path, count, status, reason, c1, d1, c2, d2, margin, ratio, *values in rows:
        key = (repo, path)
        need(key in counts and count == counts[key], f"P04 population differs from P03: {key}")
        if count == 1:
            need((status, reason, c1) == (SINGLE_RUN_STATUS, SINGLE_RUN_REASON, SINGLE_RUN_CLUSTER_ID)
                 and all(v is None for v in (d1, c2, d2, margin, ratio, *values)),
                 f"P04 single-run workflow has distances, grid assignments or scaled values: {key}")
            continue
        point, predictions = values[:len(FEATURE_NAMES)], values[len(FEATURE_NAMES):]
        need(all(v is not None and math.isfinite(v) for v in point), f"P04 invalid standardized row: {key}")
        z_error = max(abs(a-b) for a, b in zip(point, expected_z[key]))
        need(z_error <= TOLERANCE, f"P04 standardized features differ from P03: {key}")
        max_z = max(max_z, z_error)
        first, expected_d1, second, expected_d2, expected_margin, expected_ratio = nearest_and_second_distances(point, centers)
        distances = (d1, d2, margin, ratio)
        need(status == CLUSTERED_STATUS and reason is None and (c1, c2) == (first, second)
             and all(v is not None and math.isfinite(v) and v >= 0 for v in distances),
             f"P04 invalid cluster assignment or distance: {key}")
        differences = [abs(a-b) for a, b in zip(distances, (expected_d1, expected_d2, expected_margin, expected_ratio))]
        need(max(differences) <= TOLERANCE, f"P04 distances differ from model centers: {key}")
        max_distance = max(max_distance, *differences)
        for config, label in zip(grid, predictions):
            need(label is not None and 0 <= label < config[0], f"P04 invalid grid assignment {config}: {key}")
            grid[config][label] += 1
            if config == primary:
                need(raw_map[label] == c1, f"P04 primary grid and canonical assignment differ: {key}")

    summaries = manifest["k_grid_summary"]
    reported = {(s["k"], s["seed"]): {int(k): v for k, v in s["raw_cluster_sizes"].items()} for s in summaries}
    need(len(reported) == len(summaries) and reported == grid, "P04 grid sizes differ from producing manifest")
    return {"workflows": len(rows), "scaled_workflows": len(expected_z), "grid_columns": len(grid),
            "max_standardized_error": max_z, "max_distance_error": max_distance}


def verify_exports(db, root):
    profile = preprocess_profile(batch(root / "p03")[0] / "workflow_profile.parquet")
    results = {}
    for name in ("clusters-full", "clusters-repeat"):
        results[name] = verify_batch(db, root / name, profile)
        if name == "clusters-full":
            lines = markers(root / "clusters-readback.log", "P04_READBACK ")
            need(len(lines) == 1, "Missing or duplicate P04 HDFS readback")
            saved = json.loads(lines[0])["cluster_counts"]
            expected = sorted((r["cluster_status"], r["cluster_id"], r["count"], r["min_distance"], r["max_distance"])
                              for r in saved)
            actual = db.execute("""SELECT cluster_status, cluster_id, count(*), min(distance_to_center),
                                   max(distance_to_center) FROM outputs GROUP BY 1,2 ORDER BY 1,2""").fetchall()
            need(actual == expected, "P04 cluster distances differ from Spark HDFS readback")
    return results
