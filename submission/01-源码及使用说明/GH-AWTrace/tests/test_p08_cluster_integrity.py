"""P04 business keys can stay correct when exported model distances are damaged."""
from importlib.util import find_spec
import json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.p04.cluster_pipeline import preprocess_profile
from ghawtrace.p04.spec import FEATURE_NAMES, SINGLE_RUN_REASON, nearest_and_second_distances


def write_rows(path, rows):
    pq.write_table(pa.Table.from_pylist(rows), path)


def build_export(root):
    p03 = root / "p03/fixture"
    p03.mkdir(parents=True)
    (p03 / "manifest.json").write_text(json.dumps({"status": "success", "batch_id": p03.name}))
    workflows = [{**{name: float(n) for name in FEATURE_NAMES}, "repo_id": n, "workflow_path": "ci.yml",
                  "run_count": n} for n in (2, 7, 1)]
    write_rows(p03 / "workflow_profile.parquet", workflows)
    profile = preprocess_profile(p03 / "workflow_profile.parquet")
    centers = profile.standardized_matrix.tolist()
    groups, scaled, selected, readback = [], [], [], []
    for (repo, path), point in zip(profile.multi_keys, centers):
        key = {"repo_id": repo, "workflow_path": path}
        c1, d1, c2, d2, margin, ratio = nearest_and_second_distances(point, centers)
        groups.append({**key, "run_count": repo, "cluster_status": "clustered", "single_run_reason": None,
                       "cluster_id": c1, "distance_to_center": d1, "second_nearest_cluster": c2,
                       "second_nearest_distance": d2, "boundary_margin": margin, "distance_ratio": ratio})
        scaled.append({**key, **dict(zip(("z_" + f for f in FEATURE_NAMES), point))})
        selected.append({**key, "k2_s42": 1 - c1})
        readback.append({"cluster_status": "clustered", "cluster_id": c1, "count": 1,
                         "min_distance": d1, "max_distance": d1})
    groups.append({**{k: None for k in groups[0]}, "repo_id": 1, "workflow_path": "ci.yml", "run_count": 1,
                   "cluster_status": "isolated_single_run", "single_run_reason": SINGLE_RUN_REASON, "cluster_id": -1})
    readback.append({"cluster_status": "isolated_single_run", "cluster_id": -1, "count": 1,
                     "min_distance": None, "max_distance": None})
    primary = root / "clusters-full"
    primary.mkdir()
    for name, rows in (("workflow_clusters", groups), ("grid_assignments", selected),
                       ("standardized_features", scaled)):
        (primary / name).mkdir()
        write_rows(primary / name / "part.parquet", rows)
    manifest = {"status": "success", "selected_k": 2, "primary_seed": 42, "primary_prediction_col": "k2_s42",
                "k_values": [2], "seeds": [42], "canonical_cluster_map": {"0": 1, "1": 0},
                "canonical_centers_scaled": dict(zip(("0", "1"), centers)),
                "k_grid_summary": [{"k": 2, "seed": 42, "raw_cluster_sizes": {"0": 1, "1": 1}}]}
    (primary / "manifest.json").write_text(json.dumps(manifest))
    copytree(primary, root / "clusters-repeat")
    (root / "clusters-readback.log").write_text("P04_READBACK " + json.dumps({"cluster_counts": readback}))


@unittest.skipUnless(find_spec("duckdb"), "P08 comparison requires requirements-p08.txt")
class ClusterExportIntegrity(unittest.TestCase):
    def setUp(self):
        import duckdb
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = duckdb.connect()
        self.addCleanup(self.db.close)
        build_export(self.root)

    def check(self):
        from ghawtrace.p08.cluster_integrity import verify_exports
        return verify_exports(self.db, self.root)

    def change(self, phase, table, row_number, field, value):
        path = self.root / phase / table / "part.parquet"
        rows = pq.read_table(path).to_pylist()
        rows[row_number][field] = value
        write_rows(path, rows)

    def test_recompute_both_models_and_bind_hdfs_extrema(self):
        checked = self.check()
        for result in checked.values():
            self.assertEqual((result["scaled_workflows"], result["max_distance_error"]), (2, 0))
        log = self.root / "clusters-readback.log"
        data = json.loads(log.read_text().removeprefix("P04_READBACK "))
        data["cluster_counts"][0]["max_distance"] = 1.0
        log.write_text("P04_READBACK " + json.dumps(data))
        with self.assertRaisesRegex(ValueError, "HDFS readback"):
            self.check()

    def test_equal_keys_and_assignments_cannot_hide_negative_primary_distance(self):
        self.change("clusters-full", "workflow_clusters", 0, "distance_to_center", -12345.0)
        with self.assertRaisesRegex(ValueError, "invalid cluster assignment or distance"):
            self.check()

    def test_plausible_positive_wrong_second_distance_in_repeat(self):
        self.change("clusters-repeat", "workflow_clusters", 0, "second_nearest_distance", 3.0)
        with self.assertRaisesRegex(ValueError, "distances differ from model centers"):
            self.check()

    def test_repeat_standardized_inputs_are_bound_to_the_p03_workflow(self):
        self.change("clusters-repeat", "standardized_features", 0, "z_run_count", -88.0)
        with self.assertRaisesRegex(ValueError, "standardized features differ from P03"):
            self.check()

    def test_swapped_primary_grid_labels_keep_counts_but_break_canonical_assignment(self):
        self.change("clusters-full", "grid_assignments", 0, "k2_s42", 0)
        self.change("clusters-full", "grid_assignments", 1, "k2_s42", 1)
        with self.assertRaisesRegex(ValueError, "primary grid and canonical"):
            self.check()
