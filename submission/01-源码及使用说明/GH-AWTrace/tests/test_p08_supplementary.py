import copy
import json
from pathlib import Path
import unittest

from ghawtrace.p08.read_scores import CLOCKS, check_observed, compare


ROOT = Path(__file__).resolve().parents[1]


def saved(path):
    return json.loads((ROOT / "reports" / path).read_text())


class SupplementalEvidenceTests(unittest.TestCase):
    def test_readback_preserves_utc_types_and_worker_status_reason_contributions(self):
        readback = saved("p05/p05_t01_hdfs_readback.json")
        accepted = saved("p05/p05_t01_cluster_acceptance.json")
        counts = accepted["full"]
        uri = readback["hdfs_batch"]
        token = accepted["p02_batch"]
        manifest = dict(counts, status="success", mode="full", p02_batch=token, output_uri=uri,
                        time_type="timestamp", timezone="UTC", key_differences=0, rows=counts["rows"],
                        unique_runs=counts["rows"])
        observed = readback["observed"]
        groups = counts["breakdown"]
        workers = check_observed(manifest, token, uri, readback["types"], observed, groups)
        self.assertEqual(workers, accepted["cluster_handoff"]["batches"]["full"]["worker_rows"])
        swapped = copy.deepcopy(groups)
        swapped[0]["worker"], swapped[-1]["worker"] = swapped[-1]["worker"], swapped[0]["worker"]
        with self.assertRaisesRegex(ValueError, "Worker/status/reason"):
            check_observed(manifest, token, uri, readback["types"], observed, swapped)
        with self.assertRaisesRegex(ValueError, "timestamps"):
            check_observed(manifest, token, uri, dict.fromkeys(CLOCKS, "bigint"), observed, groups)
        with self.assertRaisesRegex(ValueError, "P02"):
            check_observed(manifest, "unrelated-batch", uri, readback["types"], observed, groups)

    def test_matched_partition_reports_and_rejection_cases(self):
        clean = saved("p02/p02_t03_run1_report.json")
        parts = [saved("p02/p02_t05_p%s_report.json" % n) for n in (24,200)]
        scores = {"status":"success","p02_batch":clean["batch_token"],"observed":{"rows":clean["retained_rows"]},
                  "input_clean_uri":clean["clean_path"].rsplit("/",1)[0]}
        result = compare(clean, parts, scores)
        self.assertEqual(result["p02_output_verification"]["output_rows"], 10302)
        for field, bad in (("application_id", parts[0]["application_id"]), ("evidence_complete", False),
                           ("input_path", "hdfs:///unrelated/runs_clean")):
            with self.assertRaises(ValueError):
                compare(clean,[parts[0],dict(parts[1], **{field:bad})],scores)
        wrong = copy.deepcopy(parts)
        wrong[1]["output_verification"]["output_content_sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError,"fingerprints"):
            compare(clean,wrong,scores)
