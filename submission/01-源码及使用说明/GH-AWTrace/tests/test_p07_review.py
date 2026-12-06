from datetime import datetime, timezone
import json
from zipfile import ZipFile
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p07 import blind_handoff, review
from ghawtrace.p07.cohort import digest as model_digest
from ghawtrace.p07.model import STRUCTURED, rank_candidates
from ghawtrace.p07.pipeline import ABLATION_SCHEMA


def parquet(folder, name, rows, schema=None):
    file = folder / name
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), file)
    return {"sha256": sha256_file(file), "rows": len(rows), "bytes": file.stat().st_size}


def commit_manifest(folder, data):
    data["batch_id"] = "p07-" + model_digest([data[k] for k in ("inputs", "config", "environment", "code_sha256")])
    write_json(folder / "manifest.json", data)


def fixture(folder, paired=True, mode="sample", source_kind="fixture", gain=True, evidence=True,
            missing_runs=(), label="provider"):
    batch, p06 = folder / "scores", folder / "p06"
    batch.mkdir()
    p06.mkdir()
    ids = [10, 20, 30, 40, 50, 60]
    order = [40, 50, 10, 20, 30, 60] if gain else ids
    rank_rows = []
    for split, runs in (("train", [70, 80]), ("validation", [90]), ("evaluation", ids)):
        for i, run in enumerate(runs, 1):
            j = order.index(run) + 1 if split == "evaluation" else i
            rank_rows.append({"run_id": run, "repo_id": 12, "workflow_path": "workflow.yml",
                              "score_at_utc": datetime(2026, {"train": 7, "validation": 8, "evaluation": 9}[split],
                                                       1, tzinfo=timezone.utc), "split": split,
                              "structured_rank": i, "structured_score": 1.0 / i,
                              "joint_rank": j if paired else None, "joint_score": 1.0 / j if paired else None})
    ledger, signals = [], []
    groups = {"provider": ["fp_provider"]}
    for i, r in enumerate(rank_rows):
        t = r["score_at_utc"]
        item = {k: r[k] for k in ("run_id","repo_id","workflow_path","score_at_utc","split")}
        item.update(created_at_utc=t, cutoff_utc=t, archive_count=1, exclusion=None, structured_exclusion=None)
        item.update({k: i % 4 for k in STRUCTURED})
        if paired:
            item.update(parsed_attempts=1, eligible_lines=2, p06_exclusion=None,
                        fingerprint_available_at_utc=t, fp_provider=i % 3)
            signals.append({"run_id": r["run_id"], "repo_id": 12, "archive_count": 1,
                            "parsed_attempts": 1, "eligible_lines": 2, "available_at_utc": t, "fp_provider": i%3})
        ledger.append(item)
    outputs = {}
    provenance = {"p01_batch": "toy-index", "p02_batch": "toy-clean", "p01_inputs": {"attempt_index.parquet": "toy"},
                  "coverage_totals": {"total_runs": 9, "covered_runs": 9}}
    fingerprint_input = None
    ablated = []
    models = {"structured": {"training_rows": 2}}
    if paired:
        models["joint"] = {"training_rows": 2}
        ablated = [{"run_id": run, "repo_id": 12, "split": "evaluation", "feature_group": "provider",
                    "ablated_rank": i, "ablated_score": 1.0 / i} for i, run in enumerate(ids, 1)]
        lines = [{"run_id": run, "repo_id": 12, "attempt": 1, "member": "job/step.txt", "line_no": i,
                  "labels": [label], "redacted_excerpt": "safe excerpt", "private_raw_column": "NEVER_COPY_RAW_TEXT"}
                 for run in ids for i in (1, 2)]
        line_schema = pa.Table.from_pylist(lines).schema
        lines = [r for r in lines if evidence and r["run_id"] not in missing_runs]
        evidence_table = parquet(p06, "log_evidence.parquet", lines, line_schema)
        fp_table = parquet(p06, "run_fingerprint.parquet", signals)
        write_json(p06 / "manifest.json", {"status": "success", "source_kind": source_kind, "batch_id": "p06-fixture",
                  "p01_batch": "toy-index", "p02_batch": "toy-clean", "attempt_index_sha256": "toy",
                  "feature_groups": groups, "outputs": {"log_evidence.parquet": evidence_table,
                                                       "run_fingerprint.parquet": fp_table}})
        fingerprint_input = review.fingerprint_input(p06, provenance)
    provenance["p06"] = fingerprint_input
    outputs["rankings.parquet"] = parquet(batch, "rankings.parquet", rank_rows)
    outputs["candidates.parquet"] = parquet(batch, "candidates.parquet", ledger)
    outputs["ablations.parquet"] = parquet(batch, "ablations.parquet", ablated, ABLATION_SCHEMA)
    counts = {"train": 2, "validation": 1, "evaluation": 6}
    commit_manifest(batch, {"status": "success", "mode": mode, "environment": {"origin": "test"},
               "code_sha256": {"test": "test"}, "experiment": "paired" if paired else "structured_only",
               "config": {"mode": mode, "validation_start_utc": "2026-08-01T00:00:00+00:00",
                          "evaluation_start_utc": "2026-09-01T00:00:00+00:00"},
               "outputs": outputs, "models": models, "model_rows_by_split": counts, "candidates_by_created_month": {},
               "universe": {"runs": 9, "archived": 9, "without_archive": 0, "outside_sample": 0},
               "exclusions_by_score_time_split": {**{k: {"included":v} for k,v in counts.items()}, "unassigned": {}},
               "inputs": provenance})
    return batch, p06


class BlindReview(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.output = self.folder / "output"

    def prepare_fixture(self, **kwargs):
        batch, p06 = fixture(self.folder, **kwargs)
        return review.prepare(batch, self.output, p06, top_k=2, min_rise=2, sample_size=2, max_locators=1)

    def test_shareable_packet_only_exports_blind_fields_and_redacted_excerpts(self):
        packet = self.prepare_fixture(missing_runs=(10,))
        target = self.folder / "reviewer.zip"
        result = blind_handoff.export(packet, self.folder / "p06", target)
        self.assertEqual(result, blind_handoff.export(packet, self.folder / "p06", target))
        with ZipFile(target) as archive:
            self.assertEqual(set(archive.namelist()),
                             {"cases.jsonl", "verdicts.template.jsonl", "evidence.jsonl", "判读说明.txt"})
            for row in archive.read("evidence.jsonl").splitlines():
                case = json.loads(row)
                self.assertEqual(set(case), {"case_id", "run_id", "excerpts"})
                for item in case["excerpts"]:
                    self.assertEqual(set(item), {"locator_number", "attempt", "member", "line_no", "redacted_excerpt"})
                    self.assertEqual(item["redacted_excerpt"], "safe excerpt")
        before = target.read_bytes()
        (packet / "blind/verdicts.template.jsonl").write_text("{}")
        with self.assertRaisesRegex(ValueError, "Blind input changed"):
            blind_handoff.export(packet, self.folder / "p06", target)
        self.assertEqual(before, target.read_bytes())

    def fill(self, packet, label="insufficient_evidence"):
        returned = self.folder / "returned.jsonl"
        rows = review.read_rows(packet / "blind/verdicts.template.jsonl")
        for row in rows:
            row.update(verdict=label, locator_numbers=[] if label == "insufficient_evidence" else [1])
        review.write_rows(returned, rows)
        return returned

    def test_structured_only_waits_even_with_realistic_ranking(self):
        batch, _ = fixture(self.folder, paired=False)
        result = review.prepare(batch, self.output)
        report = review.read_json(result / "manifest.json")
        self.assertEqual(("waiting_for_p06", False, None),
                         (report["status"], report["formal_acceptance"], report["comparison"]))
        self.assertFalse((result / "blind").exists())
        rerun = review.read_json(batch / "manifest.json")
        rerun["completed_at_utc"] = "2026-12-03T00:00:00+00:00"
        write_json(batch / "manifest.json", rerun)
        self.assertEqual(result, review.prepare(batch, self.output))
        with self.assertRaisesRegex(ValueError, "No evidence-linked"):
            review.finalize(result, self.folder / "does_not_exist", self.output, "reader", True)

    def test_fixed_sample_hides_ranks_and_links_exact_windows(self):
        packet = self.prepare_fixture()
        manifest = review.read_json(packet / "manifest.json")
        comp = manifest["comparison"]
        self.assertEqual((0, 0.0, [40, 50], [10, 20]),
                         (comp["overlap"], comp["jaccard"], comp["entrants"], comp["departures"]))
        self.assertEqual((2, 4, 2), (comp["riser_population"], comp["control_population"], comp["matched_sample_per_group"]))
        keys = review.read_rows(packet / "private/key.jsonl")
        self.assertEqual({40, 50}, {x["run_id"] for x in keys if x["group"] == "riser"})
        for row in review.read_rows(packet / "blind/cases.jsonl"):
            self.assertEqual(set(row), {"case_id", "run_id", "repo_id", "workflow_path", "score_at_utc",
                                        "available_locator_count", "locators"})
            self.assertEqual((2, 1), (row["available_locator_count"], len(row["locators"])))
            self.assertEqual(["attempt", "line_no", "member"], sorted(row["locators"][0]))
        self.assertNotIn("NEVER_COPY_RAW_TEXT", (packet / "blind/cases.jsonl").read_text())
        self.assertFalse(any(x["verdict"] for x in review.read_rows(packet / "blind/verdicts.template.jsonl")))
        self.assertEqual(packet, review.prepare(self.folder / "scores", self.output, self.folder / "p06",
                                                top_k=2, min_rise=2, sample_size=2, max_locators=1))

    def test_empty_or_missing_evidence_cannot_accept(self):
        batch, p06 = fixture(self.folder)
        p = review.prepare(batch, self.output, top_k=20, min_rise=1)
        self.assertEqual("awaiting_p06_evidence", review.read_json(p / "manifest.json")["status"])
        q = review.prepare(batch, self.output, p06, top_k=20, min_rise=99)
        report = review.read_json(q / "manifest.json")
        self.assertEqual((6, 1.0, "no_qualifying_pairs"),
                         (report["comparison"]["effective_k"], report["comparison"]["overlap_fraction"], report["status"]))
        self.assertFalse(report["formal_acceptance"])

    def test_rejects_mismatched_source_bytes(self):
        batch, p06 = fixture(self.folder)
        data = p06 / "log_evidence.parquet"
        data.write_bytes(data.read_bytes() + b"x")
        with self.assertRaisesRegex(ValueError, "differs from the accepted"):
            review.prepare(batch, self.output, p06, min_rise=1)
        (p06 / "manifest.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "manifest differs"):
            review.prepare(batch, self.output, p06)

    def test_fills_require_attestation_identity_and_cited_lines(self):
        packet = self.prepare_fixture()
        returned = self.fill(packet, "supported_anomaly")
        with self.assertRaisesRegex(ValueError, "attest"):
            review.finalize(packet, returned, self.output, "reader")
        original = review.read_rows(returned)
        for changed in ([*original, original[0]], original[:-1],
                        [dict(original[0], run_id=9999), *original[1:]],
                        [dict(original[0], locator_numbers=[2]), *original[1:]],
                        [dict(original[0], review_batch="transplanted"), *original[1:]]):
            with self.subTest(changed=changed[0]):
                review.write_rows(returned, changed)
                with self.assertRaises(ValueError):
                    review.finalize(packet, returned, self.output, "reader", True)
        review.write_rows(returned, list(reversed(original)))
        result = review.finalize(packet, returned, self.output, "simulated reviewer", True)
        report = review.read_json(result / "report.json")
        self.assertEqual(("development_only", False), (report["status"], report["formal_acceptance"]))
        self.assertEqual(2, len(report["supported_new_top_k_cases"]))
        self.assertEqual(2, report["by_group"]["control"]["supported_anomaly"])
        self.assertEqual(result, review.finalize(packet, returned, self.output, "simulated reviewer", True))

    def test_fixture_cannot_be_promoted_by_editing_receipt(self):
        packet = self.prepare_fixture(mode="full")
        returned = self.fill(packet)
        result = review.finalize(packet, returned, self.output, "fixture", True)
        self.assertFalse(review.read_json(result / "report.json")["formal_acceptance"])
        manifest = review.read_json(packet / "manifest.json")
        manifest["source_kind"] = "course"
        write_json(packet / "manifest.json", manifest)
        with self.assertRaisesRegex(ValueError, "identity"):
            review.finalize(packet, returned, self.output, "fixture", True)

    def test_automatic_fixture_return_never_attests_to_a_human(self):
        packet = self.prepare_fixture()
        returned = self.fill(packet)
        report = review.read_json(review.finalize(packet, returned, self.output, None,
                                                 simulated_verdicts=True) / "report.json")
        self.assertTrue(report["simulated_verdicts"])
        self.assertFalse(report["blind_review_attested"])
        self.assertIsNone(report["reviewer"])
        self.assertIsNone(report["reliable_additional_top_k_case_observed_in_sample"])
        with self.assertRaisesRegex(ValueError, "no human attestation"):
            review.finalize(packet, returned, self.output, "reader", True, True)

    def test_sample_and_no_positive_outcome(self):
        packet = self.prepare_fixture(mode="sample", source_kind="course")
        result = review.finalize(packet, self.fill(packet), self.output, "synthetic unit test", True)
        report = review.read_json(result / "report.json")
        self.assertFalse(report["formal_acceptance"])
        self.assertIsNone(report["reliable_additional_top_k_case_observed_in_sample"])
        self.assertEqual({"supported_anomaly": 0, "ordinary_context": 0, "insufficient_evidence": 2}, report["by_group"]["riser"])

    def test_course_review_requires_all_three_outputs_and_the_actual_model(self):
        batch, p06 = fixture(self.folder, mode="full", source_kind="course")
        # The toy ranking order is internally consistent but a refit on these inputs does not produce it.
        with self.assertRaisesRegex(ValueError, "refit"):
            review.prepare(batch, self.output, p06)
        ledger = batch / "candidates.parquet"
        recorded = ledger.read_bytes()
        ledger.unlink()
        with self.assertRaises(FileNotFoundError):
            review.prepare(batch, self.output, p06)
        ledger.write_bytes(recorded)
        ranks = pq.read_table(ledger).to_pylist()
        ranks[0]["fp_provider"] += 1
        meta = review.read_json(batch / "manifest.json")
        meta["outputs"][ledger.name] = parquet(batch, ledger.name, ranks)
        write_json(batch / "manifest.json", meta)
        with self.assertRaisesRegex(ValueError, "P06 values"):
            review.prepare(batch, self.output, p06)
        (p06 / "run_fingerprint.parquet").unlink()
        with self.assertRaises(FileNotFoundError):
            review.prepare(batch, self.output, p06)

    def test_complete_absence_of_locators_waits_without_publishing_blind_packet(self):
        batch, p06 = fixture(self.folder, evidence=False)
        packet = review.prepare(batch, self.output, p06, top_k=2, min_rise=2, sample_size=2)
        receipt = review.read_json(packet / "manifest.json")
        self.assertEqual(receipt["status"], "awaiting_p06_evidence")
        self.assertEqual(receipt["cases_with_evidence"], {"riser": 0, "control": 0})
        self.assertFalse((packet / "blind").exists())

    def test_unrelated_evidence_cannot_support_any_ablation(self):
        packet = self.prepare_fixture(label="different_rule", missing_runs=(40,))
        source = review.read_json(packet / "manifest.json")
        self.assertEqual(source["cases_with_evidence"], {"riser": 1, "control": 2})
        blind = review.read_rows(packet / "blind/cases.jsonl")
        self.assertFalse(any("feature_groups" in str(x) or "different_rule" in str(x) for x in blind))
        verdicts = review.read_rows(packet / "blind/verdicts.template.jsonl")
        for v in verdicts:
            missing = v["run_id"] == 40
            v.update(verdict="insufficient_evidence" if missing else "supported_anomaly",
                     locator_numbers=[] if missing else [1])
        returned = self.folder / "returns.jsonl"
        review.write_rows(returned, verdicts)
        r = review.read_json(review.finalize(packet, returned, self.output, None, simulated_verdicts=True)/"report.json")
        self.assertEqual(r["adjudicated_by_group"], {"riser": 1, "control": 2})
        self.assertEqual(r["supported_new_top_k_cases"], [])
        self.assertEqual(len(r["entrants_with_unresolved_evidence"]), 2)

    def test_formal_decision_uses_both_judged_groups_and_evaluable_entrants(self):
        batch, p06 = fixture(self.folder, mode="full", source_kind="course")
        source = review.read_json(batch / "manifest.json")
        groups = source["inputs"]["p06"]["feature_groups"]
        base = pq.read_table(batch / "candidates.parquet").to_pylist()
        ledger, fingerprints, evidence = [], [], []
        for i in range(150):
            row = dict(base[0 if i < 50 else 2 if i < 100 else 3], run_id=i+1,
                       fp_provider=(i * 7 % 17) / 17 if i % 19 else 5.0, **{k: (i % (j+3)) for j,k in enumerate(STRUCTURED)})
            ledger.append(row)
            fingerprints.append({"repo_id":12, "run_id":i+1, "archive_count":1, "parsed_attempts":1,
                                 "eligible_lines":2, "available_at_utc":row["score_at_utc"], "fp_provider":row["fp_provider"]})
            evidence.append({"run_id":i+1, "attempt":1, "member":"step.log", "line_no":1, "labels":["fp_provider"]})
        p06_meta = review.read_json(p06 / "manifest.json")
        for name, rows in (("run_fingerprint.parquet",fingerprints),("log_evidence.parquet",evidence)):
            p06_meta["outputs"][name] = parquet(p06, name, rows)
        write_json(p06 / "manifest.json", p06_meta)
        source["inputs"]["p06"] = review.fingerprint_input(p06, source["inputs"])
        ranks, ablated, models, counts = rank_candidates(ledger, groups)
        for name, rows in (("rankings.parquet",ranks),("candidates.parquet",ledger),("ablations.parquet",ablated)):
            source["outputs"][name] = parquet(batch, name, rows)
        source.update(models=models, model_rows_by_split=counts,
                      exclusions_by_score_time_split={**{g:{"included":n} for g,n in counts.items()}, "unassigned":{}},
                      universe={"runs":150,"archived":150,"outside_sample":0,"without_archive":0})
        source["inputs"]["coverage_totals"] = {"total_runs":150,"covered_runs":150}
        commit_manifest(batch, source)
        packet = review.prepare(batch, self.output, p06, top_k=12, min_rise=1, sample_size=50)
        self.assertEqual(review.read_json(packet / "manifest.json")["status"], "awaiting_blind_review")
        undetermined = review.read_json(review.finalize(packet, self.fill(packet), self.output, "TEST ONLY", True)/"report.json")
        self.assertEqual((undetermined["formal_acceptance"], undetermined["status"],
                          undetermined["reliable_additional_top_k_case_observed_in_sample"]),
                         (False, "insufficient_evidence", None))
        for label,expected in (("ordinary_context",False),("supported_anomaly",True)):
            result = review.read_json(review.finalize(packet,self.fill(packet,label),self.output,"TEST ONLY",True)/"report.json")
            self.assertTrue(result["formal_acceptance"])
            self.assertIs(result["reliable_additional_top_k_case_observed_in_sample"], expected)

    def test_mislabelled_training_rows_are_rejected(self):
        batch, _ = fixture(self.folder, paired=False)
        path = batch / "rankings.parquet"
        rows = pq.read_table(path).to_pylist()
        rows[0]["split"] = "evaluation"
        meta = review.read_json(batch / "manifest.json")
        meta["outputs"][path.name] = parquet(batch, path.name, rows)
        write_json(batch / "manifest.json", meta)
        with self.assertRaisesRegex(ValueError, "Invalid run score time|identity differs|timestamp disagrees"):
            review.prepare(batch, self.output)

    def test_malformed_ablation_and_rank_ties(self):
        good = [{"run_id": 99, "joint_score": .9, "joint_rank": 2},
                {"run_id": 10, "joint_score": .9, "joint_rank": 1}]
        self.assertEqual([10, 99], review.ordered_ids(good, "joint"))
        good[0]["joint_rank"] = 1
        with self.assertRaisesRegex(ValueError, "descending score"):
            review.ordered_ids(good, "joint")
        batch, p06 = fixture(self.folder)
        table = batch / "ablations.parquet"
        rows = pq.read_table(table).to_pylist()[:-1]
        manifest = review.read_json(batch / "manifest.json")
        manifest["outputs"][table.name] = parquet(batch, table.name, rows)
        write_json(batch / "manifest.json", manifest)
        with self.assertRaisesRegex(ValueError, "Ablation cohort mismatch|cover every evaluation run"):
            review.prepare(batch, self.output, p06, min_rise=1)


if __name__ == "__main__":
    unittest.main()
