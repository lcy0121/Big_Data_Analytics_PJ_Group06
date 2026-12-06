"""P08 cross-replay checks on small, permuted, intentionally mismatched samples."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

try:
    import duckdb
except ImportError:
    duckdb = None


@unittest.skipUnless(duckdb, "P08 comparisons use requirements-p08.txt")
class CrossRunTests(unittest.TestCase):
    def test_scores_are_matched_by_run_and_all_business_fields(self):
        from ghawtrace.p08.compare_runs import compare_keyed
        with TemporaryDirectory() as tmp, duckdb.connect() as db:
            first, second = (Path(tmp)/n for n in ("a.parquet","b.parquet"))
            left = pa.table({"run_id":[1,2],"score":[None,0.75],"reason":["no_history","retry"],"worker":["w1","w2"]})
            right = pa.table({"worker":["w7","w8"],"reason":["retry","no_history"],"score":[0.75,None],"run_id":[2,1]})
            pq.write_table(left,first)
            def check(candidate):
                pq.write_table(candidate,second)
                return compare_keyed(db,first,second,("run_id",),"score",ignore=("worker",))
            self.assertEqual(check(right)["compared_fields"],2)
            reason = right.column_names.index("reason")
            with self.assertRaisesRegex(ValueError,"values differ for 1"):
                check(right.set_column(reason,"reason",pa.array(["wrong","no_history"])))
            with self.assertRaisesRegex(ValueError,"unmatched keys"):
                check(right.set_column(3,"run_id",pa.array([3,1])))
            with self.assertRaisesRegex(ValueError,"Duplicate"):
                check(right.set_column(3,"run_id",pa.array([1,1])))
            with self.assertRaisesRegex(ValueError,"field names"):
                check(right.drop(["reason"]))

    def test_clustering_ari_accounts_for_labels_and_order(self):
        from ghawtrace.p08.compare_runs import compare_clusters
        with TemporaryDirectory() as tmp, duckdb.connect() as db:
            first, second = (Path(tmp)/n for n in ("a.parquet","b.parquet"))
            def write(path, permutation, labels):
                rows = [{"repo_id":i,"workflow_path":"ci","run_count":1 if i==0 else 8,
                         "cluster_status":"isolated_single_run" if i==0 else "clustered",
                         "single_run_reason":"only once" if i==0 else None,
                         "cluster_id":labels[i]} for i in permutation]
                pq.write_table(pa.Table.from_pylist(rows),path)
            write(first,[0,1,2,3,4],[-1,0,0,1,1])
            write(second,[4,2,1,0,3],[-1,1,1,0,0])
            outcome = compare_clusters(db,first,second)
            self.assertEqual((outcome["isolated"],outcome["multi_run_ari"],outcome["multi_run_exact_rate"]),(1,1.0,0.0))
            write(second,[0,1,2,3,4],[0,-1,0,1,1])
            with self.assertRaisesRegex(ValueError,"Single-run"):
                compare_clusters(db,first,second)

    def test_independence_rejects_a_partially_reused_app_and_same_execution(self):
        from ghawtrace.p08.compare_runs import compare, require_independent
        def fixture(a,b,p):
            return {"applications":{"clean":a,"scores":b},"batches":{"p02":p}}
        require_independent(fixture("a","b","day1"),fixture("c","d","day2"))
        for rhs in (fixture("a","d","day2"),fixture("c","d","day1"),fixture("c","a","day2")):
            with self.assertRaisesRegex(ValueError, "reuse"):
                require_independent(fixture("a","b","day1"),rhs)
        with TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError,"same"):
            compare(tmp, Path(tmp)/".")

    def test_comparison_rejects_changes_to_blind_sample_keys_and_verdicts(self):
        from ghawtrace.p08.compare_runs import compare_review
        import shutil
        official = Path(__file__).resolve().parents[1]/"reports/p05"
        with TemporaryDirectory() as tmp:
            roots = [Path(tmp)/n for n in ("first","second")]
            infos = []
            for root in roots:
                folder = root/"backtest/test"
                folder.mkdir(parents=True)
                infos.append({"batches":{"t03":"test"}})
                shutil.copyfile(official/"p05_t03_acceptance.json", root/"t03.json")
                for kind,stem in (("runs","run"),("intervals","interval")):
                    shutil.copyfile(official/f"p05_t03_{stem}_verdicts.csv",folder/f"review_{kind}.csv")
                    shutil.copyfile(official/f"p05_t03_{stem}_review_key_v2.json",folder/f"review_{kind}_key.json")
            result = compare_review(roots,infos)
            self.assertEqual(result["judgements"]["runs"]["filled_verdicts"],100)
            keys = roots[1]/"backtest/test/review_runs_key.json"
            data = json.loads(keys.read_text())
            data["review_id"]["R0001"]["sample_key"] = "different"
            keys.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError,"blinded keys"):
                compare_review(roots,infos)
            shutil.copyfile(official/"p05_t03_run_review_key_v2.json",keys)
            with (roots[1]/"backtest/test/review_runs.csv").open("a") as stream:
                stream.write("extra\n")
            with self.assertRaisesRegex(ValueError,"existing verdicts"):
                compare_review(roots,infos)


@unittest.skipUnless(duckdb, "P08 comparisons use requirements-p08.txt")
class StageHistoryTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.checked = {"status":"success", "rows":19}
        self.marker = "P08_SUPPLEMENT ./supplement.ABC123de\n"

    def stage(self, name, failed=False):
        (self.root/(name+".log")).write_text("progress\n"+json.dumps(self.checked)+"\n")
        return {"stage":name, "status":"failed" if failed else "success", "seconds":0.5, "exit_code":int(failed)}

    def sequence(self, recovery=False):
        from ghawtrace.p08.run_receipt import (
            PREFIX_STAGES, RECOVERY_SCRIPTS, RECOVERY_STEPS, SUFFIX_STAGES, SUPPLEMENT_STAGES,
        )
        names = [*PREFIX_STAGES, *([] if recovery else SUPPLEMENT_STAGES), *SUFFIX_STAGES]
        stages = [self.stage(name) for name in names]
        if recovery:
            evidence = {"seconds":{name:1.0 for name in RECOVERY_STEPS},
                        "code_sha256":{name:"a"*64 for name in RECOVERY_SCRIPTS}}
            (self.root/"extra-timing.json").write_text(json.dumps(evidence))
            for name in RECOVERY_STEPS:
                (self.root/("extra-"+name+".log")).write_text("ok\n")
            (self.root/"extra-benchmark-scores.log").write_text(self.marker)
            stages.extend([self.stage("independent-checks", failed=True), self.stage("independent-checks-retry-1")])
            (self.root/"independent-checks.log").write_text(
                "FileNotFoundError: [Errno 2] No such file or directory: '/private/user/course/features-source.json'\n")
        else:
            (self.root/"partition-and-score-readback.log").write_text(self.marker)
            stages.append(self.stage("independent-checks"))
        return stages

    def test_complete_production_run_verifies_the_same_final_log(self):
        from ghawtrace.p08.run_receipt import stage_history
        stages = self.sequence()
        self.assertEqual([s["stage"] for s in stage_history(self.root, stages, self.checked)], [s["stage"] for s in stages])
        with self.assertRaisesRegex(ValueError,"Final verification log"):
            stage_history(self.root, stages, dict(self.checked, rows=18))

    def test_production_history_rejects_skipped_repeated_reordered_and_failed_stages(self):
        from ghawtrace.p08.run_receipt import stage_history
        original = self.sequence()
        i = next(i for i, step in enumerate(original) if step["stage"] == "spark-score")
        out_of_order = original.copy()
        out_of_order[i-1], out_of_order[i] = out_of_order[i], out_of_order[i-1]
        failed = original.copy()
        failed[i] = dict(original[i],status="failed",exit_code=1)
        for label, candidate in {
            "only final success":original[-1:],
            "missing production":original[:i]+original[i+1:],
            "duplicate production":original[:i]+[original[i]]+original[i:],
            "reordered":out_of_order,
            "failed production":failed,
        }.items():
            with self.subTest(label=label), self.assertRaisesRegex(ValueError,"Required production stages"):
                stage_history(self.root, candidate, self.checked)
        retry = self.stage("independent-checks-retry-1")
        with self.assertRaisesRegex(ValueError, "consecutive failures followed by one success"):
            stage_history(self.root, original+[retry], self.checked)

    def test_recovered_run_retains_failure_and_requires_consecutive_attempts(self):
        from ghawtrace.p08.run_receipt import stage_history
        stages = self.sequence(recovery=True)
        history = stage_history(self.root, stages, self.checked)
        self.assertEqual([r["status"] for r in history[-2:]], ["failed","success"])
        self.assertIn("features-source.json",history[-2]["reason"])
        self.assertNotIn("/private/",str(history))
        self.assertRegex(history[-2]["log_sha256"],r"^[a-f0-9]{64}$")
        consecutive = "consecutive failures followed by one success"
        with self.assertRaisesRegex(ValueError, consecutive):
            stage_history(self.root, stages[:-2]+stages[-1:], self.checked)
        retry2 = self.stage("independent-checks-retry-2")
        for label, other in (("jump over attempt",stages[:-1]+[retry2]), ("attempt after success",stages+[retry2])):
            with self.subTest(label=label), self.assertRaisesRegex(ValueError, consecutive):
                stage_history(self.root, other, self.checked)
        with self.assertRaisesRegex(ValueError, "logs and recorded attempts differ"):
            stage_history(self.root, stages, self.checked)
        (self.root/"independent-checks-retry-2.log").unlink()
        (self.root/"independent-checks.log").write_text("RuntimeError: unrelated computation failed\n")
        with self.assertRaisesRegex(ValueError, "original recovery failure must identify"):
            stage_history(self.root, stages, self.checked)

    def test_recovery_route_requires_complete_supplementary_step_and_driver_evidence(self):
        from ghawtrace.p08.run_receipt import stage_history
        stages = self.sequence(recovery=True)
        receipt = self.root/"extra-timing.json"
        observed = json.loads(receipt.read_text())
        for field in ("seconds","code_sha256"):
            with self.subTest(field=field):
                fields = dict(observed[field])
                fields.pop(next(iter(fields)))
                receipt.write_text(json.dumps({**observed,field:fields}))
                with self.assertRaisesRegex(ValueError, "recovery steps or code inventory"):
                    stage_history(self.root, stages, self.checked)
        receipt.write_text(json.dumps(observed))
        (self.root/"extra-typed-features.log").unlink()
        with self.assertRaisesRegex(ValueError, "missing log for typed-features"):
            stage_history(self.root, stages, self.checked)
