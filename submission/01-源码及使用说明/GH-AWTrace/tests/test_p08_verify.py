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


@unittest.skipUnless(duckdb is not None, "P08 verification uses requirements-p08.txt")
class ReplayChecks(unittest.TestCase):
    def test_same_rows_checks_multiplicity_even_with_equal_totals(self):
        from ghawtrace.p08.verify_replay import same_rows
        with duckdb.connect() as db:
            with self.assertRaisesRegex(ValueError, "counts"):
                same_rows(db, "SELECT * FROM (VALUES (1), (1), (2))",
                          "SELECT * FROM (VALUES (1), (2), (2))", "counts")

    def test_cluster_readback_and_distinct_worker_repeat(self):
        from ghawtrace.p08.verify_replay import verify_clusters
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            reports = root / "p04-reports"
            reports.mkdir()
            def write(path, record):
                path.write_text(json.dumps(record))
            workflows = [
                {"repo_id":1, "workflow_path":"single", "cluster_id":-1, "cluster_status":"isolated_single_run",
                 "worker":"node2"},
                {"repo_id":2, "workflow_path":"multi", "cluster_id":0, "cluster_status":"clustered", "worker":"node3"},
                {"repo_id":3, "workflow_path":"multi", "cluster_id":1, "cluster_status":"clustered", "worker":"node4"}]
            workers = {"node2":1, "node3":1, "node4":1}
            groups = [{k:r[k] for k in ("cluster_status","cluster_id","worker")} | {"count":1} for r in workflows]
            aggregates = [{k:v for k,v in x.items() if k != "worker"} for x in groups]
            cluster_manifest = {"status":"success", "p03_batch_id":"input", "p03_profile_sha256":"digest",
                                "input_uri":"hdfs:///input", "rows":3, "worker_breakdown":groups, "spark_version":"2.0.0",
                                "selected_k":2, "primary_seed":42}
            for phase in ("full","repeat"):
                folder = root/("clusters-"+phase)
                (folder/"workflow_clusters").mkdir(parents=True)
                pq.write_table(pa.Table.from_pylist(workflows), folder/"workflow_clusters/part-0.parquet")
                write(folder/"manifest.json", {**cluster_manifest,"application_id":phase,"output_uri":"hdfs:///"+phase})
            base = {"status":"success", "p03_batch_id":"input", "p03_profile_sha256":"digest", "spark_application_id":"full",
                    "rows":3, "worker_rows":workers, "single_run_workflows":1, "repeat_run":{
                        "application_id":"repeat","output_uri":"hdfs:///repeat","worker_rows":workers,"exact_canonical_matches":2}}
            write(reports/"p04_cluster_acceptance.json",base)
            write(reports/"p04_k_selection.json",{"application_id":"full","p03_batch_id":"input","selected_k":2})
            write(reports/"p04_prototypes.json",{"source_application_id":"full","selected_k":2,"total_workflows":3,
                "clusters":aggregates[1:], "isolated_single_run_group":aggregates[0]})
            readback = {"status":"success", "batch_uri":"hdfs:///full", "p03_batch_id":"input",
                        "spark_version":"2.0.0", "selected_k":2, "rows":3, "unique_workflows":3,
                        "worker_counts":[{"worker":k,"count":v} for k,v in workers.items()],
                        "cluster_counts":aggregates}
            rb = root/"clusters-readback.log"
            rb.write_text("P04_READBACK "+json.dumps(readback)+"\n")
            source={"p03_batch":"input","hdfs_features":{"uri":"hdfs:///input","spark_version":"2.0.0"},"p03_artifacts":{"workflow_profile.parquet":{"sha256":"digest"}},
                    "p03_rows":{"workflow_profile":3}}
            def run():
                with duckdb.connect() as db:
                    db.execute("CREATE TEMP VIEW workflow_profile AS SELECT * FROM " +
                               "(VALUES (1,'single',1),(2,'multi',7),(3,'multi',3)) AS t(repo_id,workflow_path,run_count)")
                    return verify_clusters(db,root,source)
            self.assertEqual(run()["repeat_workers"], workers)
            rb.write_text("P04_READBACK "+json.dumps(dict(readback, unique_workflows=2))+"\n")
            with self.assertRaisesRegex(ValueError,"readback"):
                run()
            rb.write_text("P04_READBACK "+json.dumps(readback)+"\n")
            repeated=base["repeat_run"]
            repeated["application_id"]="full"
            write(reports/"p04_cluster_acceptance.json",base)
            with self.assertRaisesRegex(ValueError,"distinct repeat"):
                run()

    def test_interval_table_is_recomputed_even_after_updating_manifest_size(self):
        from datetime import date, timedelta
        from ghawtrace.feature_pipeline import sha256_file
        from ghawtrace.p05 import lifecycle_pipeline as detector
        from ghawtrace.p08.verify_replay import load, verify_intervals, view

        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            weekly = root/"p03"/"workflow_week.parquet"
            weekly.parent.mkdir()
            # Early activity, inactivity, recovery and an open interval at the right edge.
            counts = [6] * 12 + [0] * 16 + [8] * 15 + [0] * 16
            table = pa.table({
                "repo_id": [7] * 59, "workflow_path": ["ci.yml"] * 59,
                "week_start_utc": [date(2025, 8, 11) + timedelta(weeks=i) for i in range(59)],
                "observation_state": ["complete"] * 58 + ["partial"],
                "run_count": counts, "skipped_count": [0] * 59})
            pq.write_table(table, weekly)
            metadata = {"bytes": weekly.stat().st_size, "rows": 59, "sha256": sha256_file(weekly)}
            sources = {"p03_artifacts": {weekly.name: metadata}}
            (weekly.parent/"manifest.json").write_text(json.dumps({"status":"success","p02_batch":"p02-test",
                "batch_id":"p03-test","outputs":{weekly.name:metadata}}))
            output, _, fields, cases = detector.prepare(weekly.parent, root/"lifecycle")
            manifest = load(output/"manifest.json")
            report = {**fields, "status":"success", "cases":cases}
            data = output/"lifecycle_intervals.parquet"

            def verify():
                with duckdb.connect() as db:
                    view(db, "workflow_week", weekly)
                    view(db, "intervals", data)
                    return verify_intervals(db, output, manifest, report, weekly.parent, sources)
            self.assertGreater(verify()["rows"], 1)
            original = pq.read_table(data)
            self.assertIn(None, original["end_week_utc"].to_pylist() + original["alarm_week_utc"].to_pylist()
                          + original["recovery_week_utc"].to_pylist())
            # Alter a workflow key while preserving row count, other values, producer report and source.
            corrupt = original["repo_id"].to_pylist()
            corrupt[0] = 999999
            pq.write_table(original.set_column(0, "repo_id", pa.array(corrupt, original.schema.field(0).type)), data)
            manifest["outputs"][data.name]["bytes"] = data.stat().st_size
            with self.assertRaisesRegex(ValueError, "interval rows"):
                verify()
            alarm = original["alarm_week_utc"].to_pylist()
            index = next(i for i, value in enumerate(alarm) if value is not None)
            alarm[index] += timedelta(weeks=1)
            j = original.schema.get_field_index("alarm_week_utc")
            pq.write_table(original.set_column(j, original.schema.field(j), pa.array(alarm, original.schema.field(j).type)), data)
            manifest["outputs"][data.name]["bytes"] = data.stat().st_size
            with self.assertRaisesRegex(ValueError, "interval rows"):
                verify()

    def test_backtest_requires_exact_physical_batch_and_artifacts(self):
        from ghawtrace.p08.verify_replay import verify_backtest
        identifier = "p05-backtest-" + "a"*64
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = {"status":"success", "acceptance_status":"success", "batch_id":identifier}
            with self.assertRaisesRegex(ValueError, "Missing T03 backtest batch"):
                verify_backtest(root, report, {}, {}, {}, {})
            folder = root/"backtest"/identifier
            folder.mkdir(parents=True)
            path = folder/"manifest.json"
            path.write_text(json.dumps({**report, "outputs": {}}))
            with self.assertRaisesRegex(ValueError, "backtest artifact"):
                verify_backtest(root, report, {}, {}, {}, {})
            with self.assertRaisesRegex(ValueError, "report differs"):
                verify_backtest(root, {**report, "unrelated_previous_receipt":True}, {}, {}, {}, {})

    def test_p03_source_requires_hdfs_receipt_and_logged_manifest_hash(self):
        from ghawtrace.feature_pipeline import sha256_file
        from ghawtrace.p03.read_features import TIMESTAMPS
        from ghawtrace.p08.verify_replay import verify_feature_source
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root/"p03-new"
            folder.mkdir()
            (folder/"manifest.json").write_text('{"status":"success"}')
            tables = {name+".parquet":"1"*64 for name in TIMESTAMPS}
            report = {"outputs":{k:{"sha256":v} for k,v in tables.items()}}
            record = {"uri":"hdfs:///run/p03-new","application_id":"reader","spark_version":"2.0.0",
                      "manifest_sha256":sha256_file(folder/"manifest.json"),"tables": tables, "readback": {}}
            log = root/"features-readback.log"
            log.write_text("P03_SOURCE "+json.dumps(record)+"\n")
            with self.assertRaises(FileNotFoundError):
                verify_feature_source(root, folder, report)
            (root/"features-source.json").write_text(json.dumps(record))
            self.assertEqual(verify_feature_source(root, folder, report), record)
            log.write_text("P03_SOURCE "+json.dumps(dict(record, application_id="stale"))+"\n")
            with self.assertRaisesRegex(ValueError, "marker"):
                verify_feature_source(root, folder, report)
            log.write_text("P03_SOURCE "+json.dumps(record)+"\n")
            (folder/"manifest.json").write_text('{"status":"different"}')
            with self.assertRaisesRegex(ValueError, "four table hashes"):
                verify_feature_source(root, folder, report)

    def test_backtest_requires_official_verdicts_and_blind_sample_keys(self):
        from shutil import copyfile
        from ghawtrace.p08.verify_replay import load, verify_review_verdicts
        official = Path(__file__).resolve().parents[1]/"reports/p05"
        receipt = load(official/"p05_t03_acceptance.json")
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            for kind, stem in [("intervals","interval"),("runs","run")]:
                copyfile(official/f"p05_t03_{stem}_verdicts.csv", folder/f"review_{kind}.csv")
                copyfile(official/f"p05_t03_{stem}_review_key_v2.json", folder/f"review_{kind}_key.json")
            verify_review_verdicts(folder, receipt["inputs"], receipt)
            victim = folder/"review_intervals_key.json"
            key = load(victim)
            review_id = sorted(key["review_id"])[0]
            old = key["review_id"][review_id]["group"]
            key["review_id"][review_id]["group"] = "control" if old == "flagged" else "flagged"
            victim.write_text(json.dumps(key))
            with self.assertRaisesRegex(ValueError, "approved review artifacts"):
                verify_review_verdicts(folder, receipt["inputs"], receipt)
            copyfile(official/"p05_t03_interval_review_key_v2.json", victim)
            with (folder/"review_runs.csv").open("a") as stream:
                stream.write("unapproved judgement\n")
            with self.assertRaisesRegex(ValueError, "approved review artifacts"):
                verify_review_verdicts(folder, receipt["inputs"], receipt)

    def test_raw_conversion_rechecks_bytes_and_parquet_content(self):
        from ghawtrace.feature_pipeline import sha256_file
        from ghawtrace.p08.verify_replay import verify_transcode, view
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            original = root/"runs"
            converted = root/"snappy"
            original.mkdir()
            converted.mkdir()
            name = "part-00000.parquet"
            original_file, transformed = original/name, converted/name
            table = pa.table({"run_id":[11,22],"workflow_path":["ci",None]})
            pq.write_table(table, original_file, compression="zstd")
            pq.write_table(table, transformed, compression="snappy")
            digest = sha256_file(original_file)
            source = {"inputs":[{"path":"runs/"+name,"sha256":digest}],
                      "outputs":{"runs_input.parquet":{"rows":2}}}
            part = {"name":name,"source_sha256":digest,"output_sha256":sha256_file(transformed)}
            receipt = {"limit":None, "shard_count":1, "total_rows":2,"shards":[part]}
            def verify():
                (converted/"_conversion_manifest.json").write_text(json.dumps(receipt))
                with duckdb.connect() as db:
                    view(db,"raw",original_file)
                    return verify_transcode(db, root, source, original)
            self.assertTrue(verify()["original_raw_rehashed"])
            pq.write_table(pa.table({"run_id":[11,22],"workflow_path":["ci","altered"]}), transformed)
            with self.assertRaisesRegex(ValueError,"shard fingerprint"):
                verify()
            part["output_sha256"] = sha256_file(transformed)
            with self.assertRaisesRegex(ValueError,"Snappy data differ"):
                verify()
            pq.write_table(table, transformed, compression="zstd")
            part["output_sha256"] = sha256_file(transformed)
            with self.assertRaisesRegex(ValueError,"not Snappy"):
                verify()

    def test_supplement_rechecks_hdfs_clock_bounds_against_local_score_data(self):
        from datetime import datetime
        from ghawtrace.p08.read_scores import CLOCKS, compare
        from ghawtrace.p08.verify_replay import load, verify_supplement
        reports = Path(__file__).resolve().parents[1]/"reports/p02"
        clean = load(reports/"p02_t03_run1_report.json")
        parts = [load(reports/f"p02_t05_p{n}_report.json") for n in (24,200)]
        # Tiny two-instant score dataset, explicitly marked as a test case.
        n = clean["retained_rows"]
        rb = {"status":"success", "input_clean_uri":clean["clean_path"].rsplit("/",1)[0],
              "p02_batch":clean["batch_token"], "hdfs_batch":"hdfs:///unit/scores",
              "clean_inventory_sha256":"unit", "producer_application_id":"score-unit",
              "producer_worker_rows":{"node2":n}, "producer_worker_status_reason_groups":1,
              "spark_version":"2.0.0", "producer_spark_version":"2.0.0", "timezone":"UTC",
              "types":dict.fromkeys(CLOCKS, "timestamp"), "observed":{"rows":n,"unique_runs":n}}
        for col in CLOCKS:
            rb["observed"].update({col+"_min":"2026-01-05 00:00:00",col+"_max":"2026-01-12 00:00:00"})
        source = {"p02_batch":clean["batch_token"],"clean_inventory_sha256":"unit"}
        scores = {"hdfs_batch":rb["hdfs_batch"],"score_application":"score-unit","spark_version":"2.0.0",
                  "rows":n,"workers":rb["producer_worker_rows"],"score_worker_groups":1}
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            extra = root/"supplement"
            extra.mkdir()
            (root/"clean.json").write_text(json.dumps(clean))
            for partitions, data in zip((24,200),parts):
                (extra/f"p{partitions}.json").write_text(json.dumps(data))
            def check():
                (extra/"scores-readback.json").write_text(json.dumps(rb))
                (extra/"scores-readback.log").write_text("P05_READBACK "+json.dumps(rb)+"\n")
                (extra/"summary.json").write_text(json.dumps(compare(clean, parts, rb)))
                values = [datetime(2026,1,5),datetime(2026,1,12)]
                with duckdb.connect() as db:
                    db.from_arrow(pa.table({k:values for k in CLOCKS})).create_view("scores")
                    return verify_supplement(db,root,extra,source,scores)
            self.assertEqual(check()["p05_readback"]["observed"], rb["observed"])
            rb["observed"]["history_end_utc_max"] = "2026-01-13 00:00:00"
            with self.assertRaisesRegex(ValueError, "timestamp range differs"):
                check()
