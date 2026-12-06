# -*- coding: utf-8 -*-
"""Read P05 on the classroom Spark consumer, or reconcile the two P02 partition experiments."""
from __future__ import print_function

from collections import Counter
import json
import os
import sys


CLOCKS = ("created_at_utc", "score_at_utc", "history_start_utc", "history_end_utc")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def load(path):
    with open(path) as stream:
        return json.load(stream)


def write_report(path, value):
    with open(path, "w") as stream:
        json.dump(value, stream, sort_keys=True, indent=2)
        stream.write("\n")


def read_hdfs_manifest(sc, uri):
    jvm = sc._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri + "/manifest.json")
    fs = path.getFileSystem(sc._jsc.hadoopConfiguration())
    stream = fs.open(path)
    try:
        return json.loads(jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
    finally:
        stream.close()


def check_observed(manifest, token, uri, types, observed, groups):
    require(manifest["status"] == "success" and manifest["mode"] == "full" and
            manifest["p02_batch"] == token and manifest["output_uri"] == uri and
            manifest["time_type"] == "timestamp" and manifest["timezone"] == "UTC" and
            manifest["key_differences"] == 0, "P05 source is not the successful full batch for this P02 run")
    require(types == dict((c, "timestamp") for c in CLOCKS), "Spark consumer did not recover all four timestamps")
    require(observed["rows"] == observed["unique_runs"] == manifest["rows"] == manifest["unique_runs"] and
            observed["rows"] > 0, "P05 HDFS row or unique-run count differs")
    for clock in CLOCKS:
        low, high = observed[clock + "_min"], observed[clock + "_max"]
        require(low is not None and high is not None and low <= high, "Incomplete P05 time range: " + clock)
    key = lambda row: (row["worker"], row["score_status"], row["reason"])
    require(sorted(groups, key=key) == sorted(manifest["breakdown"], key=key),
            "P05 HDFS Worker/status/reason counts differ from the producing manifest")
    workers = Counter()
    for row in groups:
        workers[row["worker"]] += row["count"]
    require(set(workers) == {"node2", "node3", "node4"} and sum(workers.values()) == observed["rows"],
            "Incomplete recorded producer Worker contributions")
    return dict(workers)


def read_scores(spark, uri, token):
    from pyspark.sql import functions as F

    sc = spark.sparkContext
    uri = uri.rstrip("/")
    manifest = read_hdfs_manifest(sc, uri)
    scores = spark.read.parquet(uri + "/run_scores")
    types = dict((clock, dict(scores.dtypes)[clock]) for clock in CLOCKS)
    measures = [F.count("*").alias("rows"), F.countDistinct("run_id").alias("unique_runs")]
    for clock in CLOCKS:
        measures.extend([F.min(clock).cast("string").alias(clock + "_min"),
                         F.max(clock).cast("string").alias(clock + "_max")])
    observed = scores.agg(*measures).first().asDict()
    groups = [row.asDict() for row in scores.groupBy("worker", "score_status", "reason").count().collect()]
    workers = check_observed(manifest, token, uri, types, observed, groups)
    timezone = sc._jvm.java.util.TimeZone.getDefault().getID()
    require(timezone in ("UTC", "Etc/UTC", "GMT", "Etc/GMT"), "Run the consumer with UTC timestamps")
    return {"status": "success", "hdfs_batch": uri, "p02_batch": token,
            "input_clean_uri": manifest["input_uri"], "clean_inventory_sha256": manifest["clean_inventory_sha256"],
            "producer_application_id": manifest["application_id"], "producer_spark_version": manifest["spark_version"],
            "producer_worker_rows": workers, "producer_worker_status_reason_groups": len(groups),
            "application_id": sc.applicationId, "master": sc.master, "spark_version": spark.version,
            "timezone": timezone, "types": types, "observed": observed}


def compare(clean, reports, scores):
    require(clean["reconciled_equals_input"] and clean["batch_token"] == scores["p02_batch"] and
            scores["status"] == "success" and scores["observed"]["rows"] == clean["retained_rows"] and
            scores["input_clean_uri"].rstrip("/") + "/runs_clean" == clean["clean_path"],
            "P05 readback and the P02 immutable clean batch differ")
    measurements = {}
    outputs = []
    for n, report in zip((24, 200), reports):
        parts = report["partitions"]
        proof = report["output_verification"]
        require(report["input_path"] == clean["clean_path"] and report["valid_for_t05_acceptance"] and
                report["evidence_complete"] and parts["spark_sql_shuffle_partitions"] == n == parts["output_partitions"] and
                proof["sum_run_cnt"] == clean["retained_rows"] and proof["sum_duration_sec"] == clean["clean_output_fingerprint"]["sum_duration_sec"] and
                abs(proof["sum_elapsed_seconds"] - clean["clean_output_fingerprint"]["sum_elapsed_seconds"]) <= 1e-6,
                "Wrong P02 input, partition count, aggregate or telemetry for p%s" % n)
        tasks = Counter()
        for worker in report["resources"]["worker_executors"]:
            if worker["completed_tasks"] > 0:
                tasks[worker["host_port"].rsplit(":", 1)[0]] += worker["completed_tasks"]
        require(tasks, "No Worker completed a benchmark task")
        measurements[str(n)] = {"application_id": report["application_id"], "partitions": parts,
                                "worker_tasks_by_host": dict(tasks), "timing": report["timing"],
                                "stage_and_shuffle_totals": report["stage_and_shuffle_totals"]}
        outputs.append(proof)
    require(outputs[0] == outputs[1] and reports[0]["output_path"] != reports[1]["output_path"] and
            reports[0]["application_id"] != reports[1]["application_id"], "Partition runs or aggregate fingerprints differ")
    return {"status": "success", "p02_batch": clean["batch_token"], "p02_input": clean["clean_path"],
            "p02_output_verification": outputs[0], "partition_measurements": measurements,
            "p05_readback": scores}


def main(args):
    if len(args) == 4 and args[0] == "read":
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("GHAWTrace P08 P05 HDFS readback").getOrCreate()
        try:
            result = read_scores(spark, args[1], args[2])
        finally:
            spark.stop()
        write_report(args[3], result)
        print("P05_READBACK", json.dumps(result, sort_keys=True))
    elif len(args) == 3 and args[0] == "compare":
        directory = args[2]
        reports = [load(os.path.join(directory, name)) for name in ("p24.json", "p200.json")]
        result = compare(load(args[1]), reports, load(os.path.join(directory, "scores-readback.json")))
        write_report(os.path.join(directory, "summary.json"), result)
    else:
        raise SystemExit("read_scores.py read <score-batch-uri> <expected-p02-batch> <report> | compare <clean.json> <directory>")


if __name__ == "__main__":
    main(sys.argv[1:])
