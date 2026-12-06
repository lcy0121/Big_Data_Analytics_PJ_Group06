# -*- coding: utf-8 -*-
"""Read back published P04 HDFS cluster tables using classroom Spark 2."""
from __future__ import print_function

import json
import sys


def read_clusters(spark, batch):
    """Load workflow_clusters Parquet and verify expected schema."""
    table = spark.read.parquet(batch.rstrip("/") + "/workflow_clusters")
    required = {
        "repo_id", "workflow_path", "run_count", "cluster_status",
        "single_run_reason", "cluster_id", "distance_to_center",
        "second_nearest_cluster", "second_nearest_distance",
        "boundary_margin", "distance_ratio", "worker",
    }
    missing = sorted(required - set(table.columns))
    if missing:
        raise ValueError("Missing P04 cluster columns: " + str(missing))
    return table


def main():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    if len(sys.argv) != 2:
        raise SystemExit("usage: read_clusters.py P04_CLUSTER_BATCH_URI")
    batch = sys.argv[1].rstrip("/")
    spark = SparkSession.builder.appName("GHAWTrace P04 cluster readback").getOrCreate()
    sc = spark.sparkContext
    try:
        path = sc._jvm.org.apache.hadoop.fs.Path(batch + "/manifest.json")
        fs = path.getFileSystem(sc._jsc.hadoopConfiguration())
        stream = fs.open(path)
        try:
            manifest = json.loads(sc._jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
        finally:
            stream.close()

        table = read_clusters(spark, batch)
        total = table.count()
        unique_keys = table.select("repo_id", "workflow_path").distinct().count()
        cluster_counts = sorted(
            [
                {
                    "cluster_status": r["cluster_status"],
                    "cluster_id": int(r["cluster_id"]),
                    "count": int(r["count"]),
                    "min_distance": float(r["min_dist"]) if r["min_dist"] is not None else None,
                    "max_distance": float(r["max_dist"]) if r["max_dist"] is not None else None,
                }
                for r in table.groupBy("cluster_status", "cluster_id").agg(
                    F.count("*").alias("count"),
                    F.min("distance_to_center").alias("min_dist"),
                    F.max("distance_to_center").alias("max_dist"),
                ).collect()
            ],
            key=lambda x: (x["cluster_status"], x["cluster_id"]),
        )
        worker_counts = sorted(
            [
                {"worker": r["worker"], "count": int(r["count"])}
                for r in table.groupBy("worker").count().collect()
            ],
            key=lambda x: x["worker"],
        )
        summary = {
            "status": "success" if total == unique_keys == manifest["rows"] else "mismatch",
            "batch_uri": batch,
            "spark_version": spark.version,
            "p03_batch_id": manifest.get("p03_batch_id"),
            "selected_k": manifest.get("selected_k"),
            "primary_seed": manifest.get("primary_seed"),
            "rows": int(total),
            "unique_workflows": int(unique_keys),
            "dtypes": dict(table.dtypes),
            "cluster_counts": cluster_counts,
            "worker_counts": worker_counts,
        }
        print("P04_READBACK", json.dumps(summary, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
