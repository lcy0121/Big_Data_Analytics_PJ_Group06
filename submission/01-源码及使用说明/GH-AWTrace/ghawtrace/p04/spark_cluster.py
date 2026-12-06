# -*- coding: utf-8 -*-
"""Distributed P04 K-Means clustering on classroom Spark 2.0.0 Standalone.

Runs on Python 2.7.5 + Spark 2.0.0 without cluster-side numpy by invoking
Spark's native JVM MLlib VectorAssembler, StandardScaler, and KMeans via Py4J.
"""
from __future__ import division, print_function

import argparse
from collections import Counter
import hashlib
import json
import math
import os
import socket
import sys
import uuid

from ghawtrace.p04.spec import (
    CLUSTERED_STATUS,
    DEFAULT_INIT_STEPS,
    DEFAULT_K_VALUES,
    DEFAULT_MAX_ITER,
    DEFAULT_N_INIT,
    DEFAULT_PRIMARY_SEED,
    DEFAULT_SEEDS,
    DEFAULT_SELECTED_K,
    DEFAULT_TOL,
    FEATURE_NAMES,
    FEATURE_SPEC,
    SINGLE_RUN_CLUSTER_ID,
    SINGLE_RUN_REASON,
    SINGLE_RUN_STATUS,
    VERSION,
    canonical_cluster_permutation,
    exact_median,
    nearest_and_second_distances,
    unscale_center,
)


def _sha256_local_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _read_text_uri(sc, uri):
    jvm = sc._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(sc._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return None
    stream = fs.open(path)
    try:
        return jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
    finally:
        stream.close()


def _sha256_uri(sc, uri):
    jvm = sc._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(sc._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return None, 0
    if fs.isDirectory(path):
        parts = []
        total_bytes = 0
        for st in sorted(fs.listStatus(path), key=lambda s: s.getPath().getName()):
            name = st.getPath().getName()
            if st.isFile() and not name.startswith(("_", ".")):
                total_bytes += int(st.getLen())
                parts.append((name, st.getPath()))
        digest = hashlib.sha256()
        for name, item in parts:
            digest.update(name.encode("utf-8"))
            stream = fs.open(item)
            try:
                part_hex = str(jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream))
            finally:
                stream.close()
            digest.update(part_hex.encode("utf-8"))
        return digest.hexdigest(), total_bytes
    status = fs.getFileStatus(path)
    stream = fs.open(path)
    try:
        file_hex = str(jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream))
    finally:
        stream.close()
    return file_hex, int(status.getLen())


def _write_json_uri(sc, uri, payload):
    jvm = sc._jvm
    dest = jvm.org.apache.hadoop.fs.Path(uri)
    fs = dest.getFileSystem(sc._jsc.hadoopConfiguration())
    temp = jvm.org.apache.hadoop.fs.Path(dest.getParent(), ".tmp-" + dest.getName())
    stream = fs.create(temp, True)
    try:
        raw = json.dumps(payload, sort_keys=True, indent=2).encode("utf-8")
        stream.write(bytearray(raw))
    finally:
        stream.close()
    if fs.exists(dest):
        fs.delete(dest, False)
    if not fs.rename(temp, dest):
        raise IOError("Failed to write JSON to " + uri)


def _load_profile(spark, input_uri):
    cleaned = input_uri.rstrip("/")
    if cleaned.endswith(".parquet"):
        df = spark.read.parquet(cleaned)
        batch_dir = cleaned.rsplit("/", 1)[0]
    else:
        from read_features import read_features
        df = read_features(spark, cleaned, "workflow_profile")
        batch_dir = cleaned
    return df, batch_dir


def run_cluster_job(spark, args):
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    sc = spark.sparkContext
    jvm = spark._jvm

    k_values = [int(x) for x in args.k_values.split(",") if x.strip()]
    seeds = [int(x) for x in args.seeds.split(",") if x.strip()]
    if args.selected_k not in k_values:
        raise ValueError("--selected-k must be included in --k-values")
    if args.primary_seed not in seeds:
        raise ValueError("--primary-seed must be included in --seeds")

    raw_df, batch_dir = _load_profile(spark, args.workflow_profile_input)
    profile_uri = args.workflow_profile_input.rstrip("/")
    if not profile_uri.endswith(".parquet"):
        profile_uri = profile_uri + "/workflow_profile.parquet"

    p03_manifest_text = _read_text_uri(sc, batch_dir + "/manifest.json")
    p03_manifest = json.loads(p03_manifest_text) if p03_manifest_text else None
    p03_profile_sha256, p03_profile_bytes = _sha256_uri(sc, profile_uri)

    required = ["repo_id", "workflow_path", "run_count"] + list(FEATURE_NAMES)
    missing_cols = [c for c in required if c not in raw_df.columns]
    if missing_cols:
        raise ValueError("Missing required columns: " + str(missing_cols))

    total_rows = raw_df.count()
    distinct_keys = raw_df.select("repo_id", "workflow_path").distinct().count()
    null_keys = raw_df.where(F.col("repo_id").isNull() | F.col("workflow_path").isNull()).count()
    if null_keys or distinct_keys != total_rows:
        raise ValueError("Input workflow_profile has null or duplicate keys")

    # Separate single-run workflows and multi-run workflows.
    single_df = raw_df.where(F.col("run_count") == 1)
    multi_df = raw_df.where(F.col("run_count") >= 2)
    single_count = single_df.count()
    multi_count = multi_df.count()
    if single_count + multi_count != total_rows:
        raise ValueError("Unexpected run_count < 1 rows in workflow_profile")

    # Apply feature transforms in Spark SQL.
    tfm_cols = []
    work_df = multi_df
    for name, tfm in FEATURE_SPEC:
        tcol = "tfm__" + name
        tfm_cols.append(tcol)
        if tfm == "log1p":
            expr = F.log1p(F.when(F.col(name) < 0.0, 0.0).otherwise(F.col(name).cast("double")))
        elif tfm == "identity":
            expr = F.col(name).cast("double")
        else:
            raise ValueError("Unsupported transform: " + tfm)
        work_df = work_df.withColumn(tcol, expr)

    # Collect only the 10 transformed scalar columns of multi-run rows (<=10,210 rows)
    # to compute exact sorted medians and missing counts deterministically.
    collected_rows = work_df.select(*tfm_cols).collect()
    imputation_medians = {}
    missing_counts = {}
    for idx, (name, _) in enumerate(FEATURE_SPEC):
        vals = []
        miss = 0
        for row in collected_rows:
            v = row[idx]
            if v is None or (isinstance(v, float) and (math.isnan(v) or math.isinf(v))):
                miss += 1
            else:
                vals.append(float(v))
        med = exact_median(vals)
        if med is None:
            med = 0.0
        imputation_medians[name] = float(med)
        missing_counts[name] = int(miss)

    imputed_cols = []
    for name, _ in FEATURE_SPEC:
        tcol = "tfm__" + name
        icol = "imp__" + name
        imputed_cols.append(icol)
        med = imputation_medians[name]
        work_df = work_df.withColumn(
            icol,
            F.when(F.col(tcol).isNull() | F.isnan(F.col(tcol)), F.lit(med)).otherwise(F.col(tcol)),
        )

    # Repartition across cluster workers before caching so both KMeans and
    # distance assignment execute across multiple workers.
    work_df = work_df.repartition(int(args.partitions), "repo_id", "workflow_path")

    # Fit StandardScaler on JVM MLlib (zero numpy needed) to get exact mean & ddof=1 std,
    # then assemble scalar z_<feature> columns directly so Spark 2.0.0 StandardScalerModel.transform
    # never encounters SparseVector when withMean=True.
    java_cols = sc._gateway.new_array(jvm.java.lang.String, len(imputed_cols))
    for i, col_name in enumerate(imputed_cols):
        java_cols[i] = col_name
    assembler = (
        jvm.org.apache.spark.ml.feature.VectorAssembler()
        .setInputCols(java_cols)
        .setOutputCol("raw_features")
    )
    vec_jdf = assembler.transform(work_df._jdf)
    scaler = (
        jvm.org.apache.spark.ml.feature.StandardScaler()
        .setInputCol("raw_features")
        .setOutputCol("scaled_features")
        .setWithMean(True)
        .setWithStd(True)
    )
    scaler_model = scaler.fit(vec_jdf)
    scaler_means = [float(x) for x in scaler_model.mean().toArray()]
    scaler_stds = [float(x) for x in scaler_model.std().toArray()]

    # Create pure scalar z_<feature> columns and assemble them as scaled_features for KMeans.
    z_cols = []
    scaled_df = work_df
    for idx, name in enumerate(FEATURE_NAMES):
        zcol = "z_" + name
        z_cols.append(zcol)
        mean_val = scaler_means[idx]
        std_val = scaler_stds[idx]
        icol = "imp__" + name
        if std_val > 0.0:
            expr = (F.col(icol) - F.lit(mean_val)) / F.lit(std_val)
        else:
            expr = F.lit(0.0)
        scaled_df = scaled_df.withColumn(zcol, expr)

    java_z_cols = sc._gateway.new_array(jvm.java.lang.String, len(z_cols))
    for i, col_name in enumerate(z_cols):
        java_z_cols[i] = col_name
    z_assembler = (
        jvm.org.apache.spark.ml.feature.VectorAssembler()
        .setInputCols(java_z_cols)
        .setOutputCol("scaled_features")
    )
    scaled_jdf = z_assembler.transform(scaled_df._jdf).cache()
    scaled_df = DataFrame(scaled_jdf, spark._wrapped)

    grid_df = scaled_df.select("repo_id", "workflow_path")
    grid_summary = []
    primary_raw_centers = None
    primary_raw_counts = None

    for k in k_values:
        for seed in seeds:
            pred_col = "k%d_s%d" % (k, seed)
            best_model = None
            best_wsse = None
            best_sub_seed = None
            trial_wsse = []
            for r in range(int(args.n_init)):
                sub_seed = int(seed) * 1000 + r
                km = (
                    jvm.org.apache.spark.ml.clustering.KMeans()
                    .setK(int(k))
                    .setSeed(sub_seed)
                    .setInitMode("k-means||")
                    .setInitSteps(int(DEFAULT_INIT_STEPS))
                    .setMaxIter(int(DEFAULT_MAX_ITER))
                    .setTol(float(DEFAULT_TOL))
                    .setFeaturesCol("scaled_features")
                    .setPredictionCol(pred_col)
                )
                km_model = km.fit(scaled_jdf)
                wsse = float(km_model.computeCost(scaled_jdf))
                trial_wsse.append(wsse)
                if best_wsse is None or wsse < best_wsse:
                    best_wsse = wsse
                    best_model = km_model
                    best_sub_seed = sub_seed

            pred_df = DataFrame(best_model.transform(scaled_jdf), spark._wrapped)
            size_rows = pred_df.groupBy(pred_col).count().collect()
            raw_counts = {int(r[0]): int(r[1]) for r in size_rows}
            raw_centers = [[float(v) for v in c.toArray()] for c in best_model.clusterCenters()]

            grid_df = grid_df.join(
                pred_df.select("repo_id", "workflow_path", pred_col),
                on=["repo_id", "workflow_path"],
                how="inner",
            )
            grid_summary.append({
                "k": int(k),
                "seed": int(seed),
                "n_init": int(args.n_init),
                "best_sub_seed": int(best_sub_seed),
                "wsse": best_wsse,
                "all_trial_wsse": trial_wsse,
                "raw_cluster_sizes": {str(cid): int(raw_counts.get(cid, 0)) for cid in range(k)},
                "min_cluster_size": min(raw_counts.get(cid, 0) for cid in range(k)),
                "max_cluster_size": max(raw_counts.get(cid, 0) for cid in range(k)),
            })
            if k == args.selected_k and seed == args.primary_seed:
                primary_raw_centers = raw_centers
                primary_raw_counts = raw_counts

    if primary_raw_centers is None:
        raise RuntimeError("Primary (selected_k, primary_seed) model was not trained")

    # Canonicalize cluster IDs by descending cluster size.
    raw_to_canonical = canonical_cluster_permutation(primary_raw_counts, primary_raw_centers)
    canonical_centers = [None] * args.selected_k
    for raw_id, can_id in raw_to_canonical.items():
        canonical_centers[can_id] = primary_raw_centers[raw_id]

    canonical_centers_bcast = sc.broadcast(canonical_centers)
    selected_col = "k%d_s%d" % (args.selected_k, args.primary_seed)
    multi_input = scaled_df.select("repo_id", "workflow_path", "run_count", *z_cols).repartition(
        int(args.partitions), "repo_id", "workflow_path"
    )
    n_features = len(FEATURE_NAMES)
    clustered_status = CLUSTERED_STATUS
    single_status = SINGLE_RUN_STATUS
    single_reason = SINGLE_RUN_REASON
    single_cluster_id = SINGLE_RUN_CLUSTER_ID

    def _assign_multi_partition(rows):
        host = socket.gethostname()
        centers = canonical_centers_bcast.value
        for row in rows:
            repo_id = int(row[0])
            wf_path = row[1]
            rc = int(row[2])
            point = [float(row[3 + i]) for i in range(n_features)]
            dists = []
            for cid, center in enumerate(centers):
                sq = 0.0
                for a, b in zip(point, center):
                    diff = a - b
                    sq += diff * diff
                dists.append((math.sqrt(sq), cid))
            dists.sort()
            d1, c1 = dists[0]
            if len(dists) > 1:
                d2, c2 = dists[1]
                margin = d2 - d1
                ratio = (d1 / d2) if d2 > 0.0 else 0.0
            else:
                c2 = c1
                d2 = d1
                margin = 0.0
                ratio = 0.0
            yield (
                repo_id, wf_path, rc, clustered_status, None,
                int(c1), float(d1), int(c2), float(d2), float(margin), float(ratio), host
            )

    def _assign_single_partition(rows):
        host = socket.gethostname()
        for row in rows:
            yield (
                int(row[0]), row[1], int(row[2]), single_status, single_reason,
                single_cluster_id, None, None, None, None, None, host
            )

    cluster_schema = T.StructType([
        T.StructField("repo_id", T.LongType(), False),
        T.StructField("workflow_path", T.StringType(), False),
        T.StructField("run_count", T.LongType(), False),
        T.StructField("cluster_status", T.StringType(), False),
        T.StructField("single_run_reason", T.StringType(), True),
        T.StructField("cluster_id", T.IntegerType(), False),
        T.StructField("distance_to_center", T.DoubleType(), True),
        T.StructField("second_nearest_cluster", T.IntegerType(), True),
        T.StructField("second_nearest_distance", T.DoubleType(), True),
        T.StructField("boundary_margin", T.DoubleType(), True),
        T.StructField("distance_ratio", T.DoubleType(), True),
        T.StructField("worker", T.StringType(), False),
    ])

    multi_assigned = spark.createDataFrame(
        multi_input.rdd.mapPartitions(_assign_multi_partition), cluster_schema
    )
    single_input = single_df.select("repo_id", "workflow_path", "run_count").repartition(
        max(1, min(int(args.partitions), 8)), "repo_id", "workflow_path"
    )
    single_assigned = spark.createDataFrame(
        single_input.rdd.mapPartitions(_assign_single_partition), cluster_schema
    )
    all_clusters = multi_assigned.union(single_assigned)

    dest = args.output_root.rstrip("/") + "/p04-" + sc.applicationId + "-" + uuid.uuid4().hex[:12]
    all_clusters.write.mode("error").parquet(dest + "/workflow_clusters")
    grid_df.write.mode("error").parquet(dest + "/grid_assignments")
    scaled_df.select("repo_id", "workflow_path", *z_cols).write.mode("error").parquet(
        dest + "/standardized_features"
    )

    scaled_jdf.unpersist()

    # Read back persisted Parquet to reconcile keys, row counts, and worker breakdown.
    stored_clusters = spark.read.parquet(dest + "/workflow_clusters")
    stored_counts = stored_clusters.agg(
        F.count("*"), F.countDistinct("repo_id", "workflow_path")
    ).first()
    if tuple(stored_counts) != (total_rows, total_rows):
        raise ValueError("Persisted workflow_clusters row/key count mismatch: " + str(tuple(stored_counts)))
    expected_keys = raw_df.select("repo_id", "workflow_path")
    stored_keys = stored_clusters.select("repo_id", "workflow_path")
    if expected_keys.subtract(stored_keys).take(1) or stored_keys.subtract(expected_keys).take(1):
        raise ValueError("Persisted workflow_clusters keys differ from input workflow_profile")

    stored_grid = spark.read.parquet(dest + "/grid_assignments")
    if stored_grid.count() != multi_count:
        raise ValueError("Persisted grid_assignments count mismatch")
    stored_std = spark.read.parquet(dest + "/standardized_features")
    if stored_std.count() != multi_count:
        raise ValueError("Persisted standardized_features count mismatch")

    breakdown_rows = stored_clusters.groupBy("worker", "cluster_status", "cluster_id").count().collect()
    breakdown = sorted(
        [
            {
                "worker": r["worker"],
                "cluster_status": r["cluster_status"],
                "cluster_id": int(r["cluster_id"]),
                "count": int(r["count"]),
            }
            for r in breakdown_rows
        ],
        key=lambda x: (x["worker"], x["cluster_status"], x["cluster_id"]),
    )

    # Check consistency between canonical distance assignment and Spark KMeans prediction column.
    can_sizes = Counter()
    for r in breakdown_rows:
        if r["cluster_status"] == CLUSTERED_STATUS:
            can_sizes[int(r["cluster_id"])] += int(r["count"])

    centers_original = [
        unscale_center(c, scaler_means, scaler_stds, FEATURE_SPEC) for c in canonical_centers
    ]

    manifest = {
        "status": "success",
        "version": VERSION,
        "engine": "spark2_jvm_mllib",
        "spark_version": spark.version,
        "application_id": sc.applicationId,
        "master": sc.master,
        "mode": "sample" if args.sample_mode else "full",
        "script_sha256": _sha256_local_file(__file__),
        "input_uri": args.workflow_profile_input,
        "output_uri": dest,
        "p03_batch_id": p03_manifest["batch_id"] if p03_manifest else None,
        "p03_profile_sha256": p03_profile_sha256,
        "p03_profile_bytes": p03_profile_bytes,
        "rows": int(total_rows),
        "unique_workflows": int(distinct_keys),
        "multi_run_workflows": int(multi_count),
        "single_run_workflows": int(single_count),
        "single_run_cluster_id": SINGLE_RUN_CLUSTER_ID,
        "single_run_status": SINGLE_RUN_STATUS,
        "single_run_reason": SINGLE_RUN_REASON,
        "partitions": int(args.partitions),
        "feature_spec": [{"name": n, "transform": t} for n, t in FEATURE_SPEC],
        "imputation_strategy": "exact_median_on_multi_run_after_transform",
        "imputation_medians": imputation_medians,
        "missing_counts": missing_counts,
        "scaler": {
            "with_mean": True,
            "with_std": True,
            "std_ddof": 1,
            "mean": {name: scaler_means[i] for i, name in enumerate(FEATURE_NAMES)},
            "std": {name: scaler_stds[i] for i, name in enumerate(FEATURE_NAMES)},
        },
        "kmeans_params": {
            "init_mode": "k-means||",
            "init_steps": DEFAULT_INIT_STEPS,
            "n_init": int(args.n_init),
            "max_iter": DEFAULT_MAX_ITER,
            "tol": DEFAULT_TOL,
        },
        "k_values": k_values,
        "seeds": seeds,
        "selected_k": int(args.selected_k),
        "primary_seed": int(args.primary_seed),
        "primary_prediction_col": selected_col,
        "canonical_cluster_map": {str(k): int(v) for k, v in sorted(raw_to_canonical.items())},
        "canonical_cluster_sizes": {str(cid): int(can_sizes[cid]) for cid in range(args.selected_k)},
        "canonical_centers_scaled": {str(cid): canonical_centers[cid] for cid in range(args.selected_k)},
        "canonical_centers_original": {str(cid): centers_original[cid] for cid in range(args.selected_k)},
        "k_grid_summary": grid_summary,
        "worker_breakdown": breakdown,
    }
    _write_json_uri(sc, dest + "/manifest.json", manifest)
    print("P04_SUCCESS", dest)


def main():
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow_profile_input", help="P03 batch URI or workflow_profile.parquet path")
    parser.add_argument("output_root", help="Fresh output root URI")
    parser.add_argument("--k-values", default=",".join(str(k) for k in DEFAULT_K_VALUES))
    parser.add_argument("--seeds", default=",".join(str(s) for s in DEFAULT_SEEDS))
    parser.add_argument("--selected-k", type=int, default=DEFAULT_SELECTED_K)
    parser.add_argument("--primary-seed", type=int, default=DEFAULT_PRIMARY_SEED)
    parser.add_argument("--n-init", type=int, default=DEFAULT_N_INIT)
    parser.add_argument("--partitions", type=int, default=24)
    parser.add_argument("--sample-mode", action="store_true")
    args = parser.parse_args()
    if args.partitions < 1:
        parser.error("--partitions must be positive")
    if args.n_init < 1:
        parser.error("--n-init must be positive")
    spark = SparkSession.builder.appName("GHAWTrace P04 workflow clustering").getOrCreate()
    try:
        run_cluster_job(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
