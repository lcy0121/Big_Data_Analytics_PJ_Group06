# -*- coding: utf-8 -*-
"""Read the four P03 tables and fingerprint their exact HDFS inputs in one Spark 2 application."""
from __future__ import print_function

import json
import sys


def main():
    from pyspark.sql import SparkSession, functions as F

    if len(sys.argv) != 3:
        raise SystemExit("usage: read_profile_tables.py HDFS_FEATURE_BATCH SOURCE_REPORT")
    uri = sys.argv[1].rstrip("/")
    spark = SparkSession.builder.appName("P08 P03 HDFS consumer and input provenance").getOrCreate()
    try:
        # Spark 2 adds standalone --py-files modules to the driver after context startup.
        from read_features import TIMESTAMPS, read_features
        sc = spark.sparkContext
        jvm = sc._jvm
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(sc._jsc.hadoopConfiguration())

        def digest(name):
            stream = fs.open(jvm.org.apache.hadoop.fs.Path(path, name))
            try:
                return str(jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream))
            finally:
                stream.close()

        receipt = {"uri": uri, "application_id": sc.applicationId, "spark_version": spark.version,
                   "manifest_sha256": digest("manifest.json"), "tables": {}, "readback": {}}
        for name, clocks in sorted(TIMESTAMPS.items()):
            filename = name + ".parquet"
            receipt["tables"][filename] = digest(filename)
            frame = read_features(spark, uri, name)
            types = dict(frame.dtypes)
            if any(types[c] != "timestamp" for c in clocks):
                raise ValueError("A P03 time field was not restored on the Spark consumer")
            stats = [F.count("*").alias("rows")]
            for c in clocks:
                stats.extend([F.min(c).cast("string").alias(c + "_min"),
                              F.max(c).cast("string").alias(c + "_max")])
            result = frame.agg(*stats).first().asDict()
            receipt["readback"][name] = result
            print("P03_TABLE", name, json.dumps(result, sort_keys=True))
        with open(sys.argv[2], "w") as stream:
            json.dump(receipt, stream, sort_keys=True, indent=2)
            stream.write("\n")
        print("P03_SOURCE", json.dumps(receipt, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
