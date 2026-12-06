#!/usr/bin/env bash
# Run on the course Spark driver, inside a fresh directory created by replay.py.
set -euo pipefail
export LC_ALL=C TZ=UTC PYSPARK_PYTHON=/usr/bin/python PYSPARK_DRIVER_PYTHON=/usr/bin/python
NN=${P08_NAMENODE:-hdfs://10.176.62.230:9000}
MASTER=${P08_MASTER:-spark://10.176.62.226:7077}
BASE="$NN/data/ghawtrace/${PWD##*/}"
HDFS=/opt/hadoop/bin/hdfs
submit() {
  /opt/spark/bin/spark-submit --master "$MASTER" --deploy-mode client \
    --executor-cores 2 --executor-memory 1536m --conf spark.cores.max=12 \
    --conf spark.locality.wait=0s --conf "spark.hadoop.fs.defaultFS=$NN" \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC "$@"
}
local_read() {
  /opt/spark/bin/spark-submit --master 'local[1]' --conf "spark.hadoop.fs.defaultFS=$NN" \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC "$@"
}
p02_uri() {
  python -c 'import json;print(json.load(open("clean.json"))["batch_token"])'
}
case "${1:?stage required}" in
  clean)
    "$HDFS" dfs -mkdir "$BASE"
    "$HDFS" dfs -put snappy "$BASE/input"
    submit --conf spark.sql.shuffle.partitions=36 ghawtrace/p02/clean_runs.py "$BASE/input" "$BASE/clean" clean.json
    "$HDFS" dfs -get "$BASE/clean/batches/$(p02_uri)" clean
    ;;
  profile)
    submit --conf spark.sql.shuffle.partitions=24 ghawtrace/p03/spark_profile.py "$BASE/clean/batches/$(p02_uri)" "$BASE/spark-profile"
    "$HDFS" dfs -get "$BASE/spark-profile" spark-profile
    ;;
  score)
    submit --conf spark.sql.shuffle.partitions=24 ghawtrace/p05/score_runs.py "$BASE/clean/batches/$(p02_uri)" "$BASE/score" --partitions 24 | tee score.out
    uri=$(awk '$1=="P05_SUCCESS"{print $2}' score.out)
    test -n "$uri"
    "$HDFS" dfs -get "$uri" scores
    ;;
  read-profile)
    id=$(python -c 'import json;print(json.load(open("features/manifest.json"))["batch_id"])')
    local_read --py-files ghawtrace/p02/clean_runs.py,ghawtrace/p03/read_features.py \
      ghawtrace/p08/read_profile_tables.py "$BASE/$id" features-source.json > features-readback.log
    ;;
  cluster)
    id=$(python -c 'import json;print(json.load(open("features/manifest.json"))["batch_id"])')
    "$HDFS" dfs -put features "$BASE/$id"
    bash ghawtrace/p08/cluster.sh read-profile
    for mode in full repeat; do
      grid=(--k-values 4,5,6,7,8 --seeds 42,102,202)
      partitions=24
      if [ "$mode" = repeat ]; then grid=(--k-values 6 --seeds 42); partitions=17; fi
      submit --conf "spark.sql.shuffle.partitions=$partitions" \
        --py-files source.zip,ghawtrace/p03/read_features.py,ghawtrace/p02/clean_runs.py ghawtrace/p04/spark_cluster.py \
        "$BASE/$id" "$BASE/clusters-$mode" "${grid[@]}" --selected-k 6 --primary-seed 42 --n-init 5 --partitions "$partitions" | tee "clusters-$mode.out"
      uri=$(awk '$1=="P04_SUCCESS"{print $2}' "clusters-$mode.out")
      test -n "$uri"
      "$HDFS" dfs -get "$uri" "clusters-$mode"
      if [ "$mode" = full ]; then
        local_read ghawtrace/p04/read_clusters.py "$uri" > clusters-readback.log
      fi
    done
    ;;
  *) exit 2 ;;
esac
