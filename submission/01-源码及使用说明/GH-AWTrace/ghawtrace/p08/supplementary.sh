#!/usr/bin/env bash
# Run from the same node1 work directory that produced clean.json and score.out.
set -euo pipefail
export LC_ALL=C TZ=UTC PYSPARK_PYTHON=/usr/bin/python PYSPARK_DRIVER_PYTHON=/usr/bin/python
NN=${P08_NAMENODE:-hdfs://10.176.62.230:9000}
MASTER=${P08_MASTER:-spark://10.176.62.226:7077}
BASE="$NN/data/ghawtrace/${PWD##*/}"
CLEAN=$(python -c 'import json; print(json.load(open("clean.json"))["clean_path"])')
TOKEN=$(python -c 'import json; print(json.load(open("clean.json"))["batch_token"])')
[[ "$CLEAN" == "$BASE/clean/batches/$TOKEN/runs_clean" ]]
SCORES=$(awk '$1=="P05_SUCCESS" {print $2; n++} END {if(n!=1) exit 1}' score.out)
[[ "$SCORES" == "$BASE/score/p05-"* ]]
DEST=$(mktemp -d ./supplement.XXXXXXXX)
OUT="$BASE/${DEST##*/}"
/opt/hadoop/bin/hdfs dfs -mkdir "$OUT"
for n in 24 200; do
  /opt/spark/bin/spark-submit --master "$MASTER" --deploy-mode client \
    --executor-cores 2 --executor-memory 1536m --conf spark.cores.max=12 \
    --conf spark.locality.wait=0s --conf "spark.hadoop.fs.defaultFS=$NN" \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC \
    --conf "spark.sql.shuffle.partitions=$n" ghawtrace/p02/partition_bench.py \
    "partition-p$n" "$CLEAN" "$OUT/p$n" "$DEST/p$n.json" > "$DEST/p$n.log" 2>&1
done
/opt/spark/bin/spark-submit --master 'local[1]' --conf "spark.hadoop.fs.defaultFS=$NN" \
  --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
  ghawtrace/p08/read_scores.py read "$SCORES" "$TOKEN" "$DEST/scores-readback.json" > "$DEST/scores-readback.log" 2>&1
python ghawtrace/p08/read_scores.py compare clean.json "$DEST"
printf 'P08_SUPPLEMENT %s\n' "$DEST"
