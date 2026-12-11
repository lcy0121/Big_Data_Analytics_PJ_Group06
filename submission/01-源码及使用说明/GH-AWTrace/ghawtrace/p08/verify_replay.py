"""Independently reconcile a complete P08 replay export using local read-only DuckDB queries."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import gzip
import hashlib
import json
import re
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p03.read_features import TIMESTAMPS
from ghawtrace.p05 import backtest
from ghawtrace.p05 import lifecycle_pipeline as detector
from ghawtrace.p08.read_scores import CLOCKS, compare as compare_supplement

WORKERS = {"node2", "node3", "node4"}


def need(condition, message):
    if not condition:
        raise ValueError(message)


def load(path, successful=False):
    record = json.loads(path.read_text(encoding="utf-8"))
    if successful:
        need(record.get("status") == "success", f"Unsuccessful stage: {path}")
    return record


def batch(parent):
    opts = sorted(parent.glob("*/manifest.json"))
    need(len(opts) == 1, f"Expected one batch in {parent}, found {len(opts)}")
    manifest = load(opts[0], True)
    need(manifest["batch_id"] == opts[0].parent.name, f"Invalid batch identity: {parent}")
    return opts[0].parent, manifest


def view(db, name, path):
    # read_parquet accepts the local filename as data; view names are fixed by the implementation.
    files = sorted(path.glob("*.parquet")) if path.is_dir() else [path]
    need(files and all(f.is_file() for f in files), f"Missing Parquet input: {path}")
    db.read_parquet([str(f) for f in files], hive_partitioning=False).create_view(name)
    return files


def unique(db, table, keys):
    row = db.execute(f"SELECT count(*),count(DISTINCT ({','.join(keys)})),count(*) FILTER (WHERE " +
                     " OR ".join(f"{key} IS NULL" for key in keys) + f") FROM {table}").fetchall()[0]
    need(row[0] == row[1] and row[2] == 0, f"Duplicate or null keys: {table}")
    return row[0]


def same_rows(db, left, right, message):
    # EXCEPT ALL checks both multiplicity and values, including SQL nulls.
    query = (f"WITH a AS ({left}), b AS ({right}) SELECT 1 FROM "
             "((SELECT * FROM a EXCEPT ALL SELECT * FROM b) UNION ALL "
             "(SELECT * FROM b EXCEPT ALL SELECT * FROM a)) delta LIMIT 1")
    need(not db.execute(query).fetchall(), message)


def profile_workers(folder, report):
    counts, partitions = Counter(), defaultdict(set)
    parts = sorted(folder.glob("part-*.gz"))
    for part in parts:
        partition = int(part.stem.removeprefix("part-"))
        with gzip.open(part, "rt", encoding="utf-8") as stream:
            for line in stream:
                row = json.loads(line)
                need(row["partition"] == partition and row["batch_token"] == report["p02_batch"] and
                     row["application_id"] == report["application_id"], "Spark profile partition provenance")
                counts[row["worker"]] += 1
                partitions[row["worker"]].add(partition)
    measured = {worker: {"partitions": sorted(partitions[worker]), "workflows": n} for worker,n in counts.items()}
    need(set(counts) == WORKERS and measured == report["workers"] and sum(counts.values()) == report["workflows"],
         "Spark profile Worker contributions differ from P03")
    return measured


def markers(path, prefix):
    return [line[len(prefix):] for line in path.read_text(encoding="utf-8").splitlines() if line.startswith(prefix)]


def verify_transcode(db, root, index, raw_runs=None):
    folder = root / "snappy"
    receipt = load(folder / "_conversion_manifest.json")
    upstream = {r["path"][5:]: r["sha256"] for r in index["inputs"] if r["path"].startswith("runs/")}
    rows = receipt["shards"]
    names = {r["name"] for r in rows}
    actual_names = {p.name for p in folder.glob("*.parquet")}
    need(receipt["limit"] is None and len(rows) == receipt["shard_count"] == len(names) and
         names == actual_names == set(upstream), "RAW/Snappy dataset members differ")
    if raw_runs is not None:
        raw_runs = Path(raw_runs)
        need({p.name for p in raw_runs.glob("*.parquet")} == names, "Original RAW members differ")
    for item in rows:
        name = item["name"]
        path = folder / name
        need(item["source_sha256"] == upstream[name] and sha256_file(path) == item["output_sha256"],
             f"RAW/Snappy shard fingerprint differs: {name}")
        metadata = pq.ParquetFile(path).metadata
        need(all(metadata.row_group(i).column(j).compression == "SNAPPY"
                 for i in range(metadata.num_row_groups) for j in range(metadata.num_columns)),
             f"Converted shard is not Snappy: {name}")
        if raw_runs is not None:
            need(sha256_file(raw_runs / name) == item["source_sha256"], f"Original RAW fingerprint differs: {name}")
    view(db, "converted_input", folder)
    same_rows(db, "SELECT * FROM raw", "SELECT * FROM converted_input", "Snappy data differ from the P01 projection")
    need(receipt["total_rows"] == index["outputs"]["runs_input.parquet"]["rows"], "Snappy/P01 run count")
    return {"shards":len(names), "rows":receipt["total_rows"], "manifest_sha256":sha256_file(folder / "_conversion_manifest.json"),
            "original_raw_rehashed":raw_runs is not None}


def verify_feature_source(root, folder, p03_report):
    receipt = load(root / "features-source.json")
    expected = {name: meta["sha256"] for name, meta in p03_report["outputs"].items()}
    log = markers(root / "features-readback.log", "P03_SOURCE ")
    need(len(log) == 1 and json.loads(log[0]) == receipt and receipt["application_id"],
         "P03 Spark source marker does not match its application receipt")
    uri = receipt["uri"].rstrip("/")
    need(set(expected) == {n + ".parquet" for n in TIMESTAMPS} and uri.startswith("hdfs://") and uri.rsplit("/", 1)[-1] == folder.name and
         receipt["manifest_sha256"] == sha256_file(folder / "manifest.json") and
         receipt["tables"] == expected, "HDFS P03 source URI, manifest or four table hashes differ")
    return receipt


def verify_structure(db, root, raw_runs=None):
    p01, m1 = batch(root/"p01")
    p03, m3 = batch(root/"p03")
    clean_mark = load(root/"clean/_SUCCESS")
    report = load(root/"p03-report.json", True)
    coverage = load(root/"coverage.json", True)
    identity = json.dumps({"inputs":m1["inputs"], "parameters":m1["parameters"]},
                          sort_keys=True).encode()
    need(m1["batch_id"] == "full-" + hashlib.sha256(identity).hexdigest(), "P01 raw manifest does not reproduce its batch id")
    need(m1["parameters"]["mode"] == "full" and m1["batch_id"] == coverage["p01_batch"], "P01/coverage lineage")
    need(m3["batch_id"] == report["p03_batch"] and clean_mark["batch_token"] == report["p02_batch"],
         "P02/P03 batch lineage")
    for name in ("runs_input.parquet", "attempt_index.parquet"):
        need(sha256_file(p01/name) == coverage["input_sha256"][name], f"P01 bytes differ from coverage: {name}")
    view(db, "raw", p01/"runs_input.parquet")
    transcode = verify_transcode(db, root, m1, raw_runs)
    hdfs = verify_feature_source(root, p03, report)
    view(db, "attempts", p01/"attempt_index.parquet")
    clean_files = view(db, "clean", root/"clean/runs_clean")
    inventory = {f.name:sha256_file(f) for f in clean_files}
    clean_sha = hashlib.sha256(json.dumps(inventory, sort_keys=True).encode()).hexdigest()
    need(clean_sha == report["clean_inventory_sha256"] and len(clean_files) == report["input_shards"] and
         inventory == {item["path"]:item["sha256"] for item in m3["inputs"]}, "P02 clean shard fingerprint")
    nraw = unique(db,"raw",["run_id"])
    nclean = unique(db,"clean",["run_id"])
    need(nraw == m1["outputs"]["runs_input.parquet"]["rows"] == clean_mark["total_input_rows"] and
         nclean == clean_mark["retained_rows"] == nraw and clean_mark["reconciled_equals_input"] and
         clean_mark["quarantined_rows"] == 0, "Fixed course input or quarantine count mismatch")
    identity = "run_id,repo_id,workflow_path,created_at,updated_at,status,conclusion,run_attempts,event"
    same_rows(db,f"SELECT {identity} FROM raw",f"SELECT {identity} FROM clean","P01/P02 changed source fields")
    nattempt = unique(db,"attempts",["run_id","attempt"])
    ntotal, covered, repos, workflows = db.execute("""
        SELECT count(*),count(DISTINCT a.run_id),count(DISTINCT a.repo_id),
               count(DISTINCT (r.repo_id,r.workflow_path)) FROM attempts a
        JOIN raw r ON r.run_id=a.run_id AND r.repo_id=a.repo_id
        WHERE a.archive_bytes>0 AND a.attempt>=1""").fetchall()[0]
    totals = coverage["totals"]
    need(ntotal == nattempt == m1["outputs"]["attempt_index.parquet"]["rows"] == totals["zip_members"] and
         nraw == totals["total_runs"] and (covered,repos,workflows) ==
         (totals["covered_runs"],totals["covered_repos"],totals["covered_workflows"]), "P01/P02 archive denominator")
    grouped = db.execute("""
        SELECT substr(r.created_at,1,7),r.event,count(*),count(c.run_id)
        FROM raw r LEFT JOIN (SELECT DISTINCT repo_id,run_id FROM attempts) c USING(repo_id,run_id)
        GROUP BY 1,2""").fetchall()
    expected = {(r["month"],r["event"],r["total_runs"],r["covered_runs"]) for r in coverage["by_utc_month_event"]}
    need(set(grouped) == expected, "Per UTC creation month and event coverage differs")
    counts = {}
    for name, keys in {"workflow_profile":["repo_id","workflow_path"],"workflow_week":["repo_id","workflow_path","week_start_utc"],
                       "workflow_event_mix":["repo_id","workflow_path","event"],"workflow_asof":["repo_id","workflow_path","cutoff_id"]}.items():
        file = p03/(name+".parquet")
        view(db,name,file)
        counts[name] = unique(db,name,keys)
        actual = {"bytes":file.stat().st_size,"rows":counts[name],"sha256":sha256_file(file)}
        need(actual == report["outputs"][file.name] and all(m3["outputs"][file.name][k] == actual[k] for k in ("bytes","rows")),
             f"P03 report or manifest differs: {file.name}")
    same_rows(db,"""SELECT repo_id,workflow_path,count(*),count(*) FILTER (WHERE conclusion='skipped'),
              count(*) FILTER (WHERE conclusion='success'),count(*) FILTER (WHERE conclusion='failure')
              FROM clean GROUP BY 1,2""",
              "SELECT repo_id,workflow_path,run_count,skipped_count,success_count,failure_count FROM workflow_profile",
              "Workflow counts or P03 success/failure/skip denominators differ")
    need(not db.execute("""SELECT 1 FROM workflow_profile WHERE
         skipped_rate IS NULL OR abs(skipped_rate - skipped_count::DOUBLE/run_count) > 1e-12 OR
         ((success_count+failure_count=0) <> (failure_rate IS NULL)) OR
         abs(failure_rate - failure_count::DOUBLE/nullif(success_count+failure_count,0)) > 1e-12 LIMIT 1""").fetchall(),
         "Workflow failure or skipping rate uses a different denominator")
    same_rows(db,"SELECT repo_id,workflow_path,date_trunc('week', created_at_utc)::DATE,count(*) FROM clean GROUP BY 1,2,3",
              "SELECT repo_id,workflow_path,week_start_utc,run_count FROM workflow_week WHERE run_count>0",
              "UTC workflow-week counts differ")
    same_rows(db,"SELECT repo_id,workflow_path,coalesce(event,'unknown'),count(*) FROM clean GROUP BY 1,2,3",
              "SELECT repo_id,workflow_path,event,run_count FROM workflow_event_mix","Workflow event counts differ")
    need(not db.execute("""SELECT 1 FROM workflow_asof a LEFT JOIN workflow_profile p USING(repo_id,workflow_path)
                         WHERE p.repo_id IS NULL OR a.window_end_utc<>a.cutoff_utc OR
                         a.window_start_utc>a.cutoff_utc OR a.n_prior_runs>p.run_count LIMIT 1""").fetchall(),
         "As-of history or cutoff differs")
    readback = {}
    for line in markers(root/"features-readback.log","P03_TABLE "):
        name, entry = line.split(" ",1)
        need(name not in readback, "Duplicate P03 readback entry")
        readback[name] = json.loads(entry)
    need(set(readback)==set(TIMESTAMPS) and readback == hdfs["readback"], "Incomplete or inconsistent Spark feature readback")
    for name, fields in TIMESTAMPS.items():
        need(readback[name]["rows"] == counts[name], f"Spark/DuckDB row count differs: {name}")
        for key in fields:
            low, high = db.execute(f"SELECT min({key}),max({key}) FROM {name}").fetchall()[0]
            for suffix, value in (("min",low),("max",high)):
                sparktime = datetime.fromisoformat(readback[name][key+"_"+suffix])
                sparkutc = sparktime.replace(tzinfo=timezone.utc) if sparktime.tzinfo is None else sparktime
                need(sparkutc == value, f"Spark/DuckDB time differs: {name}.{key}_{suffix}")
    return {"transcode":transcode, "hdfs_features":hdfs, "input_files":len(m1["inputs"]), "p01_batch":m1["batch_id"], "p02_batch":report["p02_batch"],"p03_batch":report["p03_batch"],
            "p03_artifacts":report["outputs"],"clean_inventory_sha256":clean_sha,"clean_application":clean_mark["application_id"],
            "p03_application":report["application_id"],"p03_workers":profile_workers(root/"spark-profile",report),
            "runs":nclean,"attempts":nattempt,"archived_runs":covered,"coverage_groups":len(grouped),
            "p03_rows":counts,"p03_readback":readback}


def verify_scores(db, root, source):
    report = load(root/"scores/manifest.json",True)
    files = view(db,"scores",root/"scores/run_scores")
    need(report["scorer_sha256"] == sha256_file(Path(detector.__file__).with_name("score_runs.py")),
         "P05 score artifact was produced from different scoring code")
    n = unique(db,"scores",["run_id"])
    need(n == report["rows"] == report["unique_runs"] == source["runs"] and report["p02_batch"]==source["p02_batch"]
         and report["clean_inventory_sha256"]==source["clean_inventory_sha256"] and report["mode"] == "full",
         "P05 score lineage or count differs")
    same_rows(db,"SELECT run_id,repo_id,workflow_path,created_at_utc FROM scores",
              "SELECT run_id,repo_id,workflow_path,created_at_utc FROM clean","P05 score keys/creation time differ")
    need(not db.execute("""SELECT 1 FROM scores s JOIN clean c USING(run_id)
         WHERE (s.score_at_utc IS NOT NULL AND (s.score_at_utc<>c.updated_at_utc OR s.score_at_utc<s.created_at_utc))
         OR (s.history_end_utc IS NOT NULL AND s.history_end_utc>=s.score_at_utc) LIMIT 1""").fetchall(),
         "P05 update-time or earlier history differs")
    # Recompute the published components from their recorded historical denominators.
    bad = db.execute("""WITH terms AS (
         SELECT *, abs(elapsed_seconds-median_seconds) AS delta,
                greatest(1.0,1.4826*mad_seconds) AS scale FROM scores
         ), expected AS (
         SELECT *, CASE WHEN elapsed_seconds IS NOT NULL AND n_elapsed>=5 THEN delta/(scale+delta) END AS duration,
                CASE WHEN run_attempts IS NOT NULL AND n_attempts>=5
                     THEN (n_attempts-tail_count)::DOUBLE/(n_attempts+1) END AS retry FROM terms
         ) SELECT 1 FROM expected WHERE
            (duration IS NULL)<>(elapsed_score IS NULL) OR abs(duration-elapsed_score)>1e-12 OR
            (retry IS NULL)<>(retry_score IS NULL) OR abs(retry-retry_score)>1e-12 OR
            (score IS NULL)<>(elapsed_score IS NULL AND retry_score IS NULL) OR
            abs(score-greatest(elapsed_score,retry_score))>1e-12 OR
            score_status<>CASE WHEN elapsed_score IS NULL AND retry_score IS NULL THEN 'unscored'
                               WHEN elapsed_score IS NULL OR retry_score IS NULL THEN 'partial' ELSE 'scored' END
         LIMIT 1""").fetchall()
    need(not bad, "P05 MAD, retry-tail or combined score differs")
    grouped = db.execute("SELECT worker,score_status,reason,count(*) FROM scores GROUP BY 1,2,3").fetchall()
    expected = sorted((r["worker"],r["score_status"],r["reason"],r["count"]) for r in report["breakdown"])
    need(sorted(grouped)==expected and {r[0] for r in grouped}==WORKERS,"P05 Worker/status/reason differs")
    workers=Counter()
    for worker, _, _, count in grouped:
        workers[worker] += count
    return {"hdfs_batch":report["output_uri"],"spark_version":report["spark_version"], "parquet_files":len(files), "scorer_sha256":report["scorer_sha256"],
            "score_application":report["application_id"],"workers":dict(workers),"rows":n,"score_worker_groups":len(grouped),
            "score_sha256":hashlib.sha256(json.dumps([[p.name,sha256_file(p)] for p in files]).encode()).hexdigest()}


def verify_clusters(db,root,source):
    report=load(root/"p04-reports/p04_cluster_acceptance.json",True)
    manifest=load(root/"clusters-full/manifest.json",True)
    profile_source = manifest["input_uri"].rstrip("/").removesuffix("/workflow_profile.parquet")
    need(profile_source == source["hdfs_features"]["uri"] and
         manifest["spark_version"] == source["hdfs_features"]["spark_version"],
         "P04 consumed a different HDFS P03 source or Spark version")
    view(db,"clusters",root/"clusters-full/workflow_clusters")
    n=unique(db,"clusters",["repo_id","workflow_path"])
    need(report["p03_batch_id"]==manifest["p03_batch_id"]==source["p03_batch"] and
         report["p03_profile_sha256"]==manifest["p03_profile_sha256"]==source["p03_artifacts"]["workflow_profile.parquet"]["sha256"]
         and report["spark_application_id"]==manifest["application_id"] and
         n==source["p03_rows"]["workflow_profile"]==manifest["rows"]==report["rows"],"P04 profile lineage or output differs")
    same_rows(db,"SELECT repo_id,workflow_path,run_count=1 FROM workflow_profile",
              "SELECT repo_id,workflow_path,cluster_id=-1 FROM clusters","P04 workflow keys or single-run isolation")
    groups=db.execute("SELECT worker,cluster_status,cluster_id,count(*) FROM clusters GROUP BY 1,2,3").fetchall()
    expect=sorted((r["worker"],r["cluster_status"],r["cluster_id"],r["count"]) for r in manifest["worker_breakdown"])
    workers=Counter()
    sizes=Counter()
    for worker,status,cluster,count in groups:
        workers[worker]+=count
        sizes[status,cluster]+=count
    need(sorted(groups)==expect and set(workers)==WORKERS and dict(workers)==report["worker_rows"],"P04 Worker groups")
    lines=markers(root/"clusters-readback.log","P04_READBACK ")
    need(len(lines)==1,"Missing or repeated Spark 2 cluster readback")
    rb=json.loads(lines[0])
    need(rb["status"]=="success" and rb["batch_uri"]==manifest["output_uri"] and rb["p03_batch_id"]==source["p03_batch"]
         and rb["spark_version"]==manifest["spark_version"] and rb["selected_k"]==manifest["selected_k"]
         and rb["rows"]==rb["unique_workflows"]==n and
         {r["worker"]:r["count"] for r in rb["worker_counts"]}==dict(workers) and
         {(r["cluster_status"],r["cluster_id"]):r["count"] for r in rb["cluster_counts"]}==dict(sizes),
         "Spark 2 cluster readback differs from DuckDB")
    grid = load(root/"p04-reports/p04_k_selection.json")
    prototypes = load(root/"p04-reports/p04_prototypes.json")
    need(grid["application_id"] == prototypes["source_application_id"] == manifest["application_id"] and
         grid["p03_batch_id"] == source["p03_batch"] and grid["selected_k"] == prototypes["selected_k"] == rb["selected_k"] and
         prototypes["total_workflows"] == n and {(r["cluster_status"],r["cluster_id"]):r["count"]
            for r in [*prototypes["clusters"], prototypes["isolated_single_run_group"]]} == dict(sizes),
         "P04 grid or prototype counts differ")
    repeat_dir = root/"clusters-repeat"
    repeat = load(repeat_dir/"manifest.json", True)
    recorded = report["repeat_run"]
    view(db, "repeat_clusters", repeat_dir/"workflow_clusters")
    need(repeat["application_id"] == recorded["application_id"] != manifest["application_id"] and
         repeat["output_uri"] == recorded["output_uri"] != manifest["output_uri"] and
         repeat["input_uri"].rstrip("/") == manifest["input_uri"].rstrip("/") and repeat["p03_batch_id"] == source["p03_batch"] and repeat["p03_profile_sha256"] == manifest["p03_profile_sha256"] and
         repeat["selected_k"] == manifest["selected_k"] and repeat["primary_seed"] == manifest["primary_seed"] and
         repeat["rows"] == unique(db,"repeat_clusters",["repo_id","workflow_path"]) == n, "P04 distinct repeat lineage")
    same_rows(db,"SELECT repo_id,workflow_path,cluster_id=-1 FROM clusters",
              "SELECT repo_id,workflow_path,cluster_id=-1 FROM repeat_clusters", "P04 repeat isolation")
    repeat_workers = dict(db.execute("SELECT worker,count(*) FROM repeat_clusters GROUP BY worker").fetchall())
    exact = db.execute("""SELECT count(*) FROM clusters f JOIN repeat_clusters r USING(repo_id,workflow_path)
            WHERE f.cluster_id>=0 AND f.cluster_id=r.cluster_id""").fetchall()[0][0]
    need(set(repeat_workers)==WORKERS and repeat_workers==recorded["worker_rows"] and exact==recorded["exact_canonical_matches"],
         "P04 repeat Workers or canonical membership agreement differs")
    return {"application":manifest["application_id"],"rows":n,"selected_k":rb["selected_k"],
            "workers":dict(workers),"repeat_application":repeat["application_id"], "repeat_workers":repeat_workers,
            "single_run":report["single_run_workflows"],"readback_spark":rb["spark_version"]}


def verify_intervals(db, folder, manifest, report, p03_path, source):
    file = folder / "lifecycle_intervals.parquet"
    need(set(manifest["outputs"]) == {file.name}, "Missing or unexpected T02 data artifact")
    recorded = manifest["outputs"][file.name]
    n = pq.ParquetFile(file).metadata.num_rows
    need(recorded["rows"] == report["rows"] == n and recorded["bytes"] == file.stat().st_size,
         "T02 artifact size or rows differ")
    fields = {k:v for k,v in manifest.items() if k not in ("completed_at_utc","batch_id","outputs")}
    need(all(report.get(k) == v for k,v in fields.items()), "T02 report and batch manifest differ")
    week = "workflow_week.parquet"
    artifact = source["p03_artifacts"][week]
    groups, inventory = detector.read_panel(p03_path)
    need(manifest["config"] == detector.FROZEN_CONFIG and manifest["count_column"] == "run_count" and
         manifest["upstream"]["verified"] and inventory == manifest["inputs"] ==
         [{"path":week,"bytes":artifact["bytes"],"sha256":artifact["sha256"]}], "T02 input panel or frozen config differs")
    current_code = {name:sha256_file(Path(detector.__file__).with_name(name)) for name in detector.CODE_FILES}
    fingerprint = {"inputs":inventory,"count_column":"run_count","config_sha256":detector.config_digest(detector.FROZEN_CONFIG),
                   "code":current_code,"upstream":manifest["upstream"]}
    need(current_code == manifest["code_sha256"] and fingerprint["config_sha256"] == manifest["config_sha256"] and
         manifest["batch_id"] == "p05-lifecycle-" + hashlib.sha256(json.dumps(fingerprint,sort_keys=True).encode()).hexdigest(),
         "T02 batch identity differs from inputs, code or configuration")
    # Rebuild expected rows without trusting any values in the supplied interval file or report.
    found, _ = detector.scan(groups, detector.FROZEN_CONFIG)
    expected = detector.intervals_to_table(found)
    need(report["cases"] == detector._cases(groups, found, detector.FROZEN_CONFIG),
         "T02 report cases differ from the current workflow panel")
    actual = pq.read_table(file)
    need(actual.equals(expected), "T02 interval rows differ from detection on the actual P03 weekly panel")
    canonical = pa.BufferOutputStream()
    pq.write_table(expected, canonical)
    actual_sha = sha256_file(file)
    need(actual_sha == hashlib.sha256(canonical.getvalue()).hexdigest(), "The weekly interval file differs from the saved result")
    need(not db.execute("""SELECT 1 FROM intervals i CROSS JOIN LATERAL (VALUES
            (i.start_week_utc),(i.end_week_utc),(i.alarm_week_utc),(i.recovery_week_utc),
            (i.dormancy_start_week_utc),(i.dormancy_end_week_utc)) t(week)
            LEFT JOIN workflow_week w ON w.repo_id=i.repo_id AND w.workflow_path=i.workflow_path
            AND w.week_start_utc=t.week WHERE t.week IS NOT NULL AND w.repo_id IS NULL LIMIT 1""").fetchall(),
         "T02 interval points outside its workflow weekly panel")
    return {"rows":n,"bytes":file.stat().st_size,"sha256":actual_sha}


def verify_review_verdicts(folder, inputs, report):
    # Judge decisions and hidden sample mappings are separate published inputs, irrespective of the replay batch id.
    official = Path(__file__).resolve().parents[2] / "reports/p05"
    def reference(name):
        return {"file":name,"sha256":sha256_file(official/name)}
    require_prior = {"review":reference("p05_t03_interval_verdicts_v1.csv"),"key":reference("p05_t03_interval_review_key.json")}
    need(inputs["previous_interval_sample"] == require_prior, "T03 prior review sample differs")
    for kind, prefix in (("intervals","interval"),("runs","run")):
        approved = "p05_t03_" + prefix + "_verdicts.csv"
        key = "p05_t03_" + prefix + "_review_key_v2.json"
        need(inputs["verdicts"][kind] == reference(approved) and
             backtest.normalized_sha256_file(folder/("review_"+kind+".csv")) == backtest.normalized_sha256_file(official/approved) and
             load(folder/("review_"+kind+"_key.json")) == load(official/key), f"T03 approved review artifacts differ: {kind}")
        judged = backtest.read_verdicts(official/approved, backtest.VERDICTS[kind], "I" if kind == "intervals" else "R")
        blinded = load(official/key)["review_id"]
        recomputed = backtest.reviewed(blinded, judged, backtest.VERDICTS[kind], backtest.GROUPS[kind])
        need(all(report["review"][kind][k] == v for k,v in recomputed.items()), f"T03 review totals differ: {kind}")
    return require_prior


def verify_backtest(root, report, source, scores, interval, t02):
    identifier = report["batch_id"]
    need(re.fullmatch(r"p05-backtest-[0-9a-f]{64}", identifier), "Invalid T03 batch ID")
    folder = root / "backtest" / identifier
    need((folder / "manifest.json").is_file(), "Missing T03 backtest batch")
    manifest = load(folder / "manifest.json", True)
    need(manifest["batch_id"] == identifier, "T03 backtest batch id differs from its directory")
    expected = {k:v for k,v in manifest.items() if k not in ("completed_at_utc","outputs")}
    expected["status"] = expected["acceptance_status"]
    need(report == expected and manifest["status"] == manifest["acceptance_status"] == "success",
         "T03 report differs from the successful backtest manifest")
    names = {"tuning.json","review_intervals.csv","review_runs.csv","review_intervals_key.json","review_runs_key.json"}
    need(set(manifest["outputs"]) == names and {f.name for f in folder.iterdir()} == names | {"manifest.json"},
         "Missing or unexpected T03 backtest artifact")
    for name in names:
        file = folder / name
        need(manifest["outputs"][name] == {"sha256":sha256_file(file),"bytes":file.stat().st_size},
             f"T03 artifact digest differs: {name}")
    need(load(folder/"tuning.json") == report["tuning"], "T03 tuning artifact differs")
    inputs = report["inputs"]
    need(inputs["p03"]["verified"] and report["upstream"]["verified"] and
         inputs["p02"] == {"p03":source["p02_batch"],"t01":source["p02_batch"]} and
         inputs["p03"]["p03_batch"] == source["p03_batch"] and inputs["p03"]["p02_batch"] == source["p02_batch"],
         "T03 P02/P03 batch identity")
    for key in ("workflow_week","workflow_asof"):
        name = key + ".parquet"
        artifact = source["p03_artifacts"][name]
        entry = {"path":name,"sha256":artifact["sha256"],"bytes":artifact["bytes"]}
        need(inputs["p03"][key] == entry and inputs[key] == {k:v for k,v in entry.items() if key == "workflow_week" or k != "bytes"},
             f"T03 P03 input differs: {name}")
    p03_receipt = report["upstream"]["p03_report"]
    need(p03_receipt["sha256"] == backtest.normalized_sha256_file(root/"p03-report.json") and
         report["asof"]["sha256"] == source["p03_artifacts"]["workflow_asof.parquet"]["sha256"] and
         inputs["lifecycle_intervals"] == {"bytes":interval["bytes"],"rows":interval["rows"]},
         "T03 source report, as-of or lifecycle artifact differs")
    run_scores = inputs["run_scores"]
    score_manifest = {"p02_batch":source["p02_batch"],"rows":scores["rows"],"unique_runs":scores["rows"],
                      "scorer_sha256":scores["scorer_sha256"]}
    need(run_scores["manifest"] == score_manifest and run_scores["rows"] == run_scores["unique_runs"] == scores["rows"] and
         run_scores["parquet_files"] == scores["parquet_files"] and run_scores["expected_p02_batch"] == source["p02_batch"]
         and run_scores["sha256"] == scores["score_sha256"], "T03 score inventory differs")

    require_prior = verify_review_verdicts(folder, inputs, report)
    code = backtest.code_digests()
    identity = {"inputs":{"workflow_week":inputs["workflow_week"]["sha256"],"workflow_asof":inputs["workflow_asof"]["sha256"],
                          "run_scores":{"sha256":scores["score_sha256"],"manifest":score_manifest},
                          "p03":inputs["p03"],"p03_report":p03_receipt},
                "lifecycle_batch":t02["batch_id"],"config_sha256":report["config_sha256"],"code":code,
                "seed":report["seed"],"windows":{k:[v["start"],v["end_exclusive"]] for k,v in report["windows"].items()},
                "verdicts":inputs["verdicts"],"previous_sample":require_prior,"evaluation_round":report["evaluation_round"]}
    need(code == report["code_sha256"] and report["batch_id"] == "p05-backtest-" +
         hashlib.sha256(json.dumps(identity,sort_keys=True).encode()).hexdigest(), "T03 batch identity differs")
    return manifest["outputs"]


def verify_supplement(db, root, path, source, scores):
    path = Path(path)
    if path.is_dir():
        path = path / "summary.json"
    measured = load(path, True)
    rb = measured["p05_readback"]
    entries = markers(path.parent/"scores-readback.log", "P05_READBACK ")
    need(len(entries) == 1 and json.loads(entries[0]) == rb, "P05 readback log differs from supplementary receipt")
    need(rb == load(path.parent/"scores-readback.json") and
         measured == compare_supplement(load(root/"clean.json"), [load(path.parent/f"p{n}.json") for n in (24,200)], rb),
         "Supplementary summary differs from partition and readback receipts")
    need(rb["spark_version"] == rb["producer_spark_version"] == scores["spark_version"] and
         rb["hdfs_batch"] == scores["hdfs_batch"] and rb["clean_inventory_sha256"] == source["clean_inventory_sha256"]
         and rb["p02_batch"] == source["p02_batch"] and rb["producer_application_id"] == scores["score_application"]
         and rb["producer_worker_rows"] == scores["workers"] and rb["producer_worker_status_reason_groups"] == scores["score_worker_groups"],
         "P05 HDFS readback refers to a different producing batch")
    need(rb["observed"]["rows"] == rb["observed"]["unique_runs"] == scores["rows"] and
         rb["types"] == {col:"timestamp" for col in CLOCKS} and rb["timezone"] in ("UTC","GMT","Etc/UTC","Etc/GMT"),
         "P05 HDFS readback rows, unique keys, timestamp types or timezone differ")
    for col in CLOCKS:
        lo, hi = db.execute(f"SELECT min({col}),max({col}) FROM scores").fetchall()[0]
        for end, value in (("min",lo),("max",hi)):
            actual = datetime.fromisoformat(rb["observed"][col+"_"+end])
            actual = actual.replace(tzinfo=timezone.utc) if actual.tzinfo is None else actual
            value = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
            need(value == actual,f"P05 HDFS timestamp range differs: {col}_{end}")
    return {"summary_sha256":sha256_file(path),"p05_readback":rb,"p02_output_verification":measured["p02_output_verification"]}


def verify_lifecycle(db,root,source,scores):
    folder, manifest=batch(root/"lifecycle")
    t02,t03=(load(root/name,True) for name in ("t02.json","t03.json"))
    view(db,"intervals",folder/"lifecycle_intervals.parquet")
    p03_path, _ = batch(root/"p03")
    artifact = verify_intervals(db,folder,manifest,t02,p03_path,source)
    backtest_outputs = verify_backtest(root,t03,source,scores,artifact,manifest)
    n=unique(db,"intervals",["repo_id","workflow_path","interval_type","start_week_utc"])
    types=dict(db.execute("SELECT interval_type||'.'||detection_status,count(*) FROM intervals GROUP BY 1").fetchall())
    need(n==t02["rows"]==manifest["rows"] and types==t02["intervals"]==manifest["intervals"],"T02 interval counts")
    need(t02["upstream"]["p03_batch"]==t03["upstream"]["p03_batch"]==source["p03_batch"] and
         t02["upstream"]["p02_batch"]==t03["upstream"]["p02_batch"]==source["p02_batch"] and
         t03["upstream"]["lifecycle_batch"]==manifest["batch_id"] and
         t03["inputs"]["run_scores"]["sha256"]==scores["score_sha256"] and
         t03["inputs"]["run_scores"]["manifest"]["p02_batch"]==source["p02_batch"],"T02/T03 input lineage")
    window=t03["windows"]["evaluation"]
    alarms=dict(db.execute("""SELECT interval_type,count(*) FROM intervals WHERE alarm_week_utc>=?::DATE
              AND alarm_week_utc<?::DATE GROUP BY 1""",[window["start"],window["end_exclusive"]]).fetchall())
    parameters = load(root/"parameters.json", True)
    need(parameters["config_sha256"] == t02["config_sha256"] == t03["config_sha256"] and
         parameters["inputs"] == t02["inputs"] and len(parameters["checks"]) > 0 and
         all(c["ok"] for c in parameters["checks"]), "Parameter evidence lineage or checks")
    need(alarms==t03["evaluation_window"]["alarms"] and t02["checks"] and t03["checks"] and
         all(c["ok"] for c in t02["checks"]+t03["checks"])
         and t03["acceptance_status"]=="success","T02/T03 acceptance or evaluation alarms differ")
    return {"artifact":artifact,"backtest_outputs":backtest_outputs,"rows":n,"intervals":types,"evaluation_alarms":alarms,"t02_checks":len(t02["checks"]),
            "t03_checks":len(t03["checks"]),"parameter_checks":len(parameters["checks"]),"backtest_batch":t03["batch_id"]}


def verify(root, raw_runs=None, supplement=None):
    root=Path(root)
    if supplement is None and (root / "supplement").exists():
        supplement = root / "supplement"
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET threads=4")
        source=verify_structure(db,root,raw_runs)
        scores=verify_scores(db,root,source)
        clusters=verify_clusters(db,root,source)
        lifecycle=verify_lifecycle(db,root,source,scores)
        extra=verify_supplement(db,root,supplement,source,scores) if supplement else None
    return {"status":"success","scope":"P02–P05 base replay","duckdb":duckdb.__version__,
            "source":source,"scores":scores,"clusters":clusters,"lifecycle":lifecycle, "supplement":extra}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--output",type=Path)
    parser.add_argument("--raw-runs", type=Path, help="physically rehash the original RAW Parquet shards")
    parser.add_argument("--supplement", type=Path, help="cross-check the optional P02/P05 supplementary output directory")
    args=parser.parse_args()
    result=verify(args.root,args.raw_runs,args.supplement)
    if args.output:
        args.output.parent.mkdir(parents=True,exist_ok=True)
        write_json(args.output,result)
    print(json.dumps(result,ensure_ascii=False,sort_keys=True))


if __name__=="__main__":
    main()
