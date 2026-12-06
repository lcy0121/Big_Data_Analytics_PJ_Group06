"""Publish timings and provenance recorded by one completed P08 course replay."""

import hashlib
import json
import math
from pathlib import Path
import re
from zipfile import ZipFile

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p08.verify_replay import batch, load, need


PREFIX_STAGES = (
    "transcode", "allocate", "upload-raw-projection-and-code", "unpack", "spark-clean", "get-clean",
    "p01", "coverage", "features", "spark-profile", "get-distributed-profile", "compare-profile",
    "upload-features", "spark-score", "get-scores", "spark-cluster", "get-clusters",
)
SUPPLEMENT_STAGES = ("partition-and-score-readback", "get-partition-and-score-readback")
SUFFIX_STAGES = ("local-clusters", "compare-clusters", "intervals", "backtest", "parameter-evidence")
RECOVERY_STEPS = ("ship-provenance", "ship-readback-driver", "typed-features", "fetch-features",
                  "benchmark-scores", "fetch-supplement")
RECOVERY_SCRIPTS = ("cluster.sh", "read_profile_tables.py", "read_scores.py", "supplementary.sh")
MISSING_SOURCE = "Missing P03 HDFS source receipt (features-source.json)"


def code_summary(digests):
    need(digests and all(re.fullmatch(r"(?:ghawtrace/)?(?:[a-zA-Z0-9_]+/)*[a-zA-Z0-9_]+\.(?:py|sh)", name)
                         and re.fullmatch(r"[0-9a-f]{64}", value) for name, value in digests.items()),
         "Incomplete code fingerprint inventory")
    encoded = json.dumps(digests, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return {"files":len(digests), "inventory_sha256":hashlib.sha256(encoded).hexdigest()}


def supplemental_marker(log):
    need(log.is_file(), "Supplementary command log is missing")
    entries = [line for line in log.read_text(encoding="utf-8").splitlines() if line.startswith("P08_SUPPLEMENT")]
    need(len(entries) == 1 and re.fullmatch(r"P08_SUPPLEMENT \./supplement\.[A-Za-z0-9]{8}", entries[0]),
         "Supplementary command did not record its output directory")


def read_recovery(root):
    path = root/"extra-timing.json"
    if not path.is_file():
        return None
    raw = load(path)
    elapsed, scripts = raw["seconds"], raw["code_sha256"]
    need(list(elapsed) == list(RECOVERY_STEPS) and set(scripts) == set(RECOVERY_SCRIPTS),
         "Supplementary recovery steps or code inventory are incomplete or out of order")
    for name, seconds in elapsed.items():
        need(math.isfinite(seconds) and seconds >= 0 and (root/("extra-"+name+".log")).is_file(),
             f"Invalid supplementary recovery timing or missing log for {name}")
    supplemental_marker(root/"extra-benchmark-scores.log")
    return {"seconds":elapsed, "code_sha256":scripts, **code_summary(scripts)}


def stage_history(root, stages, checked):
    recovery = read_recovery(root)
    production = PREFIX_STAGES + (() if recovery else SUPPLEMENT_STAGES) + SUFFIX_STAGES
    names = [row["stage"] for row in stages]
    need(tuple(names[:len(production)]) == production and
         all(row["status"] == "success" for row in stages[:len(production)]),
         "Required production stages are missing, repeated, out of order or unsuccessful")
    attempts = stages[len(production):]
    expected = ["independent-checks"] + [f"independent-checks-retry-{i}" for i in range(1,len(attempts))]
    need([s["stage"] for s in attempts] == expected and
         [s["status"] for s in attempts] == ["failed"]*(len(attempts)-1) + ["success"],
         "Final validation attempts must be consecutive failures followed by one success")
    retained = {p.stem for p in root.glob("independent-checks*.log")
                if re.fullmatch(r"independent-checks(?:-retry-[0-9]+)?", p.stem)}
    need(retained == set(expected), "Validation logs and recorded attempts differ")
    if recovery:
        need(len(attempts) > 1, "External recovery must retain the failed initial validation and successful retry")
    else:
        supplemental_marker(root/(SUPPLEMENT_STAGES[0]+".log"))
    result = []
    for stage in stages:
        name = stage["stage"]
        need(re.fullmatch(r"[a-z0-9-]+", name), "Invalid stage name")
        log = root/(name+".log")
        seconds, code, status = stage["seconds"], stage["exit_code"], stage["status"]
        need(math.isfinite(seconds) and seconds >= 0 and isinstance(code, int) and
             status == ("success" if code == 0 else "failed") and log.is_file(), f"Invalid stage receipt for {name}")
        entry = {"stage":name, "seconds":seconds, "exit_code":code, "status":status}
        if code:
            failure = log.read_text(encoding="utf-8", errors="replace").strip().splitlines()[-1:]
            if failure and failure[0].startswith("FileNotFoundError:") and failure[0].endswith("/features-source.json'"):
                entry["reason"] = MISSING_SOURCE
            else:
                entry["reason"] = "See failed stage log"
            entry["log_sha256"] = sha256_file(log)
        result.append(entry)
    if recovery:
        need(result[len(production)].get("reason") == MISSING_SOURCE,
             "The original recovery failure must identify the missing P03 HDFS source receipt")
    final_log = root/(result[-1]["stage"]+".log")
    with final_log.open(encoding="utf-8") as stream:
        last = next((line for line in reversed(stream.readlines()) if line.strip()), None)
    need(last is not None and json.loads(last) == checked, "Final verification log differs from checked.json")
    return result


def snapshot(root, checked):
    """Return a portable receipt; the stage log and aggregate are checked against the exported run."""
    root = Path(root)
    record = load(root/"replay.json", True)
    need(checked == load(root/"checked.json", True), "The supplied verification belongs to a different run")
    stages = stage_history(root, record["stages"], checked)
    inventory = record["code_sha256"]
    code = code_summary(inventory)
    with ZipFile(root/"source.zip") as archive:
        required = {name for name in inventory if not name.startswith("ghawtrace/p08/")}
        required.add("ghawtrace/p08/cluster.sh")
        if not (root/"extra-timing.json").is_file():
            required.update("ghawtrace/p08/" + name for name in RECOVERY_SCRIPTS)
        members = archive.namelist()
        need(required <= set(members) and len(set(members)) == len(members),
             "Shipped code archive is incomplete or contains duplicate members")
        for member in members:
            need(member in inventory and hashlib.sha256(archive.read(member)).hexdigest() == inventory[member],
                 f"Shipped code differs from the replay inventory: {member}")
    code["source_zip_sha256"] = sha256_file(root/"source.zip")
    code["entrypoints"] = {path:digest for path,digest in inventory.items()
                           if path.startswith("ghawtrace/p08/") and Path(path).name in
                           {"replay.py","cluster.sh","supplementary.sh","read_profile_tables.py",
                            "read_scores.py","verify_replay.py"}}
    extra = read_recovery(root)
    src, scores, clusters = (checked[k] for k in ("source","scores","clusters"))
    supplement = root/"supplement/summary.json"
    need(sha256_file(supplement) == checked["supplement"]["summary_sha256"],
         "Supplementary measurement changed after verification")
    measurements = load(supplement, True)["partition_measurements"]
    partition_times = {}
    for n in ("24","200"):
        measured = measurements[n]
        elapsed = measured["timing"]["job_wall_time_sec"]
        need(measured["partitions"]["output_partitions"] == int(n) and math.isfinite(elapsed) and elapsed >= 0,
             f"Invalid measured runtime for {n} partitions")
        partition_times[n] = {"seconds":elapsed, "application_id":measured["application_id"]}

    feature_reader = src["hdfs_features"]
    if extra:
        early_log = root/"features-first-readback.log"
        need(early_log.is_file(), "Original P03 readback log from before recovery is missing")
        first_read = {}
        for line in early_log.read_text(encoding="utf-8").splitlines():
            need(not line.startswith("P03_SOURCE "), "Original P03 readback already claims a source receipt")
            if line.startswith("P03_TABLE "):
                _, name, data = line.split(" ", 2)
                need(name not in first_read, "Repeated table in original P03 readback")
                first_read[name] = json.loads(data)
        need(first_read == feature_reader["readback"], "Original and recovered P03 table observations differ")
        extra["original_p03_readback_sha256"] = sha256_file(early_log)
    score_reader = checked["supplement"]["p05_readback"]
    apps = {"clean":src["clean_application"], "profile":src["p03_application"],
            "score":scores["score_application"], "clusters_full":clusters["application"],
            "clusters_repeat":clusters["repeat_application"], "features_readback":feature_reader["application_id"],
            "scores_readback":score_reader["application_id"], "partition_24":partition_times["24"]["application_id"],
            "partition_200":partition_times["200"]["application_id"]}
    need(all(apps.values()) and len(set(apps.values())) == len(apps), "Application identities repeat within the run")
    _, lifecycle = batch(root/"lifecycle")
    t03 = load(root/"t03.json", True)
    need(t03["upstream"]["lifecycle_batch"] == lifecycle["batch_id"] and
         t03["batch_id"] == checked["lifecycle"]["backtest_batch"], "T02/T03 receipt lineage differs")
    batches = {"p01":src["p01_batch"], "p02":src["p02_batch"], "p03":src["p03_batch"],
               "t02":lifecycle["batch_id"], "t03":t03["batch_id"]}
    return {"applications":apps, "batches":batches, "stages":stages, "partition_job_wall_time":partition_times,
            "versions":{**record["versions"], "duckdb":checked["duckdb"], "spark":scores["spark_version"],
                        "p03_reader_spark":feature_reader["spark_version"], "p04_reader_spark":clusters["readback_spark"],
                        "p05_reader_spark":score_reader["spark_version"]},
            "code":code, "supplementary_recovery":extra,
            "replay_sha256":sha256_file(root/"replay.json"), "checked_sha256":sha256_file(root/"checked.json")}
