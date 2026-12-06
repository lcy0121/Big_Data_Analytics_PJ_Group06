"""Join the verified archive index, score-time components and earlier workflow history."""

from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p05.lifecycle_pipeline import upstream_evidence

REPORTS = Path(__file__).resolve().parents[2] / "reports"
ASOF = ("n_prior_runs", "prior_runs_per_day", "prior_skip_rate", "prior_failure_rate",
        "prior_retry_rate", "prior_elapsed_median_seconds")
COMPONENTS = ("elapsed_score", "retry_score", "n_history")
VALIDATION_START = datetime(2026, 8, 1, tzinfo=timezone.utc)
EVALUATION_START = datetime(2026, 9, 1, tzinfo=timezone.utc)
SPLITS = ("train", "validation", "evaluation")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value is None:
        return None
    # The Spark INT96 export is read as UTC-naive. Other upstream data is UTC-aware.
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def split_at(time):
    if time is None:
        return "unassigned"
    if time < VALIDATION_START:
        return "train"
    return "validation" if time < EVALUATION_START else "evaluation"


def success(path):
    record = read_json(path)
    if record.get("status") != "success":
        raise ValueError(f"Upstream did not succeed: {path}")
    return record


def receipt_paths(replay_dir):
    if replay_dir is not None:
        return replay_dir / "coverage.json", replay_dir / "p03-report.json", replay_dir / "t03.json"
    return (REPORTS / "p02/p02_t04_coverage.json", REPORTS / "p03/p03_t02_acceptance.json",
            REPORTS / "p05/p05_t03_acceptance.json")


def verify_batches(p01, p03, p05, replay_dir=None):
    coverage_report, profile_report, backtest_report = receipt_paths(replay_dir)
    coverage = success(coverage_report)
    backtest = success(backtest_report)
    if replay_dir is not None and (backtest.get("acceptance_status") != "success" or
                                   coverage.get("mode") != "full" or any(coverage["issues"].values())):
        raise ValueError("Expected accepted full replay coverage and backtest receipts")
    accepted = backtest["inputs"]["run_scores"]
    index, profile, scores = (success(path / "manifest.json") for path in (p01, p03, p05))
    if index["batch_id"] != coverage["p01_batch"] or index["parameters"]["mode"] != "full":
        raise ValueError("Expected the full P01 batch used by the coverage audit")
    for name, expected in coverage["input_sha256"].items():
        path = p01 / name
        if sha256_file(path) != expected or pq.ParquetFile(path).metadata.num_rows != index["outputs"][name]["rows"]:
            raise ValueError(f"P01 table differs from the coverage receipt: {name}")
    asof = p03 / "workflow_asof.parquet"
    asof_sha = sha256_file(asof)
    evidence = upstream_evidence(p03, [{"path": asof.name, "sha256": asof_sha,
                                        "bytes": asof.stat().st_size}], profile_report)
    if not (scores["mode"] == "full" and scores["timezone"] == "UTC" and
            scores["p02_batch"] == evidence["p02_batch"] == accepted["expected_p02_batch"] and
            scores["clean_inventory_sha256"] == read_json(profile_report)["clean_inventory_sha256"] and
            scores["rows"] == scores["unique_runs"] == coverage["totals"]["total_runs"] == accepted["rows"] and
            scores["scorer_sha256"] == accepted["manifest"]["scorer_sha256"]):
        raise ValueError("P05 scores disagree with the accepted P02/P03 provenance")
    files = sorted((p05 / "run_scores").glob("*.parquet"))
    hashed = [[p.name, sha256_file(p)] for p in files]
    score_sha = hashlib.sha256(json.dumps(hashed).encode()).hexdigest()
    if score_sha != accepted["sha256"] or len(files) != accepted["parquet_files"]:
        raise ValueError("P05 score shards differ from the accepted score inventory")
    return {"p01_batch": index["batch_id"], "p01_inputs": coverage["input_sha256"],
            "p02_batch": scores["p02_batch"], "p03_batch": profile["batch_id"], "asof_sha256": asof_sha,
            "p05_application": scores["application_id"], "run_scores_sha256": score_sha,
            "coverage_totals": coverage["totals"]}


def archive_keys(rows):
    keys, repos = defaultdict(set), {}
    for row in rows:
        rid, repo, attempt = (row[k] for k in ("run_id", "repo_id", "attempt"))
        if (None in (rid, repo, attempt) or attempt < 1 or row["archive_bytes"] <= 0 or
                attempt in keys[rid] or repos.setdefault(rid, repo) != repo):
            raise ValueError(f"Invalid or duplicate P01 archive key for run {rid}")
        keys[rid].add(attempt)
    return {rid: (repos[rid], len(v)) for rid, v in keys.items()}


def matching_rows(path, selected, columns):
    wanted = pa.array(list(selected), type=pa.int64())
    result = {}
    dataset = ds.dataset(path, format="parquet")
    for batch in dataset.to_batches(columns=columns, batch_size=65536, batch_readahead=1, fragment_readahead=1):
        for row in batch.filter(pc.is_in(batch["run_id"], value_set=wanted)).to_pylist():
            rid = row["run_id"]
            if rid in result:
                raise ValueError(f"Duplicate run {rid} in {path}")
            result[rid] = row
    if set(result) != set(selected):
        raise ValueError(f"Missing {len(set(selected) - set(result))} archived run IDs in {path}")
    return result


def prior_index(rows):
    groups = defaultdict(list)
    for row in rows:
        key = row["repo_id"], row["workflow_path"]
        cutoff = utc(row["cutoff_utc"])
        if None in key or not cutoff or utc(row["window_end_utc"]) != cutoff:
            raise ValueError("Invalid P03 workflow or cutoff")
        groups[key].append((cutoff, row))
    index = {}
    for key, entries in groups.items():
        entries.sort(key=lambda entry: entry[0])
        times = [stamp for stamp, _ in entries]
        if len(set(times)) != len(times):
            raise ValueError(f"Duplicate as-of cutoff for {key}")
        index[key] = times, [row for _, row in entries]
    return index


def make_candidate(archive, run, score, priors):
    rid, repo, path = (run[k] for k in ("run_id", "repo_id", "workflow_path"))
    created, updated = utc(run["created_at"]), utc(run["updated_at"])
    scored_at = utc(score["score_at_utc"])
    if (repo != archive[0] or (rid, repo, path, created) !=
            (score["run_id"], score["repo_id"], score["workflow_path"], utc(score["created_at_utc"])) or
            (scored_at is not None and (scored_at != updated or scored_at < created))):
        raise ValueError(f"P01 and P05 disagree on the identity or time of run {rid}")
    # Anchor history at creation so even a long-running target cannot enter its own workflow features.
    times, values = priors.get((repo, path), ([], []))
    pos = bisect_right(times, created) - 1
    prior = values[pos] if pos >= 0 else {}
    reason = None
    if score["score_status"] not in ("partial", "scored"):
        reason = "p05_" + score["reason"]
    elif scored_at is None or not any(score[name] is not None for name in COMPONENTS[:2]):
        raise ValueError(f"Scorable P05 run {rid} lacks a score time or component")
    elif not prior:
        reason = "no_prior_asof"
    return {"run_id": rid, "repo_id": repo, "workflow_path": path, "created_at_utc": created,
            "score_at_utc": scored_at, "cutoff_utc": times[pos] if pos >= 0 else None,
            "archive_count": archive[1], "split": split_at(scored_at), "structured_exclusion": reason,
            **{k: score[k] for k in COMPONENTS}, **{k: prior.get(k) for k in ASOF}}


def build_candidates(p01, p03, p05, totals, mode):
    keys = archive_keys(pq.read_table(p01 / "attempt_index.parquet").to_pylist())
    if len(keys) != totals["covered_runs"] or sum(n for _, n in keys.values()) != totals["zip_members"]:
        raise ValueError("P01 archive counts disagree with P02 coverage")
    selected = {rid: v for rid, v in keys.items() if mode == "full" or rid % 10 == 0}
    runs = matching_rows(p01 / "runs_input.parquet", selected,
                         ["run_id", "repo_id", "workflow_path", "created_at", "updated_at"])
    scores = matching_rows(p05 / "run_scores", selected, [
        "run_id", "repo_id", "workflow_path", "created_at_utc", "score_at_utc", "score_status", "reason", *COMPONENTS])
    cols = ["repo_id", "workflow_path", "cutoff_utc", "window_end_utc", *ASOF]
    asofs = pq.read_table(p03 / "workflow_asof.parquet", columns=cols,
                          filters=[("repo_id", "in", list({repo for repo, _ in selected.values()}))])
    priors = prior_index(asofs.to_pylist())
    return [make_candidate(selected[rid], runs[rid], scores[rid], priors) for rid in sorted(selected)]


def count_splits(rows, field):
    return {s: dict(sorted(Counter(row[field] or "included" for row in rows if row["split"] == s).items()))
            for s in (*SPLITS, "unassigned")}
