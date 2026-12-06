"""P07-T03: compare evaluation ranks and collect blinded, evidence-linked verdicts."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta
import hashlib
import json
import math
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import file_snapshot, sha256_file, write_json
from .cohort import digest as model_digest
from .model import attach_fingerprints, rank_candidates
from .pipeline import fingerprint_input
from .verify import verify


VERDICTS = ("supported_anomaly", "ordinary_context", "insufficient_evidence")
SPLITS = ("train", "validation", "evaluation")
RANK_COLUMNS = ("run_id", "repo_id", "workflow_path", "score_at_utc", "split",
                "structured_score", "structured_rank", "joint_score", "joint_rank")
ABLATION_COLUMNS = ("run_id", "repo_id", "split", "feature_group", "ablated_score", "ablated_rank")
LOCATOR_COLUMNS = ("run_id", "attempt", "member", "line_no")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False, allow_nan=False).encode("utf-8")).hexdigest()


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_rows(path, rows):
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")


def read_rows(path):
    with path.open(encoding="utf-8-sig") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def positive_integer(value, name):
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def checked_table(folder, manifest, name):
    entry = manifest["outputs"][name]
    path = folder / name
    if path.stat().st_size != entry["bytes"] or sha256_file(path) != entry["sha256"]:
        raise ValueError(f"{name} differs from the accepted input manifest")
    table = pq.ParquetFile(path)
    if table.metadata.num_rows != entry["rows"]:
        raise ValueError(f"{name} row count differs from the input manifest")
    return table


def projected_rows(table, columns):
    if not set(columns).issubset(table.schema_arrow.names):
        raise ValueError(f"Missing required Parquet column(s): {sorted(set(columns) - set(table.schema_arrow.names))}")
    for batch in table.iter_batches(columns=list(columns), batch_size=16384):
        yield from batch.to_pylist()


def ordered_ids(rows, prefix):
    score, rank = prefix + "_score", prefix + "_rank"
    for row in rows:
        positive_integer(row[rank], rank)
        if isinstance(row[score], bool) or not isinstance(row[score], (int, float)) or not math.isfinite(row[score]):
            raise ValueError(f"Invalid {score} for run {row['run_id']}")
    ordered = sorted(rows, key=lambda row: (-row[score], row["run_id"]))
    if any(row[rank] != i for i, row in enumerate(ordered, 1)):
        raise ValueError(f"{rank} must order the split by descending score, breaking ties by run_id")
    return [row["run_id"] for row in ordered]


def evaluation(table, paired, clock):
    validation, holdout = (datetime.fromisoformat(clock[name]) for name in ("validation_start_utc", "evaluation_start_utc"))
    if any(stamp.utcoffset() != timedelta(0) for stamp in (validation, holdout)) or validation >= holdout:
        raise ValueError("P07 chronological split boundaries must be increasing and UTC")
    counts, seen, rows = Counter(), set(), {}
    for row in projected_rows(table, RANK_COLUMNS):
        run = positive_integer(row["run_id"], "run_id")
        if run in seen or row["split"] not in SPLITS:
            raise ValueError(f"Duplicate run or unknown split for run {run}")
        seen.add(run)
        counts[row["split"]] += 1
        if not paired and (row["joint_rank"] is not None or row["joint_score"] is not None):
            raise ValueError("Structured-only input contains joint scores")
        stamp = row["score_at_utc"]
        if not isinstance(stamp, datetime) or stamp.utcoffset() != timedelta(0):
            raise ValueError(f"Missing UTC score timestamp for run {run}")
        split = "train" if stamp < validation else "validation" if stamp < holdout else "evaluation"
        if row["split"] != split:
            raise ValueError(f"Score timestamp disagrees with declared split for run {run}")
        if row["split"] != "evaluation":
            continue
        positive_integer(row["repo_id"], "repo_id")
        if not isinstance(row["workflow_path"], str) or not row["workflow_path"].strip():
            raise ValueError(f"Missing workflow for run {run}")
        rows[run] = row
    if not rows:
        raise ValueError("No evaluation runs")
    return rows, {name: counts[name] for name in SPLITS}


def ablation_effects(table, rows, groups):
    by_group = defaultdict(list)
    for row in projected_rows(table, ABLATION_COLUMNS):
        run, group = row["run_id"], row["feature_group"]
        if (row["split"] != "evaluation" or run not in rows or row["repo_id"] != rows[run]["repo_id"]
                or group not in groups):
            raise ValueError("Ablation cohort or feature group differs from the evaluation rankings")
        by_group[group].append(row)
    effects = defaultdict(dict)
    for group in sorted(groups):
        ordered = ordered_ids(by_group[group], "ablated")
        if len(ordered) != len(rows) or set(ordered) != set(rows):
            raise ValueError(f"Ablation for {group} must cover every evaluation run once")
        for row in by_group[group]:
            run = row["run_id"]
            effects[run][group] = {
                "score": row["ablated_score"], "rank": row["ablated_rank"],
                "rank_drop_without_group": row["ablated_rank"] - rows[run]["joint_rank"],
            }
    return effects


def compare(rows, top_k, min_rise, sample_size, seed):
    structured, joint = (ordered_ids(rows.values(), name) for name in ("structured", "joint"))
    k = min(top_k, len(rows))
    left, right = set(structured[:k]), set(joint[:k])
    gains = {run: row["structured_rank"] - row["joint_rank"] for run, row in rows.items()}
    risers = sorted(run for run, gain in gains.items() if gain >= min_rise)
    controls = sorted(run for run, gain in gains.items() if gain <= 0)
    n = min(len(risers), len(controls), sample_size)
    rng = Random(seed)
    sampled = [(run, group) for group, pool in (("riser", risers), ("control", controls))
               for run in rng.sample(pool, n)]
    rng.shuffle(sampled)
    overlap = len(left & right)
    details = {
        "requested_k": top_k, "effective_k": k, "overlap": overlap,
        "overlap_fraction": overlap / k, "jaccard": overlap / len(left | right),
        "entrants": [run for run in joint[:k] if run not in left],
        "departures": [run for run in structured[:k] if run not in right],
        "top_k_union": [{"run_id": run, "structured_rank": rows[run]["structured_rank"],
                         "joint_rank": rows[run]["joint_rank"], "rank_gain": gains[run]}
                        for run in joint if run in left or run in right],
        "min_rise": min_rise, "riser_population": len(risers), "control_population": len(controls),
        "matched_sample_per_group": n,
    }
    return details, sampled


def check_course_model(batch, source, evidence):
    """Bind the exact course fingerprint values and fitted comparisons to the accepted ledger."""
    upstream = source["inputs"]["p06"]
    if fingerprint_input(evidence, source["inputs"]) != upstream:
        raise ValueError("P06 fingerprints differ from the scored P07 inputs")
    recorded = pq.read_table(batch / "candidates.parquet").to_pylist()
    archive = {r["run_id"]: (r["repo_id"], r["archive_count"]) for r in recorded}
    rebuilt = [dict(r) for r in recorded]
    signals = pq.read_table(evidence / "run_fingerprint.parquet").to_pylist()
    attach_fingerprints(rebuilt, signals, upstream["feature_groups"], archive)
    for row in rebuilt:
        row["exclusion"] = row["structured_exclusion"] or row["p06_exclusion"]
    if rebuilt != recorded:
        raise ValueError("P06 values or visibility differ from the stored model candidates")
    rankings, ablations, models, counts = rank_candidates(rebuilt, upstream["feature_groups"])
    if (models != source["models"] or counts != source["model_rows_by_split"]
            or rankings != pq.read_table(batch / "rankings.parquet").to_pylist()
            or ablations != pq.read_table(batch / "ablations.parquet").to_pylist()):
        raise ValueError("P07 scores or ablations differ from a refit on the original model cohort")


def evidence_locators(folder, upstream, sampled, rows, limit):
    manifest_path = folder / "manifest.json"
    if sha256_file(manifest_path) != upstream["manifest_sha256"]:
        raise ValueError("Evidence manifest differs from the P06 manifest used for scoring")
    manifest = read_json(manifest_path)
    if (manifest.get("status") != "success" or manifest.get("batch_id") != upstream["batch_id"]
            or manifest.get("source_kind") != upstream["source_kind"]):
        raise ValueError("Evidence batch differs from the scored P06 batch")
    table = checked_table(folder, manifest, "log_evidence.parquet")
    columns = list(LOCATOR_COLUMNS)
    columns.extend(k for k in ("repo_id", "feature_groups", "labels") if k in table.schema_arrow.names)
    aliases = {signal: group for group, signals in upstream["feature_groups"].items() for signal in signals}
    aliases.update({group: group for group in upstream["feature_groups"]})
    # Evidence tags go in the coordinator key only. Never project excerpt or raw text.
    locations = {run: {} for run, _ in sampled}
    for row in projected_rows(table, columns):
        run = row["run_id"]
        if run not in locations:
            continue
        if "repo_id" in row and row["repo_id"] != rows[run]["repo_id"]:
            raise ValueError(f"Evidence repository differs for run {run}")
        attempt = positive_integer(row["attempt"], "attempt")
        line = positive_integer(row["line_no"], "line_no")
        member = row["member"]
        if (not isinstance(member, str) or not member.strip()
                or any(ord(char) < 32 for char in member)):
            raise ValueError("Invalid evidence member")
        locator = (attempt, member, line)
        if locator in locations[run]:
            raise ValueError(f"Duplicate evidence locator for run {run}")
        labels = row.get("feature_groups") if "feature_groups" in row else row.get("labels")
        if labels is None:
            labels = []
        if not isinstance(labels, list) or not all(isinstance(s, str) for s in labels):
            raise ValueError("P06 evidence labels must be a list of strings")
        locations[run][locator] = sorted({aliases[tag] for tag in labels if tag in aliases})
    packets, tag_lists = {}, {}
    for run, found in locations.items():
        selected = sorted(found)[:limit]
        tag_lists[run] = [found[key] for key in selected]
        packets[run] = {
            "available_locator_count": len(found),
            "locators": [{"attempt": a, "member": m, "line_no": i}
                         for a, m, i in selected],
        }
    return packets, tag_lists, manifest["outputs"]["log_evidence.parquet"]["sha256"]


def publish(folder, target):
    """Publish an immutable directory; concurrent identical runs share the same result."""
    try:
        folder.rename(target)
    except OSError:
        if not target.is_dir():
            raise
        files = {p.relative_to(folder) for p in folder.rglob("*") if p.is_file()}
        if files != {p.relative_to(target) for p in target.rglob("*") if p.is_file()}:
            raise ValueError(f"Existing review file set changed: {target.name}")
        for filename in files:
            if sha256_file(folder / filename) != sha256_file(target / filename):
                raise ValueError(f"Existing review artifact differs: {target.name}/{filename}")
    return target


def prepare(batch_dir, output_root, evidence_dir=None, top_k=20, min_rise=10, sample_size=12,
            seed=20261202, max_locators=12):
    """Create a read-only audit and a separately shareable blind packet for evaluation runs."""
    for name, value in (("top_k", top_k), ("min_rise", min_rise), ("sample_size", sample_size),
                        ("max_locators", max_locators)):
        positive_integer(value, name)
    batch_dir, output_root = Path(batch_dir), Path(output_root)
    manifest_file = batch_dir / "manifest.json"
    manifest_hash = sha256_file(manifest_file)
    source = read_json(manifest_file)
    if (source.get("status") != "success" or source.get("mode") not in ("full", "sample")
            or source.get("experiment") not in ("paired", "structured_only") or not source.get("batch_id")):
        raise ValueError("Expected a completed P07 pipeline batch")
    paired = source["experiment"] == "paired"
    upstream = source["inputs"]["p06"]
    if paired != (upstream is not None):
        raise ValueError("P07 experiment and its P06 input disagree")
    if upstream is not None and upstream.get("source_kind") not in ("course", "fixture"):
        raise ValueError("Unknown P06 source_kind")
    identity_fields = ("inputs", "config", "environment", "code_sha256")
    if (any(k not in source for k in identity_fields) or source["config"].get("mode") != source["mode"]
            or source["batch_id"] != "p07-" + model_digest([source[k] for k in identity_fields])):
        raise ValueError("P07 source identity differs from the scored model configuration")
    inputs = [manifest_file, *(batch_dir / name for name in
              ("candidates.parquet", "rankings.parquet", "ablations.parquet"))]
    formal_candidate = paired and source["mode"] == "full" and upstream["source_kind"] == "course"
    if evidence_dir is not None:
        inputs.extend(Path(evidence_dir) / name for name in ("manifest.json", "log_evidence.parquet"))
        if formal_candidate:
            inputs.append(Path(evidence_dir) / "run_fingerprint.parquet")
    before = {path: file_snapshot(path) for path in inputs}
    verify(batch_dir)
    if formal_candidate and evidence_dir is not None:
        check_course_model(batch_dir, source, Path(evidence_dir))
    rows, counts = evaluation(checked_table(batch_dir, source, "rankings.parquet"), paired, source["config"])
    if counts != source["model_rows_by_split"]:
        raise ValueError("Ranking split counts differ from the fitted model manifest")
    cohort = {"universe": source["universe"], "archive_coverage": source["inputs"]["coverage_totals"],
              "exclusions_by_split": source["exclusions_by_score_time_split"]}
    source_kind = upstream["source_kind"] if paired else None
    comparison, sampled, locations, effects = None, [], {}, {}
    evidence_sha = None
    locator_tags = {}
    coverage = {}
    if paired:
        groups = upstream["feature_groups"]
        if not isinstance(groups, dict) or not groups:
            raise ValueError("Paired input needs named feature groups")
        effects = ablation_effects(checked_table(batch_dir, source, "ablations.parquet"), rows, groups)
        comparison, sampled = compare(rows, top_k, min_rise, sample_size, seed)
        if evidence_dir is not None:
            locations, locator_tags, evidence_sha = evidence_locators(
                Path(evidence_dir), upstream, sampled, rows, max_locators)
            coverage = {group: sum(bool(locations[run]["locators"]) for run, g in sampled if g == group)
                        for group in ("riser", "control")}
        status = ("no_qualifying_pairs" if not sampled else
                  "awaiting_p06_evidence" if not any(coverage.values()) else "awaiting_blind_review")
    else:
        if evidence_dir is not None:
            raise ValueError("Evidence cannot be attached to a structured-only experiment")
        ordered_ids(rows.values(), "structured")
        status = "waiting_for_p06"
    if (any(file_snapshot(path) != stamp for path, stamp in before.items())
            or sha256_file(manifest_file) != manifest_hash):
        raise ValueError("P07 review inputs changed while reading")
    config = {"top_k": top_k, "min_rise": min_rise, "sample_size": sample_size,
              "seed": seed, "max_locators": max_locators}
    cases, keys = [], []
    if status == "awaiting_blind_review":
        for i, (run, group) in enumerate(sampled, 1):
            row = rows[run]
            case = f"B{i:04d}"
            cases.append({"case_id": case, "run_id": run, "repo_id": row["repo_id"],
                          "workflow_path": row["workflow_path"], "score_at_utc": row["score_at_utc"].isoformat(),
                          **locations[run]})
            keys.append({"case_id": case, "run_id": run, "group": group,
                         "structured_rank": row["structured_rank"], "joint_rank": row["joint_rank"],
                         "rank_gain": row["structured_rank"] - row["joint_rank"], "ablations": effects[run],
                         "locator_groups": locator_tags[run]})
    # An independent rerun changes the completion timestamp even when all accepted inputs/outputs match.
    source_payload = {k: v for k, v in source.items() if k != "completed_at_utc"}
    identity = {"source_payload_sha256": digest(source_payload), "config": config,
                "evidence_sha256": evidence_sha, "review_code_sha256": sha256_file(Path(__file__)),
                "upstream_batch": source["batch_id"], "p06_batch": upstream["batch_id"] if paired else None,
                "source_kind": source_kind, "mode": source["mode"], "status": status,
                "split_counts": counts, "cohort": cohort, "comparison": comparison, "cases_with_evidence": coverage,
                "packet_sha256": digest([cases, keys])}
    review_id = "p07-review-" + digest(identity)
    output_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_root) as scratch:
        stage = Path(scratch) / "result"
        stage.mkdir()
        outputs = {}
        if status == "awaiting_blind_review":
            (stage / "blind").mkdir()
            (stage / "private").mkdir()
            template = [{"review_batch": review_id, "case_id": case["case_id"], "run_id": case["run_id"],
                         "verdict": "", "locator_numbers": []} for case in cases]
            for name, records in (("blind/cases.jsonl", cases), ("blind/verdicts.template.jsonl", template),
                                  ("private/key.jsonl", keys)):
                write_rows(stage / name, records)
                outputs[name] = sha256_file(stage / name)
        report = {**identity, "batch_id": review_id, "formal_acceptance": False, "outputs": outputs,
                  "coverage": {"population": "eligible scored runs in the evaluation split only",
                               "selection": "seeded equal-size samples: rank gain >= min_rise vs gain <= 0",
                               "evidence": "consult P06 redacted excerpts; packet lists first sorted locations per run"}}
        write_json(stage / "manifest.json", report)
        return publish(stage, output_root / review_id)


def finalize(review_dir, verdict_path, output_root, reviewer, attest_blind_review=False, simulated_verdicts=False):
    """Accept an explicitly attested human verdict for every case, bound to its original packet."""
    review_dir, verdict_path, output_root = Path(review_dir), Path(verdict_path), Path(output_root)
    source = read_json(review_dir / "manifest.json")
    if source.get("status") != "awaiting_blind_review":
        raise ValueError("No evidence-linked blind review is ready")
    if simulated_verdicts:
        if source.get("source_kind") != "fixture" or attest_blind_review:
            raise ValueError("Simulated verdicts require a fixture and no human attestation")
        reviewer = None
    else:
        reviewer = reviewer.strip() if isinstance(reviewer, str) else ""
        if (not reviewer or len(reviewer) > 128 or not attest_blind_review
                or any(ord(char) < 32 for char in reviewer)):
            raise ValueError("A named human reviewer must attest to completing the blind review")
    identity = {k: v for k, v in source.items() if k not in ("batch_id", "formal_acceptance", "outputs", "coverage")}
    if source["batch_id"] != "p07-review-" + digest(identity):
        raise ValueError("Review identity is inconsistent")
    for name in ("blind/cases.jsonl", "blind/verdicts.template.jsonl", "private/key.jsonl"):
        if sha256_file(review_dir / name) != source["outputs"][name]:
            raise ValueError(f"Review artifact changed: {name}")
    case_rows = read_rows(review_dir / "blind/cases.jsonl")
    key_rows = read_rows(review_dir / "private/key.jsonl")
    if digest([case_rows, key_rows]) != source["packet_sha256"]:
        raise ValueError("Blinded cases or group assignments differ from the generated review batch")
    cases = {x["case_id"]: x for x in case_rows}
    keys = {x["case_id"]: x for x in key_rows}
    complete = {}
    for verdict in read_rows(verdict_path):
        if set(verdict) != {"review_batch", "case_id", "run_id", "verdict", "locator_numbers"}:
            raise ValueError("Unexpected verdict fields; return the provided template")
        case, label = verdict["case_id"], verdict["verdict"]
        if (verdict["review_batch"] != source["batch_id"] or case not in cases
                or case in complete or type(verdict["run_id"]) is not int or verdict["run_id"] != cases[case]["run_id"]
                or label not in VERDICTS):
            raise ValueError("Verdict has a missing, duplicate or mismatched identity or label")
        nums = verdict["locator_numbers"]
        if (not isinstance(nums, list) or any(type(n) is not int or not 1 <= n <= len(cases[case]["locators"]) for n in nums)
                or len(set(nums)) != len(nums) or (label != "insufficient_evidence" and not nums)):
            raise ValueError(f"{case} must cite valid 1-based evidence locations for a substantive verdict")
        selected_groups = sorted({g for n in nums for g in keys[case]["locator_groups"][n-1]})
        complete[case] = {**keys[case], "repo_id": cases[case]["repo_id"], "verdict": label,
                          "cited_feature_groups": selected_groups,
                          "citations": [cases[case]["locators"][n-1] for n in sorted(nums)]}
    if not complete or set(complete) != set(cases):
        raise ValueError("Every sampled run needs one explicit human verdict")
    results = [complete[case] for case in sorted(complete)]
    by_group = {group: {v: sum(x["group"] == group and x["verdict"] == v for x in results)
                        for v in VERDICTS} for group in ("riser", "control")}
    supported = [x["case_id"] for x in results if x["group"] == "riser" and x["verdict"] == "supported_anomaly"
                 and any(x["ablations"][g]["rank_drop_without_group"] > 0 for g in x["cited_feature_groups"])]
    entrants = set(source["comparison"]["entrants"])
    new_top_k = [case for case in supported if cases[case]["run_id"] in entrants]
    judged = {g: v["ordinary_context"] + v["supported_anomaly"] for g, v in by_group.items()}
    course = source["mode"] == "full" and source["source_kind"] == "course"
    formal = course and all(judged.values())
    sampled_entrants = [x for x in results if x["group"] == "riser" and x["run_id"] in entrants]
    unresolved = [x["case_id"] for x in sampled_entrants if x["verdict"] == "insufficient_evidence" or
                  (x["verdict"] == "supported_anomaly" and not x["cited_feature_groups"])]
    observed = None
    if formal and new_top_k:
        observed = True
    elif formal and ((sampled_entrants and not unresolved) or not entrants):
        observed = False
    report = {"review_batch": source["batch_id"], "upstream_batch": source["upstream_batch"],
              "p06_batch": source["p06_batch"], "source_kind": source["source_kind"], "mode": source["mode"],
              "reviewer": reviewer, "blind_review_attested": attest_blind_review, "simulated_verdicts": simulated_verdicts, "split_counts": source["split_counts"],
              "comparison": source["comparison"], "cohort": source["cohort"], "evidence_sha256": source["evidence_sha256"],
              "by_group": by_group, "cases_with_evidence": source["cases_with_evidence"],
              "adjudicated_by_group": judged, "sampled_riser_entrants": len(sampled_entrants),
              "entrants_with_unresolved_evidence": unresolved, "cases": results, "supported_risers_with_rank_drop_after_ablation": supported,
              "supported_new_top_k_cases": new_top_k,
              "reliable_additional_top_k_case_observed_in_sample": observed, "formal_acceptance": formal,
              "status": ("success" if formal else "insufficient_evidence" if course else "development_only"),
              "limitations": "Blinded human judgments apply to sampled eligible runs. Ablation measures rank sensitivity."}
    batch_id = "p07-verdicts-" + digest(report)
    report["batch_id"] = batch_id
    output_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_root) as scratch:
        stage = Path(scratch) / "result"
        stage.mkdir()
        write_json(stage / "report.json", report)
        return publish(stage, output_root / batch_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    start = commands.add_parser("prepare")
    start.add_argument("--batch-dir", type=Path, required=True)
    start.add_argument("--output-root", type=Path, required=True)
    start.add_argument("--evidence-dir", type=Path, help="P06 batch with the accepted log_evidence.parquet")
    for flag, value in (("top-k", 20), ("min-rise", 10), ("sample-size", 12),
                        ("seed", 20261202), ("max-locators", 12)):
        start.add_argument("--" + flag, type=int, default=value)
    finish = commands.add_parser("finalize")
    finish.add_argument("--review-dir", type=Path, required=True)
    finish.add_argument("--verdicts", dest="verdict_path", type=Path, required=True)
    finish.add_argument("--output-root", type=Path, required=True)
    finish.add_argument("--reviewer", help="Name of the person who completed the blind review")
    finish.add_argument("--attest-blind-review", action="store_true")
    finish.add_argument("--simulated-verdicts", action="store_true", help="Scripted return for a fixture only")
    args = vars(parser.parse_args())
    operation = args.pop("command")
    path = prepare(**args) if operation == "prepare" else finalize(**args)
    result = read_json(path / ("manifest.json" if operation == "prepare" else "report.json"))
    print(json.dumps({"batch_dir": str(path), "status": result["status"],
                      "formal_acceptance": result["formal_acceptance"]}))


if __name__ == "__main__":
    main()
