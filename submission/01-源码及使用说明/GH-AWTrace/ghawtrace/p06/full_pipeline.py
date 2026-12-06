"""Build a verified course P06 batch with one fingerprint per archived run."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict
import json
from multiprocessing import get_context
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from ..inputs import ATTEMPT_INDEX_SCHEMA
from ..p05.lifecycle_pipeline import publish
from ..p07.cohort import REPORTS, archive_keys, digest, matching_rows, success, utc
from ..pipeline import file_snapshot, p01_batch_id, sha256_file
from .fingerprint import (
    ATTEMPT_SCHEMA, EVIDENCE_SCHEMA, FEATURE_GROUPS, GROUPS, RULE_VERSION, collect_fingerprint,
)
from .parse_logs import DEFAULT_LIMITS, PARSER_VERSION, ParseLimits, add_limit_arguments, parse_index


VERSION = 2
ATTEMPT_FULL_SCHEMA = ATTEMPT_SCHEMA.append(pa.field("latest_log_at_utc", pa.timestamp("us", tz="UTC")))
RUN_SCHEMA = pa.schema([
    ("repo_id", pa.int64()), ("run_id", pa.int64()), ("archive_count", pa.int64()),
    ("parsed_attempts", pa.int64()), ("eligible_lines", pa.int64()),
    ("available_at_utc", pa.timestamp("us", tz="UTC")),
    *(ATTEMPT_SCHEMA.field(name) for columns in FEATURE_GROUPS.values() for name in columns),
])
OUTPUTS = ("attempt_fingerprint.parquet", "run_fingerprint.parquet", "log_evidence.parquet")


def validate_sources(batch, coverage_path, baseline_path):
    p01, coverage, baseline = (success(path) for path in (
        batch / "manifest.json", coverage_path, baseline_path,
    ))
    source_paths = [entry["path"] for entry in p01["inputs"]]
    audited_tar_names = [entry["tar"] for entry in coverage["tar_inventory"]]
    if len(set(source_paths)) != len(source_paths) or len(set(audited_tar_names)) != len(audited_tar_names):
        raise ValueError("Duplicate input paths in the P01 or P02 TAR inventory")
    if p01_batch_id(p01["inputs"], p01["parameters"]) != p01["batch_id"]:
        raise ValueError("P01 batch identity does not match its input inventory and parameters")
    inputs = baseline["inputs"]
    if (p01["parameters"]["mode"] != "full" or
            p01["batch_id"] != coverage["p01_batch"] or
            p01["batch_id"] != inputs["p01_batch"] or
            coverage["mode"] != "full" or
            coverage["input_sha256"] != inputs["p01_inputs"] or
            coverage["totals"] != inputs["coverage_totals"] or
            any(coverage["issues"].values()) or not inputs["p02_batch"]):
        raise ValueError("P01, P02 coverage and the accepted P07 baseline disagree")
    for name, expected in coverage["input_sha256"].items():
        path = batch / name
        if (sha256_file(path) != expected or path.stat().st_size != p01["outputs"][name]["bytes"] or
                pq.ParquetFile(path).metadata.num_rows != p01["outputs"][name]["rows"]):
            raise ValueError(f"P01 artifact disagrees with the coverage audit: {name}")
    totals = coverage["totals"]
    reads = p01["outputs"]
    if (reads["runs_input.parquet"]["rows"] != totals["total_runs"] or
            reads["attempt_index.parquet"]["rows"] != totals["zip_members"]):
        raise ValueError("P01 artifact counts disagree with the coverage audit")
    tar_inputs = {entry["path"]: entry for entry in p01["inputs"] if entry["path"].startswith("logs/")}
    audit_tars = {"logs/" + entry["tar"]: entry for entry in coverage["tar_inventory"]}
    if set(tar_inputs) != set(audit_tars) or len(tar_inputs) != totals["tar_files"]:
        raise ValueError("P01 TAR inventory disagrees with the coverage audit")
    provenance = {
        "p01_batch": p01["batch_id"], "p02_batch": inputs["p02_batch"],
        "attempt_index_sha256": coverage["input_sha256"]["attempt_index.parquet"],
        "runs_input_sha256": coverage["input_sha256"]["runs_input.parquet"],
        "coverage_receipt_sha256": sha256_file(coverage_path),
        "baseline_receipt_sha256": sha256_file(baseline_path),
    }
    return totals, tar_inputs, audit_tars, provenance


def process_tar(root, relative_path, rows, expected, limits):
    location = (root / relative_path).resolve()
    if location != root / relative_path or not location.is_relative_to(root):
        raise ValueError(f"Invalid audited TAR location: {relative_path}")
    before = file_snapshot(location)
    if before[1] != expected["bytes"] or sha256_file(location) != expected["sha256"]:
        raise ValueError(f"Raw TAR disagrees with P01: {relative_path}")
    parsed, evidence = [], []
    for row in parse_index(rows, root, collect=collect_fingerprint, limits=limits):
        key = {field: row[field] for field in ("repo_id", "run_id", "attempt")}
        evidence.extend({**key, **line} for line in row.pop("_evidence", []))
        row["latest_log_at_utc"] = utc(row.pop("_latest_log_utc", None))
        parsed.append(row)
    if file_snapshot(location) != before:
        raise ValueError(f"Raw TAR changed during P06: {relative_path}")
    return parsed, evidence


def collect_archives(root, groups, inventory, workers, limits):
    ordered = sorted(groups, key=lambda path: (-inventory[path]["bytes"], path))
    attempts, evidence = [], []

    def save(results):
        for number, (parsed, lines) in enumerate(results, 1):
            attempts.extend(parsed)
            evidence.extend(lines)
            if number % 12 == 0 or number == len(ordered):
                print(f"P06: {number}/{len(ordered)} TARs, {len(attempts)} attempts", file=sys.stderr, flush=True)

    if workers == 1:
        save(process_tar(root, path, groups[path], inventory[path], limits) for path in ordered)
    else:
        with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
            pending = [pool.submit(process_tar, root, path, groups[path], inventory[path], limits) for path in ordered]
            save(future.result() for future in as_completed(pending))
    attempts.sort(key=lambda row: (row["run_id"], row["attempt"]))
    evidence.sort(key=lambda row: (row["run_id"], row["attempt"], row["member"], row["line_no"]))
    return attempts, evidence


def summarize_runs(attempts, source_runs):
    groups = defaultdict(list)
    for row in attempts:
        groups[row["run_id"]].append(row)
    result = []
    states = dict.fromkeys((
        "usable_runs", "available_after_run_update", "available_without_run_update",
        "parsed_runs", "parsed_zero_line_runs", "unparsed_runs", "partial_parse_runs", "hit_runs",
    ), 0)
    for run_id, rows in sorted(groups.items()):
        source = source_runs[run_id]
        repo_id = source["repo_id"]
        if any(row["repo_id"] != repo_id for row in rows):
            raise ValueError(f"P01 run and archive repositories disagree for {run_id}")
        parsed = [row for row in rows if row["parse_status"] == "parsed"]
        eligible = sum(row["eligible_lines"] for row in parsed)
        created, updated = utc(source["created_at"]), utc(source["updated_at"])
        record = {
            "repo_id": repo_id, "run_id": run_id, "archive_count": len(rows),
            "parsed_attempts": len(parsed), "eligible_lines": eligible, "available_at_utc": None,
        }
        if eligible:
            known = [row["latest_log_at_utc"] for row in parsed if row["latest_log_at_utc"]]
            if updated:
                known.append(updated)
            observed = max(known, default=None)
            if created is None or observed is None or observed < created:
                raise ValueError(f"Invalid log observation time for run {run_id}")
            record["available_at_utc"] = observed
            states["available_after_run_update"] += int(updated is not None and observed > updated)
            states["available_without_run_update"] += int(updated is None)
            states["usable_runs"] += 1
        states["parsed_runs"] += int(bool(parsed))
        states["parsed_zero_line_runs"] += int(bool(parsed) and not eligible)
        states["unparsed_runs"] += int(not parsed)
        states["partial_parse_runs"] += int(0 < len(parsed) < len(rows))
        any_hit = False
        for count, rate in FEATURE_GROUPS.values():
            hits = sum(row[count] for row in parsed)
            record[count] = hits if eligible else None
            record[rate] = 100.0 * hits / eligible if eligible else None
            any_hit |= hits > 0
        states["hit_runs"] += int(any_hit)
        result.append(record)
    return result, states


def verify_outcomes(attempts, evidence, index_rows, run_rows, totals):
    row_counts = {(row["run_id"], row["attempt"]): row for row in attempts}
    index_keys = {(row["run_id"], row["attempt"]) for row in index_rows}
    if len(attempts) != len(row_counts) or set(row_counts) != index_keys:
        raise ValueError("P06 attempt outcomes do not reconcile to the P01 index")
    keys, hits = set(), defaultdict(Counter)
    for row in evidence:
        attempt_key = row["run_id"], row["attempt"]
        key = (*attempt_key, row["member"], row["line_no"])
        attempt = row_counts[attempt_key]
        if (key in keys or row["repo_id"] != attempt["repo_id"] or
                row["member"] not in attempt["members"] or row["line_no"] < 1 or
                not row["labels"] or len(row["labels"]) != len(set(row["labels"])) or
                not set(row["labels"]).issubset(GROUPS)):
            raise ValueError("Invalid or duplicate P06 evidence line")
        keys.add(key)
        hits[attempt_key].update(row["labels"])
    for attempt_key, row in row_counts.items():
        for group, (count, _) in FEATURE_GROUPS.items():
            expected = hits[attempt_key][group]
            if (row.get(count) or 0) != expected:
                raise ValueError(f"Attempt {attempt_key} has inconsistent P06 evidence")
    if len(run_rows) != totals["archived_run_ids"] or sum(r["archive_count"] for r in run_rows) != len(attempts):
        raise ValueError("Run counts do not reconcile to the P02 coverage audit")


def verify_reused_outputs(target):
    manifest = success(target / "manifest.json")
    for name in OUTPUTS:
        path = target / name
        expected = manifest["outputs"][name]
        if (path.stat().st_size != expected["bytes"] or sha256_file(path) != expected["sha256"] or
                pq.ParquetFile(path).metadata.num_rows != expected["rows"]):
            raise ValueError(f"P06 reuse verification failed for {name}: digest or row count mismatch")


def prepare(batch, input_root, output_root, coverage_path, baseline_path, workers, *, limits=DEFAULT_LIMITS):
    batch, input_root, output_root = (path.resolve() for path in (batch, input_root, output_root))
    if not input_root.is_dir() or output_root.is_relative_to(input_root) or output_root.is_relative_to(batch):
        raise ValueError("Choose an existing P01 input root and a separate P06 output root")
    if workers < 1:
        raise ValueError("Worker count must be positive")
    source_files = [batch / name for name in ("manifest.json", "runs_input.parquet", "attempt_index.parquet")]
    source_files.extend((coverage_path, baseline_path))
    before = {path: file_snapshot(path) for path in source_files}
    totals, tar_inputs, audit_tars, provenance = validate_sources(batch, coverage_path, baseline_path)
    code = {
        name: sha256_file(Path(__file__).with_name(name))
        for name in ("full_pipeline.py", "fingerprint.py", "parse_logs.py")
    }
    config = {"version": VERSION, "parser_version": PARSER_VERSION, "rule_version": RULE_VERSION,
              "pyarrow": pa.__version__, "source_kind": "course", "parse_limits": asdict(limits),
              "availability": "max(P01 run updated_at, latest eligible Agent log timestamp)"}
    batch_id = "p06-" + digest([provenance, config, code])

    def build(staging):
        rows = pq.read_table(batch / "attempt_index.parquet", schema=ATTEMPT_INDEX_SCHEMA).to_pylist()
        keys = archive_keys(rows)
        grouped = defaultdict(list)
        for row in rows:
            grouped[row["tar_path"]].append(row)
        if (len(keys) != totals["archived_run_ids"] or
                len({repo for repo, _ in keys.values()}) != totals["covered_repos"] or
                set(grouped) != set(audit_tars) or
                any(len(entries) != audit_tars[path]["zip_members"] or
                    {row["repo_id"] for row in entries} != {audit_tars[path]["repo_id"]} or
                    len({row["run_id"] for row in entries}) != audit_tars[path]["distinct_run_ids"]
                    for path, entries in grouped.items())):
            raise ValueError("Attempt archive groups disagree with the P02 coverage audit")
        runs = matching_rows(batch / "runs_input.parquet", keys, ["repo_id", "run_id", "created_at", "updated_at"])
        attempts, evidence = collect_archives(input_root, grouped, tar_inputs, workers, limits)
        run_rows, states = summarize_runs(attempts, runs)
        verify_outcomes(attempts, evidence, rows, run_rows, totals)
        if any(file_snapshot(path) != stamp for path, stamp in before.items()):
            raise ValueError("P06 upstream artifacts changed while building")
        schemas = (ATTEMPT_FULL_SCHEMA, RUN_SCHEMA, EVIDENCE_SCHEMA)
        outputs = {}
        for name, schema, records in zip(OUTPUTS, schemas, (attempts, run_rows, evidence), strict=True):
            path = staging / name
            pq.write_table(pa.Table.from_pylist(records, schema=schema), path)
            outputs[name] = {"rows": len(records), "bytes": path.stat().st_size, "sha256": sha256_file(path)}
        denominator = totals["total_runs"]
        coverage = {
            "total_runs": denominator, "archive_runs": len(run_rows), "no_archive_runs": denominator - len(run_rows),
            "archive_attempts": len(attempts), **states,
            "archive_rate": len(run_rows) / denominator,
            "usable_rate_of_all_runs": states["usable_runs"] / denominator,
            "usable_rate_of_archived_runs": states["usable_runs"] / len(run_rows),
            "hit_rate_of_all_runs": states["hit_runs"] / denominator,
        }
        return outputs, {
            **provenance, "source_kind": "course", "feature_groups": FEATURE_GROUPS, "config": config,
            "code_sha256": code, "coverage": coverage,
            "parse_status_counts": dict(Counter(row["parse_status"] for row in attempts)),
            "error_counts": dict(Counter(row["error_code"] for row in attempts if row["error_code"])),
            "signal_counts": {group: sum(row[count] or 0 for row in run_rows)
                              for group, (count, _) in FEATURE_GROUPS.items()},
            "evidence_rows": len(evidence),
        }

    target, reused = publish(output_root, batch_id, OUTPUTS, build)
    if reused:
        verify_reused_outputs(target)
    return target, reused


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, required=True, help="P01 full batch")
    parser.add_argument("--input-root", type=Path, required=True, help="P01 input root containing logs/")
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--coverage-report", type=Path, default=REPORTS / "p02/p02_t04_coverage.json")
    parser.add_argument("--baseline-report", type=Path, default=REPORTS / "p07/p07_structured_acceptance.json")
    parser.add_argument("--workers", type=int, default=4)
    add_limit_arguments(parser)
    args = parser.parse_args()
    limits = ParseLimits(args.max_line_bytes, args.max_attempt_bytes, args.max_members)
    batch, reused = prepare(args.batch, args.input_root, args.output_root,
                            args.coverage_report, args.baseline_report, args.workers, limits=limits)
    print(json.dumps({"batch_dir": str(batch), "reused": reused}, sort_keys=True))


if __name__ == "__main__":
    main()
