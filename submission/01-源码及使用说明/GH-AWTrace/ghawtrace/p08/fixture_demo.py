"""Build a small synthetic P06 export for P08 development on an existing P07 baseline."""
import argparse
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file, write_json


def build(config, baseline, output):
    config = Path(config).resolve()
    source = json.loads(config.read_text())
    p01 = (config.parent / source["p01"]).resolve()
    baseline = Path(baseline)
    model = json.loads((baseline / "manifest.json").read_text())
    index = json.loads((p01 / "manifest.json").read_text())
    keys_path = p01 / "attempt_index.parquet"
    candidate_path = baseline / "candidates.parquet"
    if (model["status"] != "success" or model["experiment"] != "structured_only" or model["mode"] != "full"
            or model["inputs"]["p01_batch"] != index["batch_id"]
            or model["inputs"]["p01_inputs"]["attempt_index.parquet"] != sha256_file(keys_path)
            or model["outputs"][candidate_path.name]["sha256"] != sha256_file(candidate_path)):
        raise ValueError("Expected a successful full P07 baseline on the selected P01 archive index")
    p02 = json.loads((config.parent / source["scores"] / "manifest.json").read_text())["p02_batch"]
    if model["inputs"]["p02_batch"] != p02:
        raise ValueError("P07 baseline and query configuration reference different P02 batches")
    fields = ["run_id", "repo_id", "archive_count", "score_at_utc", "split", "exclusion"]
    candidates = sorted(pq.read_table(candidate_path, columns=fields).to_pylist(), key=lambda row: row["run_id"])
    selected = []
    for split in ("train", "validation", "evaluation"):
        pool = [row for row in candidates if row["split"] == split and row["exclusion"] is None]
        multi = next((row for row in pool if row["archive_count"] > 1), None)
        if len(pool) < 15 or multi is None:
            raise ValueError(f"The fixture requires 15 scorable runs and a multi-attempt example in {split}")
        selected.extend([multi, *[row for row in pool if row is not multi][:14]])
    attempts = {}
    for row in pq.read_table(keys_path, columns=["run_id", "attempt"]).to_pylist():
        attempts.setdefault(row["run_id"], []).append(row["attempt"])

    fingerprints, evidence = [], []
    for pos, row in enumerate(selected):
        slot = pos % 15
        hits = 0 if slot in (1, 2, 3) else (slot % 4) + 2
        parsed = 0 if slot == 2 else row["archive_count"]
        eligible = 100 if parsed and slot != 3 else 0
        fingerprints.append({"repo_id": row["repo_id"], "run_id": row["run_id"],
                             "archive_count": row["archive_count"], "parsed_attempts": parsed,
                             "eligible_lines": eligible, "available_at_utc": row["score_at_utc"] if eligible else None,
                             "fp_demo_rate": hits / eligible if eligible else None})
        if hits and slot != 4:
            for line in range(1, hits + 1):
                evidence.append({"repo_id": row["repo_id"], "run_id": row["run_id"],
                                 "attempt": max(attempts[row["run_id"]]), "member": "fixture/job.txt",
                                 "line_no": line, "labels": ["demo_signal"],
                                 "redacted_excerpt": f"[simulated] masked example line {line}"})

    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError("Use an empty output directory for simulated data")
    manifest = {"status": "success", "source_kind": "fixture",
                "p01_batch": index["batch_id"], "p02_batch": p02, "attempt_index_sha256": sha256_file(keys_path),
                "feature_groups": {"demo_signal": ["fp_demo_rate"]}, "outputs": {}}
    for name, records in (("run_fingerprint.parquet", fingerprints), ("log_evidence.parquet", evidence)):
        path = output / name
        pq.write_table(pa.Table.from_pylist(records), path)
        manifest["outputs"][name] = {"bytes": path.stat().st_size, "rows": len(records), "sha256": sha256_file(path)}
    identity = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    manifest["batch_id"] = "fixture-p08-log-lines-v1-" + identity[:16]
    example = selected[30:35]
    cases = dict(zip(("hit", "no_match", "unparsed", "no_eligible_lines", "hit_without_evidence"),
                     (row["run_id"] for row in example)))
    archived = set(attempts)
    for batch in pq.ParquetFile(p01 / "runs_input.parquet").iter_batches(columns=["run_id"], batch_size=256):
        rid = next((value for value in batch.column(0).to_pylist() if value not in archived), None)
        if rid is not None:
            cases["no_archive"] = rid
            break
    selected_ids = {row["run_id"] for row in selected}
    cases["missing_fingerprint"] = next(row["run_id"] for row in candidates if row["run_id"] not in selected_ids)
    cases["hit_attempt"] = max(attempts[cases["hit"]])
    write_json(output / "cases.json", cases)
    write_json(output / "manifest.json", manifest)
    return cases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="P08 config on the P07 upstream batch")
    parser.add_argument("--baseline", type=Path, required=True, help="full P07 structured model directory")
    parser.add_argument("--output", type=Path, required=True, help="empty development-only directory")
    args = parser.parse_args()
    print(json.dumps(build(args.config, args.baseline, args.output), sort_keys=True))


if __name__ == "__main__":
    main()
