"""Build the P07 archive-candidate baseline, or a paired comparison with P06 fingerprints."""

import argparse
from collections import Counter
import json
from pathlib import Path
import platform

import numpy
import pyarrow as pa
import pyarrow.parquet as pq
import sklearn

from ghawtrace.feature_pipeline import file_snapshot, sha256_file
from ghawtrace.p05.lifecycle_pipeline import publish
from .cohort import (EVALUATION_START, VALIDATION_START, archive_keys, build_candidates, count_splits,
                     digest, receipt_paths, success, verify_batches)
from .model import MAX_SAMPLES, SEED, TREES, attach_fingerprints, fingerprint_contract, rank_candidates

VERSION = 2
STAMP = pa.timestamp("us", tz="UTC")
RANK_SCHEMA = pa.schema([("run_id", pa.int64()), ("repo_id", pa.int64()), ("workflow_path", pa.string()),
                         ("score_at_utc", STAMP), ("split", pa.string()), ("structured_score", pa.float64()),
                         ("structured_rank", pa.int64()), ("joint_score", pa.float64()), ("joint_rank", pa.int64())])
ABLATION_SCHEMA = pa.schema([("run_id", pa.int64()), ("repo_id", pa.int64()), ("split", pa.string()),
                             ("feature_group", pa.string()), ("ablated_score", pa.float64()), ("ablated_rank", pa.int64())])


def fingerprint_input(path, provenance):
    manifest = success(path / "manifest.json")
    source_kind = manifest["source_kind"]
    if (not manifest.get("batch_id") or source_kind not in ("course", "fixture") or
            manifest["p01_batch"] != provenance["p01_batch"] or
            manifest["attempt_index_sha256"] != provenance["p01_inputs"]["attempt_index.parquet"] or
            manifest["p02_batch"] != provenance["p02_batch"]):
        raise ValueError("P06 source or archive universe differs from P07")
    fingerprint_contract(manifest["feature_groups"])
    name = "run_fingerprint.parquet"
    expected = manifest["outputs"][name]
    data = path / name
    hashed = sha256_file(data)
    if (hashed != expected["sha256"] or pq.ParquetFile(data).metadata.num_rows != expected["rows"] or
            data.stat().st_size != expected["bytes"]):
        raise ValueError("P06 run_fingerprint.parquet differs from its manifest")
    return {"batch_id": manifest["batch_id"], "source_kind": source_kind,
            "feature_groups": manifest["feature_groups"], "table_sha256": hashed,
            "manifest_sha256": sha256_file(path / "manifest.json")}


def snapshot(p01, p03, p05, fingerprints, replay_dir):
    files = [*receipt_paths(replay_dir), p01 / "manifest.json", p01 / "attempt_index.parquet", p01 / "runs_input.parquet",
             p03 / "manifest.json", p03 / "workflow_asof.parquet", p05 / "manifest.json",
             *sorted((p05 / "run_scores").glob("*.parquet"))]
    if fingerprints:
        files.extend([fingerprints / "manifest.json", fingerprints / "run_fingerprint.parquet"])
    return {p: file_snapshot(p) for p in files}


def prepare(p01, p03, p05, output_root, mode="full", fingerprints=None, replay_dir=None):
    if mode not in ('full', 'sample'):
        raise ValueError('Expected mode full or sample')
    before = snapshot(p01, p03, p05, fingerprints, replay_dir)
    sources = verify_batches(p01, p03, p05, replay_dir)
    if replay_dir is not None:
        sources["replay_receipts_sha256"] = {p.name: sha256_file(p) for p in receipt_paths(replay_dir)}
    sources["p06"] = fingerprint_input(fingerprints, sources) if fingerprints else None
    config = {"version": VERSION, "mode": mode, "sampling": "run_id % 10 == 0" if mode == "sample" else "all",
              "seed": SEED, "trees": TREES, "max_samples": MAX_SAMPLES,
              "clock": "score_at_utc", "validation_start_utc": VALIDATION_START.isoformat(),
              "evaluation_start_utc": EVALUATION_START.isoformat(), "asof_clock": "latest cutoff <= created_at_utc",
              "rank": "descending negative score_samples within split, run_id ascending for ties"}
    environment = {"python": platform.python_version(), "numpy": numpy.__version__, "pyarrow": pa.__version__,
                   "sklearn": sklearn.__version__}
    code = {name: sha256_file(Path(__file__).with_name(name)) for name in ("cohort.py", "model.py", "pipeline.py")}
    batch_id = "p07-" + digest([sources, config, environment, code])
    files = ("candidates.parquet", "rankings.parquet", "ablations.parquet")

    def build(staging):
        totals = sources["coverage_totals"]
        candidates = build_candidates(p01, p03, p05, totals, mode)
        groups = None
        if fingerprints:
            groups = sources["p06"]["feature_groups"]
            full_index = archive_keys(pq.read_table(p01 / "attempt_index.parquet").to_pylist())
            attach_fingerprints(candidates, pq.read_table(fingerprints / "run_fingerprint.parquet").to_pylist(),
                                groups, full_index)
        for row in candidates:
            row["exclusion"] = row["structured_exclusion"] or row.get("p06_exclusion")
        ranks, ablations, models, counts = rank_candidates(candidates, groups)
        outputs = {}
        for name, rows, schema in zip(files, (candidates, ranks, ablations), (None, RANK_SCHEMA, ABLATION_SCHEMA)):
            file = staging / name
            pq.write_table(pa.Table.from_pylist(rows, schema=schema), file)
            outputs[name] = {"rows": len(rows), "bytes": file.stat().st_size, "sha256": sha256_file(file)}
        if snapshot(p01, p03, p05, fingerprints, replay_dir) != before:
            raise ValueError("Upstream inputs changed during the P07 build")
        return outputs, {"mode": mode, "experiment": "paired" if fingerprints else "structured_only",
                         "inputs": sources, "config": config, "environment": environment, "code_sha256": code,
                         "universe": {"runs": totals["total_runs"], "without_archive": totals["total_runs"] - totals["covered_runs"],
                                      "archived": totals["covered_runs"], "outside_sample": totals["covered_runs"] - len(candidates)},
                         "candidates_by_created_month": dict(sorted(Counter(r["created_at_utc"].strftime("%Y-%m") for r in candidates).items())),
                         "exclusions_by_score_time_split": count_splits(candidates, "exclusion"),
                         "models": models, "model_rows_by_split": counts}

    target, reused = publish(output_root, batch_id, files, build)
    if snapshot(p01, p03, p05, fingerprints, replay_dir) != before:
        raise ValueError("Upstream inputs changed while resolving the P07 batch")
    manifest = success(target / "manifest.json")
    if (manifest["inputs"] != sources or manifest["config"] != config or manifest["environment"] != environment or
            manifest["code_sha256"] != code or any(
                sha256_file(target / name) != manifest["outputs"][name]["sha256"] for name in files)):
        raise ValueError("P07 output no longer matches its immutable input/configuration or recorded hashes")
    return target, reused


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("p01", "p03", "p05", "output-root"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--fingerprints", type=Path)
    parser.add_argument("--mode", choices=("sample", "full"), default="full")
    parser.add_argument("--replay-dir", type=Path, help="Use the coverage, profile and backtest receipts of this P08 replay")
    args = parser.parse_args()
    folder, reused = prepare(args.p01, args.p03, args.p05, args.output_root, args.mode, args.fingerprints, args.replay_dir)
    print(json.dumps({"batch_dir": str(folder), "reused": reused}))


if __name__ == "__main__":
    main()
