"""Read back a P07 candidate ledger and validate its temporal and paired ranking contract."""

import argparse
import json
import math
from pathlib import Path

import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file, write_json
from .cohort import SPLITS, count_splits, split_at, success, utc


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify(folder):
    manifest = success(folder / "manifest.json")
    tables = {}
    for name in ("candidates.parquet", "rankings.parquet", "ablations.parquet"):
        path = folder / name
        output = manifest["outputs"][name]
        table = pq.read_table(path)
        require((path.stat().st_size, table.num_rows, sha256_file(path)) ==
                (output["bytes"], output["rows"], output["sha256"]), f"Bad P07 output: {name}")
        tables[name] = table.to_pylist()
    candidates, rankings, ablations = tables.values()
    selected = {}
    ids = set()
    for row in candidates:
        rid = row["run_id"]
        require(rid not in ids, "Duplicate ledger ID")
        ids.add(rid)
        created, scored, cutoff = (utc(row[k]) for k in ("created_at_utc", "score_at_utc", "cutoff_utc"))
        require(created and (not scored or scored >= created) and split_at(scored) == row["split"],
                "Invalid run score time or split")
        require(cutoff is None or cutoff <= created, "As-of cutoff after target creation")
        if row["exclusion"] is None:
            require(cutoff and scored and row["structured_exclusion"] is None, "Unusable structured row")
            if manifest["experiment"] == "paired":
                require(row["parsed_attempts"] > 0 and row["eligible_lines"] > 0 and
                        created <= utc(row["fingerprint_available_at_utc"]) <= scored and row["p06_exclusion"] is None,
                        "Unusable fingerprint")
            selected[rid] = row
    universe = manifest["universe"]
    require(universe["without_archive"] + universe["archived"] == universe["runs"] and
            len(ids) + universe["outside_sample"] == universe["archived"], "Cohort universe mismatch")
    require(count_splits(candidates, "exclusion") == manifest["exclusions_by_score_time_split"],
            "Cohort exclusion counts differ")
    require(len(rankings) == len(selected) and {r["run_id"] for r in rankings} == set(selected),
            "Rankings and eligible runs differ")
    for row in rankings:
        src = selected[row["run_id"]]
        require(all(row[k] == src[k] for k in ("repo_id", "workflow_path", "split", "score_at_utc")),
                "Model row identity differs from ledger")
    concepts = ["structured", "joint"] if manifest["experiment"] == "paired" else ["structured"]
    counts = {}
    for split in SPLITS:
        part = [row for row in rankings if row["split"] == split]
        counts[split] = len(part)
        for model in concepts:
            require(all(math.isfinite(r[model + "_score"]) for r in part), "Nonfinite model score")
            ordered = sorted(part, key=lambda r: (-r[model + "_score"], r["run_id"]))
            require([r[model + "_rank"] for r in ordered] == list(range(1, len(part) + 1)), "Invalid model ranks")
    require(counts == manifest["model_rows_by_split"] and min(counts.values()) > 0, "Bad model counts")
    require(all(model["training_rows"] == counts["train"] for model in manifest["models"].values()),
            "Training denominator differs from training split")
    for name in concepts:
        model = manifest["models"][name]
        if model.get("fit_status") == "no_varying_training_features":
            require(not model["design_columns"] and all(r[name + "_score"] == 0.5 for r in rankings),
                    "A degenerate training design must have neutral tied scores")
    if "joint" in concepts and manifest["models"]["joint"].get("added_columns") == []:
        require(all(r["joint_score"] == r["structured_score"] and r["joint_rank"] == r["structured_rank"]
                    for r in rankings), "A joint model with no new effective columns changed the baseline")
    if manifest["experiment"] == "structured_only":
        require(manifest["inputs"]["p06"] is None and
                all(r["joint_score"] is None and r["joint_rank"] is None for r in rankings) and not ablations,
                "Unexpected joint result in a structured-only experiment")
    else:
        groups = set(manifest["inputs"]["p06"]["feature_groups"])
        evaluation = {r["run_id"]: r for r in rankings if r["split"] == "evaluation"}
        require({r["feature_group"] for r in ablations} == groups, "Missing ablation group")
        for group in groups:
            rows = [r for r in ablations if r["feature_group"] == group]
            require(len(rows) == len(evaluation) and {r["run_id"] for r in rows} == set(evaluation),
                    "Ablation cohort mismatch")
            require(all(r["repo_id"] == evaluation[r["run_id"]]["repo_id"] and r["split"] == "evaluation" and
                        math.isfinite(r["ablated_score"]) for r in rows), "Invalid ablation record")
            ordered = sorted(rows, key=lambda r: (-r["ablated_score"], r["run_id"]))
            require([r["ablated_rank"] for r in ordered] == list(range(1, len(rows) + 1)), "Invalid ablation ranks")
    return {"status": "success", **{k: manifest[k] for k in ("batch_id", "mode", "experiment", "inputs", "config",
            "environment", "code_sha256", "universe", "candidates_by_created_month", "exclusions_by_score_time_split",
            "model_rows_by_split", "models", "outputs")}, "verified_rank_rows": len(rankings),
            "verified_ablation_rows": len(ablations), "verified_candidate_rows": len(candidates)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = verify(args.batch)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        write_json(args.output, report)
    print(json.dumps({k: report[k] for k in ("status", "batch_id", "mode", "experiment", "model_rows_by_split")}))


if __name__ == "__main__":
    main()
