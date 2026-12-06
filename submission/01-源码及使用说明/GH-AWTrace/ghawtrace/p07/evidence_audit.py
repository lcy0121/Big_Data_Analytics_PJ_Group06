"""Reproduce the P07 AI evidence review and the separate, post-ranking entrant audit."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file, write_json
from . import blind_handoff, review


def check_packet(frozen, model, p06, original, scratch):
    manifest = review.read_json(original / "manifest.json")
    rebuilt = review.prepare(model, scratch / "rebuilt", p06, **manifest["config"])
    if (review.read_json(rebuilt / "manifest.json") != manifest or manifest["mode"] != "full"
            or manifest["source_kind"] != "course" or manifest["batch_id"] != frozen["review_batch"]):
        raise ValueError("The reproduced course review differs from the frozen sample")
    handoff = blind_handoff.export(rebuilt, p06, scratch / "reviewer.zip")
    if (handoff["sha256"] != frozen["reviewer_zip_sha256"] or frozen["reviewer_kind"] != "AI"
            or frozen["human_review_performed"] is not False):
        raise ValueError("Expected the AI assessment of this exact blind packet")
    cases = review.read_rows(rebuilt / "blind/cases.jsonl")
    keys = review.read_rows(rebuilt / "private/key.jsonl")
    counts = defaultdict(Counter)
    for case, key, decision in zip(cases, keys, frozen["cases"], strict=True):
        for field in ("case_id", "run_id"):
            if not case[field] == key[field] == decision[field]:
                raise ValueError("A frozen assessment has a different case identity")
        refs = decision["locator_numbers"]
        label = decision["verdict"]
        if (label not in review.VERDICTS or len(refs) != len(set(refs))
                or any(type(n) is not int or not 1 <= n <= len(case["locators"]) for n in refs)
                or (label != "insufficient_evidence" and not refs)):
            raise ValueError(f"Invalid verdict or citation for {case['case_id']}")
        counts[key["group"]][label] += 1
    group_counts = {group: {label: counter[label] for label in review.VERDICTS}
                    for group, counter in counts.items()}
    return manifest, group_counts


def audit_entrants(model, p06, p01, manifest):
    source = review.read_json(model / "manifest.json")["inputs"]
    if review.read_json(p01 / "manifest.json")["batch_id"] != source["p01_batch"]:
        raise ValueError("P01 run outcomes belong to a different batch")
    for name, checksum in source["p01_inputs"].items():
        if sha256_file(p01 / name) != checksum:
            raise ValueError(f"P01 input changed: {name}")
    ids = manifest["comparison"]["entrants"]
    filters = [("run_id", "in", ids)]
    fields = ["run_id", "repo_id", "workflow_path", "conclusion", "run_attempts"]
    outcomes = {r["run_id"]: r for r in pq.read_table(p01 / "runs_input.parquet", columns=fields, filters=filters).to_pylist()}
    ranks = {r["run_id"]: r for r in manifest["comparison"]["top_k_union"]}
    ablated = defaultdict(dict)
    for row in pq.read_table(model / "ablations.parquet", filters=filters).to_pylist():
        ablated[row["run_id"]][row["feature_group"]] = row["ablated_rank"]
    logs = defaultdict(list)
    for row in pq.read_table(p06 / "log_evidence.parquet", filters=filters).to_pylist():
        logs[row["run_id"]].append(row)
    archives = {(r["repo_id"], r["run_id"], r["attempt"]): r for r in
                pq.read_table(p01 / "attempt_index.parquet", filters=filters).to_pylist() if r["archive_bytes"] > 0}
    candidates = pq.read_table(model / "candidates.parquet").to_pylist()
    eligible = {r["run_id"]: r for r in candidates if r["exclusion"] is None}
    by_workflow = defaultdict(list)
    for r in eligible.values():
        by_workflow[r["repo_id"], r["workflow_path"]].append(r)
    results = []
    for run in ids:
        row = eligible[run]
        item = outcomes[run]
        if (item["repo_id"], item["workflow_path"]) != (row["repo_id"], row["workflow_path"]):
            raise ValueError(f"Outcome key mismatch for {run}")
        lines = sorted(logs[run], key=lambda e: (e["attempt"], e["member"], e["line_no"]))
        labels = Counter(label for e in lines for label in e["labels"])
        for group in source["p06"]["feature_groups"]:
            if labels[group] != row[f"fp_{group}_count"]:
                raise ValueError(f"Fingerprint lines and counts differ for {run} / {group}")
        first_locator = None
        for evidence in lines:
            archive = archives.get((row["repo_id"], run, evidence["attempt"]))
            if evidence["repo_id"] != row["repo_id"] or archive is None:
                raise ValueError(f"Evidence outside the indexed archive for {run}")
            if first_locator is None:
                first_locator = {**evidence, "tar_path": archive["tar_path"], "tar_member": archive["tar_member"]}
        prior = [p["fp_internal_retry_count"] for p in by_workflow[row["repo_id"], row["workflow_path"]]
                 if p["score_at_utc"] < row["created_at_utc"]]
        retries = row["fp_internal_retry_count"]
        results.append({**item, **ranks[run], "ablation_ranks": ablated[run], "signal_lines": dict(labels),
                        "redacted_lines": len(lines), "first_locator": first_locator,
                        "prior_eligible_runs": len(prior), "prior_retry_median": median(prior) if prior else None,
                        "prior_retry_maximum": max(prior) if prior else None,
                        "prior_at_or_above_current": sum(n >= retries for n in prior) if prior else None})
    return results


def audit(frozen_path, model, p06, p01, packet):
    frozen = review.read_json(frozen_path)
    with TemporaryDirectory() as temp:
        manifest, counts = check_packet(frozen, model, p06, packet, Path(temp))
    entrants = audit_entrants(model, p06, p01, manifest)
    comp = manifest["comparison"]
    sample_ids = {r["run_id"] for r in frozen["cases"]}
    return {
        "task": "P07-T03", "status": "completed_ai_evidence_review", "report_author": "刘陈昱",
        "reviewer": frozen["reviewer"],
        "reviewer_kind": "AI", "human_review_performed": False, "human_blind_acceptance": False,
        "frozen_decisions_sha256": sha256_file(frozen_path), "review_batch": manifest["batch_id"],
        "model_batch": manifest["upstream_batch"], "p06_batch": manifest["p06_batch"],
        "ground_truth_available": False,
        "scope": "Masked AI assessments use redacted excerpts only. The separate entrant audit is descriptive, "
                 "uses unmasked ranks and platform outcomes, and does not establish anomaly ground truth.",
        "split_counts": manifest["split_counts"], "evaluation_top_k": comp["effective_k"],
        "overlap": comp["overlap"], "jaccard": comp["jaccard"],
        "masked_sample": {"by_group": counts, "cases_with_evidence": manifest["cases_with_evidence"],
                          "sampled_entrants": len(sample_ids.intersection(comp["entrants"]))},
        "post_ranking_audit": {
            "selection": "all joint evaluation Top-K entrants outside the structured Top-K",
            "prior_reference": "earlier paired runs of the same repository and exact workflow path scored before the entrant started",
            "runs": entrants, "platform_conclusions": dict(Counter(x["conclusion"] for x in entrants)),
            "redacted_lines": sum(x["redacted_lines"] for x in entrants),
            "rank_drops_without_internal_retry": sum(x["ablation_ranks"]["internal_retry"] > x["joint_rank"] for x in entrants),
            "outside_top_k_without_internal_retry": sum(x["ablation_ranks"]["internal_retry"] > comp["effective_k"] for x in entrants),
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("frozen", "model", "p06", "p01", "packet", "output"):
        parser.add_argument("--" + arg, type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    if output == args.frozen.resolve() or any(output.is_relative_to(p.resolve()) for p in
                                              (args.model, args.p06, args.p01, args.packet)):
        parser.error("Choose a report path outside the frozen inputs")
    result = audit(args.frozen, args.model, args.p06, args.p01, args.packet)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        staged = Path(temp) / "report.json"
        write_json(staged, result)
        staged.replace(output)
