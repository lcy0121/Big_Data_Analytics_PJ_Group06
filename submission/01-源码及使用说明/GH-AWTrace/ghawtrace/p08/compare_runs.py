"""Compare two completed, independent P08 replays by business key."""

import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path

import duckdb
from sklearn.metrics import adjusted_rand_score

from ghawtrace.feature_pipeline import sha256_file, write_json
from ghawtrace.p05.backtest import normalized_sha256_file
from ghawtrace.p08 import cluster_integrity
from ghawtrace.p08.run_receipt import snapshot
from ghawtrace.p08.verify_replay import batch, load, need, unique, verify, view


PROFILE_KEYS = {
    "workflow_profile": ("repo_id", "workflow_path"),
    "workflow_week": ("repo_id", "workflow_path", "week_start_utc"),
    "workflow_asof": ("repo_id", "workflow_path", "cutoff_id"),
    "workflow_event_mix": ("repo_id", "workflow_path", "event"),
}
INTERVAL_KEYS = ("repo_id", "workflow_path", "interval_type", "start_week_utc")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def evidence(root, raw_runs, checked):
    observed = verify(root, raw_runs=raw_runs, supplement=root / "supplement")
    # The original RAW files can live outside the exported batch. Its completed validation
    # log still records whether the original files were physically rehashed in that run.
    actual_transcode = observed["source"]["transcode"]
    recorded = checked["source"]["transcode"]["original_raw_rehashed"]
    need(recorded is True, "A run lacks original RAW fingerprint verification")
    if raw_runs is None:
        actual_transcode["original_raw_rehashed"] = recorded
    need(checked == observed, f"Current exported data differs from final verification in {root.name}")


def require_independent(left, right):
    first, second = left["applications"], right["applications"]
    need(set(first) == set(second) and set(first.values()).isdisjoint(second.values())
         and left["batches"]["p02"] != right["batches"]["p02"],
         "Replays reuse a Spark application or the same P02 production batch")


def identical(field, left, right):
    need(left == right, f"{field} differs across the replays")
    return left


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


def compare_keyed(db, first, second, keys, name, *, ignore=(), only=()):
    """Check a bijection and null-safe equality across every selected field, in arbitrary file order."""
    for alias, path in (("first_data", first), ("second_data", second)):
        view(db, alias, path)
    key_list = ", ".join(quoted(k) for k in keys)
    schemas = [dict((row[0], row[1]) for row in db.execute(f"DESCRIBE {t}").fetchall())
               for t in ("first_data", "second_data")]
    if only:
        schemas = [{k:schema[k] for k in (*keys, *only)} for schema in schemas]
    else:
        schemas = [{k:v for k,v in schema.items() if k not in ignore} for schema in schemas]
    schema = identical(name + " field names or types", *schemas)
    counts = [unique(db, t, list(keys)) for t in ("first_data", "second_data")]
    n = identical(name + " row count", *counts)
    compared = [k for k in schema if k not in keys]
    fields = ", ".join("a." + quoted(k) for k in compared)
    other = ", ".join("b." + quoted(k) for k in compared)
    condition = f"ROW({fields}) IS DISTINCT FROM ROW({other})" if compared else "FALSE"
    matched, different = db.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE {condition})
        FROM first_data a JOIN second_data b USING ({key_list})
    """).fetchall()[0]
    need(matched == n, f"{name}: {n - matched} unmatched keys per run")
    need(different == 0, f"{name}: values differ for {different} matched keys")
    return {"rows":n, "keys":list(keys), "compared_fields":len(compared), "different_keys":0,
            "different_rows":different}


def compare_clusters(db, first, second):
    base = compare_keyed(db, first, second, PROFILE_KEYS["workflow_profile"], "P04 workflow population",
                         only=("run_count","cluster_status","single_run_reason"))
    pairs = db.execute("""
        SELECT a.cluster_id,b.cluster_id FROM first_data a JOIN second_data b USING(repo_id,workflow_path)
        ORDER BY repo_id,workflow_path
    """).fetchall()
    need(all((a == -1) == (b == -1) for a,b in pairs), "Single-run workflow assignments differ")
    multi = [(a,b) for a,b in pairs if a != -1]
    assignment_counts = [dict(sorted(Counter(pair[i] for pair in pairs).items())) for i in (0,1)]
    exact = sum(a == b for a,b in multi)
    return {**base, "cluster_sizes_including_isolated":assignment_counts, "isolated":len(pairs)-len(multi),
            "multi_run":len(multi), "multi_run_exact":exact, "multi_run_different":len(multi)-exact,
            "multi_run_exact_rate":exact/len(multi) if multi else None,
            "multi_run_ari":float(adjusted_rand_score(*zip(*multi))) if multi else None,
            "assignment_status":"identical" if exact == len(multi) else "different",
            "confusion":[{"first":a,"second":b,"workflows":n} for (a,b),n in sorted(Counter(multi).items())]}


def cluster_experiment(db, roots):
    export_checks = [cluster_integrity.verify_exports(db, root) for root in roots]
    primary = [root/"clusters-full" for root in roots]
    repeated = [root/"clusters-repeat" for root in roots]
    fields = ("engine","feature_spec","imputation_strategy","k_values","seeds","selected_k","primary_seed",
              "kmeans_params","partitions","script_sha256","spark_version")
    settings = []
    for dirs in (primary, repeated):
        manifests = [load(folder/"manifest.json", True) for folder in dirs]
        settings.append(identical("P04 model settings", *[{k:m[k] for k in fields} for m in manifests]))
    cross = compare_clusters(db, *[p/"workflow_clusters" for p in primary])
    within = []
    for root, first, second in zip(roots, primary, repeated):
        measured = compare_clusters(db, first/"workflow_clusters", second/"workflow_clusters")
        report = load(root/"p04-reports/p04_cluster_acceptance.json", True)["repeat_run"]
        need(measured["multi_run_ari"] == report["ari_vs_primary"] and
             measured["multi_run_exact"] == report["exact_canonical_matches"] and
             measured["multi_run_exact_rate"] == report["exact_match_rate"],
             "P04 within-run partition agreement differs from published metrics")
        within.append({k:measured[k] for k in ("multi_run_ari","multi_run_exact","multi_run_exact_rate",
                                               "multi_run_different","cluster_sizes_including_isolated")})
    cross.update(export_checks=export_checks, export_verifier_sha256=sha256_file(Path(cluster_integrity.__file__)),
                 settings_sha256=digest(settings), selected_k=settings[0]["selected_k"],
                 primary_seed=settings[0]["primary_seed"], partitions=[s["partitions"] for s in settings],
                 within_run_repartition=within)
    return cross


def compare_review(roots, receipts):
    reports = [load(root/"t03.json", True) for root in roots]
    fields = ("config","seed","windows","evaluation_round","review","review_sizes","evaluation_window",
              "alarms_per_window","asof","low_support","replay","sensitivity","tuning","truncation","data_cut_checks")
    outcomes = identical("T03 scores, windows or review results",
                         *[{k:r[k] for k in fields} for r in reports])
    folders = [root/"backtest"/info["batches"]["t03"] for root,info in zip(roots,receipts)]
    review = {}
    for kind in ("runs","intervals"):
        csv_files = [p/f"review_{kind}.csv" for p in folders]
        keys = identical("T03 blinded keys for " + kind, *[load(p/f"review_{kind}_key.json") for p in folders])
        csv_sha = identical("T03 existing verdicts for " + kind, *map(normalized_sha256_file, csv_files))
        with csv_files[0].open(encoding="utf-8",newline="") as stream:
            rows = list(csv.DictReader(stream))
        blind = keys["review_id"]
        recorded = {row["review_id"]:row["sample_key"] for row in rows if row["verdict"].strip()}
        need(len(rows) == len(blind) and recorded == {k:v["sample_key"] for k,v in blind.items()},
             f"T03 {kind} missing verdict or a mismatched sample key")
        review[kind] = {"filled_verdicts":len(recorded), "blind_keys_sha256":digest(keys),
                        "verdicts_lf_sha256":csv_sha, "sample_keys_sha256":digest(sorted(recorded.values()))}
    return {"evaluation_round":outcomes["evaluation_round"], "alarms":outcomes["evaluation_window"]["alarms"],
            "compared_result_fields":list(fields), "outcomes_sha256":digest(outcomes), "judgements":review}


def compare(left, right, raw_runs=None):
    roots = [Path(left).resolve(), Path(right).resolve()]
    need(roots[0] != roots[1], "The two replay directories are the same")
    # Fail early for a copied or renamed first run.
    checked = [load(r/"checked.json", True) for r in roots]
    receipts = [snapshot(r,c) for r,c in zip(roots,checked)]
    require_independent(*receipts)
    for root, saved in zip(roots, checked):
        evidence(root, raw_runs, saved)
    p01 = [batch(r/"p01")[1] for r in roots]
    inventory = identical("P01 teacher source inventory", *[m["inputs"] for m in p01])
    identical("P01 batch and parameters", *[(m["batch_id"],m["parameters"]) for m in p01])
    coverage = identical("P02 coverage and archive keys", *[load(r/"coverage.json",True) for r in roots])
    supplemental = identical("P02 benchmark output", *[c["supplement"]["p02_output_verification"] for c in checked])
    clean = [load(r/"clean.json") for r in roots]
    logical = ("distinct_run_ids","quality_statistics","retained_rows","retained_unfinished_runs","clean_output_fingerprint",
               "total_input_rows","total_quarantined_rows","independent_rule_hit_counts","mutually_exclusive_quarantine_breakdown")
    clean_metrics = identical("P02 cleaning decisions", *[{k:c[k] for k in logical} for c in clean])
    p03 = [batch(r/"p03")[0] for r in roots]
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET threads=4")
        profiles = {n:compare_keyed(db, p03[0]/(n+".parquet"), p03[1]/(n+".parquet"), keys, n)
                    for n,keys in PROFILE_KEYS.items()}
        scores = compare_keyed(db, *[r/"scores/run_scores" for r in roots], ("run_id",), "P05 run scores",
                               ignore=("worker",))
        intervals = compare_keyed(db, *[batch(r/"lifecycle")[0]/"lifecycle_intervals.parquet" for r in roots],
                                  INTERVAL_KEYS, "P05 lifecycle intervals")
        clusters = cluster_experiment(db, roots)
    t02 = [load(r/"t02.json", True) for r in roots]
    interval_metrics = identical("T02 counts and boundary outcomes",
                                *[{k:s[k] for k in ("intervals","boundaries","coverage","checks","config_sha256")} for s in t02])
    return {"status":"success", "scope":"P02–P05 base replay", "runs":receipts,
            "comparison_code_sha256":sha256_file(Path(__file__)), "originals_rehashed_during_comparison":raw_runs is not None,
            "raw":{"files":len(inventory),"inventory_sha256":digest(inventory),"p01_batch":p01[0]["batch_id"]},
            "p02":{"coverage":coverage["totals"],"clean_decisions_sha256":digest(clean_metrics),"partitions":supplemental},
            "p03":profiles,"p04":clusters,"p05_scores":scores,
            "p05_intervals":{**intervals,"distribution":interval_metrics["intervals"],"boundaries":interval_metrics["boundaries"]},
            "p05_review":compare_review(roots,receipts)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first",type=Path)
    parser.add_argument("second",type=Path)
    parser.add_argument("--raw-runs",type=Path,help="also rehash the original RAW Parquet files during comparison")
    parser.add_argument("--output",type=Path)
    args = parser.parse_args()
    result = compare(args.first, args.second, args.raw_runs)
    if args.output:
        args.output.parent.mkdir(parents=True,exist_ok=True)
        write_json(args.output,result)
    else:
        print(json.dumps(result,ensure_ascii=False,sort_keys=True))


if __name__ == "__main__":
    main()
