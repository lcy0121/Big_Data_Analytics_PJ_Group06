"""Replay the five published P08-T03 queries on the accepted first cluster export."""
import argparse
import json
from pathlib import Path

import duckdb

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p08.compare_runs import evidence
from ghawtrace.p08.verify_replay import load, need

REPORTS = Path(__file__).resolve().parents[1] / "reports" / "p08"
SQL = REPORTS / "p08_t03_duckdb_case.sql"
BASE = REPORTS / "p08_t01_base_acceptance.json"
QUERIES = ("Q1", "Q2", "Q3", "Q3b", "Q4")


def crosscheck(root, raw_runs):
    accepted = load(BASE, True)
    need(load(root / "checked.json", True) == accepted, "Expected the first accepted P08 export")
    evidence(root, raw_runs, accepted)
    source = accepted["source"]
    parameters = {
        "'/path/to/p08-base-replay'": str(root.resolve()),
        "'/path/to/p01-batch'": str((root / "p01" / source["p01_batch"]).resolve()),
    }
    results = []
    with duckdb.connect() as db:
        for statement in db.extract_statements(SQL.read_text(encoding="utf-8")):
            query = statement.query
            bindings = []
            for placeholder, value in parameters.items():
                if placeholder in query:
                    query = query.replace(placeholder, "?")
                    bindings.append(value)
            cursor = db.execute(query, bindings)
            if statement.type == duckdb.StatementType.SELECT:
                row, = cursor.fetchall()
                results.append(dict(zip((c[0] for c in cursor.description), row, strict=True)))

        # The two workflow totals alone cannot rule out differences that cancel across runs.
        coverage = db.execute("""
            WITH archives AS (
                SELECT repo_id, run_id, count(*) AS attempts
                FROM read_parquet(getvariable('p01_root') || '/attempt_index.parquet')
                WHERE archive_bytes > 0 GROUP BY repo_id, run_id
            )
            SELECT count(*) FILTER (WHERE log_archive_count IS DISTINCT FROM coalesce(attempts, 0))
            FROM read_parquet(getvariable('data_root') || '/clean/runs_clean/*.parquet')
            LEFT JOIN archives USING (repo_id, run_id)
            WHERE repo_id = 1059472549 AND workflow_path = '.github/workflows/pr-review-panel.lock.yml'
        """).fetchone()[0]
    need(coverage == 0, "Archive counts differ for individual runs in the case workflow")
    return {
        "run_id": 29189310525, "duckdb": duckdb.__version__, "sql_sha256": sha256_file(SQL),
        "base_acceptance_sha256": sha256_file(BASE),
        "inputs": {"p01": source["p01_batch"], "p02": source["p02_batch"], "p03": source["p03_batch"],
                   "p04": accepted["clusters"]["application"], "p05": accepted["scores"]["score_application"]},
        "queries": dict(zip(QUERIES, results, strict=True)), "workflow_archive_count_mismatches": coverage,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-run", type=Path, required=True)
    parser.add_argument("--raw-runs", type=Path, required=True, help="original course Parquet shards")
    args = parser.parse_args()
    print(json.dumps(crosscheck(args.base_run, args.raw_runs), indent=2, sort_keys=True))
