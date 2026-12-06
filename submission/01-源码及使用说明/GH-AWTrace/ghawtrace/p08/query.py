"""Read-only P08 workflow, run and archive explorer over immutable batch exports."""
import argparse
from collections import Counter
import json
from pathlib import Path

import duckdb

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p05.backtest import valid_sha256
from ghawtrace.p08 import log_evidence, model_rankings


def read_json(path):
    with Path(path).open(encoding="utf-8") as source:
        return json.load(source)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def parquet_files(path):
    if path.is_file():
        return [str(path)]
    files = sorted(str(p) for p in path.rglob("*.parquet") if p.is_file())
    require(files, f"缺少 Parquet 产物：{path}")
    return files


BATCH_NAMES = ("p01", "p03", "p04", "scores", "lifecycle")
COURSE_COVERAGE = Path(__file__).resolve().parents[2] / "reports/p02/p02_t04_coverage.json"
WORKFLOW_KEY = "repo_id, workflow_path"
EVIDENCE_PAGE_SIZE = 25
RUN_COLUMNS = """r.run_id, r.repo_id, r.workflow_path, s.created_at_utc, r.event, r.status,
                 r.conclusion, s.run_attempts, s.score, s.score_status, s.reason"""


class Explorer:
    """One private DuckDB connection per client. No source file is modified."""

    def __init__(self, config_path):
        self.db = duckdb.connect(":memory:", config={"threads": 2})
        try:
            self._open(Path(config_path).resolve())
        except Exception:
            self.close()
            raise

    def close(self):
        self.db.close()

    def _open(self, config_path):
        config = read_json(config_path)
        self.mode = config["mode"]
        require(self.mode in ("sample", "full"), "mode 须为 sample 或 full")
        paths = {k: (config_path.parent / config[k]).resolve() for k in BATCH_NAMES}
        meta = {k: read_json(p / "manifest.json") for k, p in paths.items()}
        for key, manifest in meta.items():
            require(manifest.get("status") == "success", f"{key} 尚未成功发布")
        p01, p03, p04, scores, life = (meta[k] for k in BATCH_NAMES)
        require(valid_sha256(scores.get("scorer_sha256")) and bool(scores.get("p02_batch")),
                "T01 清单缺少有效评分器 SHA-256 或 P02 来源")
        require(p01["parameters"]["mode"] == scores["mode"] == p04["mode"] == self.mode,
                "P01、P04、评分批次与所选 sample/full 不一致")
        require(p04["p03_batch_id"] == p03["batch_id"], "P04 画像来源批次不符")
        profile = paths["p03"] / "workflow_profile.parquet"
        weeks = paths["p03"] / "workflow_week.parquet"
        require(p04["p03_profile_sha256"] == sha256_file(profile), "P04 画像摘要不符")
        require(life["task"] == "P05-T02" and life["count_column"] == "run_count"
                and life["inputs"] == [{"path": weeks.name, "bytes": weeks.stat().st_size,
                                        "sha256": sha256_file(weeks)}], "T02 周表来源或计数口径不符")
        origin = life["upstream"]
        projection_hashes = {}
        sample_ids = None
        if "coverage_report" in config or self.mode == "full":
            # Full configs created before this field already used the accepted course input.
            proof = read_json(config_path.parent / config.get("coverage_report", COURSE_COVERAGE))
            require(proof["status"] == "success" and proof["mode"] == self.mode
                    and proof["p01_batch"] == p01["batch_id"] and all(
                        proof["input_sha256"][name] == sha256_file(paths["p01"] / name)
                        for name in ("runs_input.parquet", "attempt_index.parquet")),
                    "P01 运行投影或归档索引与覆盖回执不符")
            projection_hashes.update(proof["input_sha256"])
        if self.mode == "full":
            report = read_json(config_path.parent / config["p03_report"])
            require(report["status"] == "success" and origin["verified"] is True
                    and origin["p03_batch"] == report["p03_batch"] == p03["batch_id"]
                    and origin["p02_batch"] == report["p02_batch"] == scores["p02_batch"]
                    and report["clean_inventory_sha256"] == scores["clean_inventory_sha256"],
                    "全量 P02/P03/T01/T02 验收来源不一致")
            require(report["outputs"][profile.name]["sha256"] == p04["p03_profile_sha256"]
                    and report["outputs"][weeks.name]["sha256"] == life["inputs"][0]["sha256"],
                    "全量画像或周表与 P03 验收回执不符")
        else:
            sample_path = paths["p01"] / "sample_manifest.json"
            sample = sha256_file(sample_path)
            sample_ids = read_json(sample_path)["run_ids"]
            require(sample == p03["parameters"]["coverage"]["sha256"] == scores["sample_manifest_sha256"],
                    "P01 样本清单与 P03 或 T01 不匹配")
            runs = paths["p01"] / "runs_input.parquet"
            if any(f["path"] == runs.name for f in p03["inputs"]):
                signature = sha256_file(runs)
                require(p03["inputs"] == [{"path": runs.name, "bytes": runs.stat().st_size,
                                            "sha256": signature}], "P01 样本运行投影与 P03 记录不符")
                projection_hashes[runs.name] = signature
            require(not origin.get("verified") or origin.get("p03_batch") == p03["batch_id"],
                    "样本 T02 上游批次不符")
        require(p04["engine"] in ("scikit-learn", "spark2_jvm_mllib"), "不支持的 P04 引擎")
        local = p04["engine"] == "scikit-learn"
        if local:
            clusters = paths["p04"] / "workflow_clusters.parquet"
            prototypes = read_json(paths["p04"] / "prototypes.json")
        else:
            clusters = paths["p04"] / "workflow_clusters"
            prototypes = read_json(config_path.parent / config["spark_prototypes"])
            require(prototypes["source_application_id"] == p04["application_id"], "Spark 原型与聚类作业不符")
        groups = [*prototypes["clusters"], prototypes["isolated_single_run_group"]]
        self.prototypes = {g["cluster_id"]: g for g in groups}
        require(len(self.prototypes) == len(groups), "原型编号重复")
        self.db.execute("SET TimeZone='UTC'")
        tables = {"runs": paths["p01"] / "runs_input.parquet", "attempts": paths["p01"] / "attempt_index.parquet",
                  "profiles": profile, "weeks": weeks, "clusters": clusters, "scores": paths["scores"] / "run_scores",
                  "intervals": paths["lifecycle"] / "lifecycle_intervals.parquet"}
        for name, path in tables.items():
            self.db.read_parquet(parquet_files(path), hive_partitioning=False).create_view(name)
        expected = {"runs": p01["outputs"]["runs_input.parquet"]["rows"],
                    "attempts": p01["outputs"]["attempt_index.parquet"]["rows"],
                    "profiles": p03["outputs"][profile.name]["rows"],
                    "weeks": p03["outputs"][weeks.name]["rows"], "intervals": life["rows"],
                    "clusters": p04["rows"], "scores": scores["rows"]}
        self._check_keys(expected)
        if sample_ids is not None:
            actual_ids = [row[0] for row in self.db.execute("SELECT run_id FROM runs ORDER BY run_id").fetchall()]
            require(sorted(sample_ids) == actual_ids, "P01 样本清单的 run ID 与运行表不符")
        self.sources = {"mode": self.mode, "p01": p01["batch_id"], "p03": p03["batch_id"],
                        "p04": p04.get("batch_id") or p04["application_id"],
                        "cluster_engine": p04["engine"] if local else "Spark MLlib",
                        "p02": scores["p02_batch"], "scores": scores["application_id"],
                        "p01_artifact_sha256": projection_hashes,
                        "scorer_sha256": scores["scorer_sha256"], "lifecycle": life["batch_id"],
                        "lifecycle_upstream_verified": origin["verified"], "rows": expected}
        p06 = (config_path.parent / config["p06"]).resolve() if "p06" in config else None
        if p06 is not None:
            if "attempt_index.parquet" not in projection_hashes:
                projection_hashes["attempt_index.parquet"] = sha256_file(tables["attempts"])
            self.sources["p06"] = log_evidence.attach(self.db, p06, self.sources)
        if "p07" in config:
            p07 = (config_path.parent / config["p07"]).resolve()
            self.sources["p07"] = model_rankings.attach(self.db, p07, self.sources, paths, p06=p06)

    def _check_keys(self, expected):
        keys = {"runs": ["run_id"], "scores": ["run_id"], "attempts": ["repo_id", "run_id", "attempt"],
                "profiles": ["repo_id", "workflow_path"], "clusters": ["repo_id", "workflow_path"],
                "weeks": ["repo_id", "workflow_path", "week_start_utc"],
                "intervals": ["repo_id", "workflow_path", "interval_type", "start_week_utc"]}
        for table, cols in keys.items():
            key = ", ".join(cols)
            nonnull = " AND ".join(f"{col} IS NOT NULL" for col in cols)
            count, distinct, valid = self.db.execute(
                f"SELECT count(*), count(DISTINCT ({key})), count(*) FILTER (WHERE {nonnull}) FROM {table}"
            ).fetchone()
            require(count == distinct == valid == expected[table], f"{table} 主键或清单行数不符")
        counts = self.db.execute("""
            SELECT count(*) FROM runs r JOIN scores s USING(run_id, repo_id, workflow_path)
            WHERE s.created_at_utc IS NOT DISTINCT FROM try_cast(r.created_at AS TIMESTAMPTZ)
              AND s.run_attempts IS NOT DISTINCT FROM CASE WHEN r.run_attempts >= 1 THEN r.run_attempts END
              AND (s.score_at_utc IS NULL OR s.score_at_utc IS NOT DISTINCT FROM try_cast(r.updated_at AS TIMESTAMPTZ))
        """).fetchone()[0]
        require(counts == expected["runs"] == expected["scores"], "P01 与 T01 运行键、时间或尝试次数不符")
        matches, total = self.db.execute("""
            WITH counts AS (SELECT repo_id, workflow_path, count(*) AS n FROM runs GROUP BY ALL)
            SELECT count(*), coalesce(sum(n), 0) FROM counts JOIN profiles p USING(repo_id, workflow_path)
            JOIN clusters c USING(repo_id, workflow_path) WHERE p.run_count=n AND c.run_count=n
        """).fetchone()
        require(matches == expected["profiles"] == expected["clusters"] and total == expected["runs"],
                "P01、P03、P04 工作流键或分母不符")
        for table in ("weeks", "intervals"):
            missing = self.db.execute(
                f"SELECT count(*) FROM {table} ANTI JOIN profiles USING({WORKFLOW_KEY})"
            ).fetchone()[0]
            require(not missing, f"{table} 含无法连接的工作流")
        missing = self.db.execute("SELECT count(*) FROM attempts ANTI JOIN runs USING(repo_id, run_id)").fetchone()[0]
        require(not missing, "归档索引与 run 的仓库或运行键不符")
        invalid = self.db.execute("""
            SELECT 1 FROM attempts WHERE archive_bytes IS NULL OR archive_bytes < 0 OR attempt < 1
            OR NOT coalesce(regexp_full_match(tar_path, 'logs/[0-9]+[.]tar'), false)
            OR try_cast(regexp_extract(tar_path, 'logs/([0-9]+)[.]tar', 1) AS BIGINT) IS DISTINCT FROM repo_id
            OR tar_member IS DISTINCT FROM format('{}/attempt-{}.zip', run_id, attempt) LIMIT 1
        """).fetchone()
        require(not invalid, "归档索引中的 TAR、ZIP 成员或字节数与键不符")
        actual = dict(self.db.execute("SELECT cluster_id, count(*) FROM clusters GROUP BY cluster_id").fetchall())
        require(all(actual.get(k, 0) == v["count"] for k, v in self.prototypes.items())
                and set(actual) <= self.prototypes.keys(), "原型规模与聚类结果不符")

    def _rows(self, sql, args=()):
        cursor = self.db.execute(sql, args)
        names = [c[0] for c in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]

    def find_workflows(self, search="", limit=50, repo_id=None):
        require(1 <= limit <= 200, "搜索结果数须在 1–200 之间")
        return self._rows("""
            SELECT repo_id, workflow_path, run_count FROM profiles
            WHERE (? IS NULL OR repo_id=?) AND
                  (contains(lower(workflow_path), lower(?)) OR CAST(repo_id AS VARCHAR)=?)
            ORDER BY workflow_path=? DESC, run_count DESC, repo_id, workflow_path LIMIT ?
        """, [repo_id, repo_id, search, search, search, limit])

    def workflow(self, repo_id, path):
        rows = self._rows("""
            SELECT p.*, c.cluster_id, c.cluster_status, c.distance_to_center, c.boundary_margin
            FROM profiles p JOIN clusters c USING(repo_id, workflow_path) WHERE repo_id=? AND workflow_path=?
        """, [repo_id, path])
        if not rows:
            return None
        profile = rows[0]
        prototype = self.prototypes[profile["cluster_id"]]
        weeks = self._rows("""SELECT week_start_utc, observation_state, run_count, failure_count
                            FROM weeks WHERE repo_id=? AND workflow_path=? ORDER BY week_start_utc""", [repo_id, path])
        intervals = self._rows("""SELECT * EXCLUDE (repo_id, workflow_path) FROM intervals
                                 WHERE repo_id=? AND workflow_path=?
                                 ORDER BY alarm_week_utc, interval_type, start_week_utc""", [repo_id, path])
        alarms = [row for row in intervals if row["detection_status"] == "detected"]
        return {"profile": profile, "prototype": {"id": profile["cluster_id"], "name": prototype["prototype_name_zh"],
                "workflows": prototype["count"], "rationale": prototype["rationale"]}, "weeks": weeks, "alarms": alarms,
                "interval_statuses": dict(Counter(row["detection_status"] for row in intervals))}

    def runs(self, repo_id, path, offset=0, limit=50):
        require(0 <= offset and 1 <= limit <= 200, "分页参数不合法")
        return self._rows(f"""SELECT {RUN_COLUMNS} FROM runs r JOIN scores s USING(run_id,repo_id,workflow_path)
                  WHERE r.repo_id=? AND r.workflow_path=?
                  ORDER BY s.created_at_utc DESC NULLS LAST, r.run_id DESC LIMIT ? OFFSET ?""",
                          [repo_id, path, limit, offset])

    def run(self, run_id, *, attempt=None, evidence_offset=0, evidence_limit=EVIDENCE_PAGE_SIZE):
        if not 0 < run_id <= 2**63 - 1:
            return None
        rows = self._rows("""SELECT s.*, r.event, r.status, r.conclusion FROM scores s
                           JOIN runs r USING(run_id,repo_id,workflow_path) WHERE s.run_id=?""", [run_id])
        if not rows:
            return None
        run = rows[0]
        attempts = self._rows("""SELECT attempt, tar_path, tar_member, archive_bytes FROM attempts
                               WHERE repo_id=? AND run_id=? AND archive_bytes>0 ORDER BY attempt""", [run["repo_id"], run_id])
        detail = {"run": run, "attempts": attempts, "archive_status": "indexed" if attempts else "no_archive",
                  "evidence_status": "awaiting_p06" if attempts else "no_archive"}
        if "p06" in self.sources:
            page = self.evidence_page(detail, attempt=attempt, offset=evidence_offset, limit=evidence_limit)
            detail["log_evidence"] = page
            detail["evidence_status"] = page["status"]
        if "p07" in self.sources:
            detail["model_ranking"] = model_rankings.for_run(self.db, run_id)
        return detail

    def evidence_page(self, detail, *, attempt=None, offset=0, limit=EVIDENCE_PAGE_SIZE):
        run = detail["run"]
        return log_evidence.for_run(self.db, run["repo_id"], run["run_id"], detail["attempts"],
                                    attempt=attempt, offset=offset, limit=limit)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--run-id", type=int, action="append", help="trace one or more run IDs through workflow and archive")
    parser.add_argument("--attempt", type=int, help="show P06 evidence for one attempt of one run")
    parser.add_argument("--evidence-offset", type=int, default=0)
    parser.add_argument("--evidence-limit", type=int, default=EVIDENCE_PAGE_SIZE, help="maximum evidence rows per run (1–200)")
    args = parser.parse_args()
    if args.attempt is not None and (args.attempt < 1 or len(args.run_id or []) != 1):
        parser.error("--attempt requires a positive attempt and exactly one --run-id")
    if args.evidence_offset < 0 or not 1 <= args.evidence_limit <= 200:
        parser.error("evidence offset must be nonnegative and limit must be in 1–200")
    explorer = Explorer(args.config)
    try:
        filtered = args.attempt is not None or args.evidence_offset != 0 or args.evidence_limit != EVIDENCE_PAGE_SIZE
        if filtered and "p06" not in explorer.sources:
            parser.error("evidence filtering requires a configured P06 export")
        result = {"task": "P08-T02", "status": "success", "duckdb_version": duckdb.__version__,
                  "sources": explorer.sources, "cases": []}
        for run_id in args.run_id or []:
            detail = explorer.run(run_id, attempt=args.attempt, evidence_offset=args.evidence_offset,
                                  evidence_limit=args.evidence_limit)
            if detail is None:
                parser.exit(1, f"当前批次未收录 run {run_id}\n")
            run = detail["run"]
            workflow = explorer.workflow(run["repo_id"], run["workflow_path"])
            case = {"run_id": run_id, "repo_id": run["repo_id"], "workflow_path": run["workflow_path"],
                    "prototype": workflow["prototype"], "weeks": len(workflow["weeks"]),
                    "alarms": len(workflow["alarms"]), "interval_statuses": workflow["interval_statuses"],
                    "score": run["score"], "score_status": run["score_status"], "reason": run["reason"],
                    "archive_status": detail["archive_status"], "evidence_status": detail["evidence_status"],
                    "attempts": detail["attempts"]}
            case.update({key: detail[key] for key in ("log_evidence", "model_ranking") if key in detail})
            result["cases"].append(case)
        print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    finally:
        explorer.close()


if __name__ == "__main__":
    main()
