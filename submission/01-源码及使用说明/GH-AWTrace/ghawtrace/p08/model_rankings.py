"""Read a P07 model export against the exact inputs of an open P08 explorer."""
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p05.backtest import valid_sha256


def require(ok, message):
    if not ok:
        raise ValueError("P07: " + message)


def _file(root, name):
    path = root / name
    require(path.is_file() and path.resolve().parent == root.resolve(), f"文件不属于当前批次：{name}")
    return path


def _sources(record, sources, paths, p06):
    inputs = record["inputs"]
    expected = {"p01_batch": sources["p01"], "p02_batch": sources["p02"],
                "p03_batch": sources["p03"], "p05_application": sources["scores"]}
    require(sources["mode"] == "full" and all(inputs[k] == v for k, v in expected.items()),
            "P01/P02/P03/P05 批次与当前查询不匹配；两种模型都需要完整的运行数据")
    require(inputs["p01_inputs"] == sources["p01_artifact_sha256"] and
            all(valid_sha256(inputs["p01_inputs"].get(k)) for k in ("runs_input.parquet", "attempt_index.parquet")),
            "运行表或日志索引与训练时使用的文件不同")
    require(inputs["asof_sha256"] == sha256_file(_file(paths["p03"], "workflow_asof.parquet")), "工作流历史数据与训练时使用的文件不同")
    score_dir = paths["scores"] / "run_scores"
    require(score_dir.resolve().parent == paths["scores"].resolve(), "P05 评分目录不属于当前批次")
    files = sorted(score_dir.rglob("*.parquet"))
    require(files and all(f.parent == score_dir and f.resolve().parent == score_dir.resolve() for f in files),
            "P05 评分分片路径不符")
    inventory = [[f.name, sha256_file(f)] for f in files]
    require(hashlib.sha256(json.dumps(inventory).encode()).hexdigest() == inputs["run_scores_sha256"],
            "P05 评分分片与训练时使用的文件不同")

    fingerprint = inputs["p06"]
    if record["experiment"] == "structured_only":
        require(fingerprint is None, "只使用运行记录的模型误用了日志数据")
        return "course"
    require(record["experiment"] == "paired" and isinstance(fingerprint, dict) and
            fingerprint.get("source_kind") in ("fixture", "course") and bool(fingerprint.get("batch_id")) and
            valid_sha256(fingerprint.get("manifest_sha256")) and valid_sha256(fingerprint.get("table_sha256")),
            "联合模型缺少有效的指纹来源")
    if p06 is not None or "p06" in sources:
        # Bind the already loaded evidence snapshot, even if files change after P06 opens.
        current = sources.get("p06") or {}
        require(current.get("batch_id") == fingerprint["batch_id"] and
                current.get("source_kind") == fingerprint["source_kind"] and
                current.get("manifest_sha256") == fingerprint["manifest_sha256"] and
                current.get("feature_groups") == fingerprint["feature_groups"] and
                current.get("run_fingerprint_sha256") == fingerprint["table_sha256"],
                "联合模型与当前 P06 指纹批次不匹配")
    return fingerprint["source_kind"]


def _tables(db, root, record):
    keys = ("run_id", "repo_id", "workflow_path", "score_at_utc", "split")
    projections = {
        "candidates": (*keys, "archive_count", "created_at_utc", "cutoff_utc", "structured_exclusion", "exclusion"),
        "rankings": (*keys, "structured_score", "structured_rank", "joint_score", "joint_rank"),
        "ablations": (),
    }
    if record["experiment"] == "paired":
        projections["candidates"] += ("p06_exclusion", "parsed_attempts", "eligible_lines", "fingerprint_available_at_utc")
    for artifact, columns in projections.items():
        filename = artifact + ".parquet"
        path = _file(root, filename)
        info = record["outputs"][filename]
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            require(before.st_size == info["bytes"] and hashlib.file_digest(stream, "sha256").hexdigest() == info["sha256"],
                    filename + " 的内容与模型记录不同")
            stream.seek(0)
            data = pq.ParquetFile(stream)
            require(data.metadata.num_rows == info["rows"], filename + " 行数不符")
            if columns:
                schema = data.schema_arrow
                require(set(columns) <= set(schema.names), filename + " 缺少模型字段")
                for name in columns:
                    kind = schema.field(name).type
                    if name in ("run_id", "repo_id", "archive_count", "structured_rank", "joint_rank",
                                "parsed_attempts", "eligible_lines"):
                        require(pa.types.is_integer(kind) or pa.types.is_null(kind), name + " 须为整数")
                    elif name in ("structured_score", "joint_score"):
                        require(pa.types.is_floating(kind) or pa.types.is_null(kind), name + " 须为浮点数")
                    elif name.endswith("_utc"):
                        require(pa.types.is_null(kind) or (pa.types.is_timestamp(kind) and kind.tz == "UTC"),
                                name + " 须为 UTC 时间")
                    else:
                        require(pa.types.is_null(kind) or pa.types.is_string(kind) or pa.types.is_large_string(kind),
                                name + " 须为字符串")
                # Keep the verified small cohort in memory; do not reopen files per query.
                db.from_arrow(data.read(columns=list(columns))).create_view("p07_" + artifact)
            after = os.fstat(stream.fileno())
            require((before.st_size, before.st_ctime_ns) == (after.st_size, after.st_ctime_ns),
                    filename + " 在读取期间被修改")


def _cohort(db, record, sources):
    cfg = record["config"]
    cuts = [datetime.fromisoformat(cfg[k]) for k in ("validation_start_utc", "evaluation_start_utc")]
    require(all(d.utcoffset() == timedelta(0) for d in cuts) and cuts[0] < cuts[1], "时间切分须为递增 UTC 截点")
    sample = record["mode"] == "sample"
    require(record["mode"] in ("full", "sample") and cfg["mode"] == record["mode"] and
            cfg["sampling"] == ("run_id % 10 == 0" if sample else "all") and cfg["clock"] == "score_at_utc",
            "运行的抽样方式或评分时间与模型设置不同")
    archived, selected = db.execute("""
        SELECT count(DISTINCT run_id),
               count(DISTINCT run_id) FILTER (WHERE NOT ? OR run_id % 10 = 0)
          FROM attempts WHERE archive_bytes > 0
    """, [sample]).fetchone()
    count, distinct = db.execute("SELECT count(*), count(DISTINCT run_id) FROM p07_candidates").fetchone()
    total = sources["rows"]["runs"]
    require(distinct == count == selected and record["universe"] ==
            {"runs": total, "archived": archived, "outside_sample": archived-selected,
             "without_archive": total-archived}, "候选运行、运行编号或有日志的运行数与原始统计不同")
    invalid = db.execute("""
        WITH archived AS (
            SELECT run_id, repo_id, count(*) AS archives FROM attempts WHERE archive_bytes > 0 GROUP BY ALL
        )
        SELECT 1 FROM p07_candidates c LEFT JOIN archived a USING(run_id, repo_id)
        LEFT JOIN scores s ON s.run_id=c.run_id AND s.repo_id=c.repo_id AND s.workflow_path=c.workflow_path
        WHERE a.archives IS DISTINCT FROM c.archive_count OR a.run_id IS NULL OR s.run_id IS NULL
           OR (? AND c.run_id % 10 <> 0)
           OR c.created_at_utc IS DISTINCT FROM s.created_at_utc OR c.score_at_utc IS DISTINCT FROM s.score_at_utc
           OR c.score_at_utc < c.created_at_utc OR c.cutoff_utc > c.created_at_utc
           OR (c.exclusion IS NULL AND (c.cutoff_utc IS NULL OR c.score_at_utc IS NULL))
           OR c.split IS DISTINCT FROM CASE WHEN c.score_at_utc IS NULL THEN 'unassigned'
                 WHEN c.score_at_utc < ? THEN 'train' WHEN c.score_at_utc < ? THEN 'validation'
                 ELSE 'evaluation' END LIMIT 1
    """, [sample, *cuts]).fetchone()
    require(not invalid, "候选运行的归档、编号、运行时间或所属时间段不一致")
    p06_reason = "p06_exclusion" if record["experiment"] == "paired" else "NULL"
    require(not db.execute(f"""
        SELECT 1 FROM p07_candidates c JOIN scores s USING (run_id)
         WHERE c.exclusion IS DISTINCT FROM coalesce(c.structured_exclusion, {p06_reason})
            OR c.structured_exclusion IS DISTINCT FROM CASE
                WHEN s.score_status NOT IN ('partial','scored') THEN 'p05_' || s.reason
                WHEN c.cutoff_utc IS NULL THEN 'no_prior_asof' END
         LIMIT 1""").fetchone(), "候选排除理由与上游不符")
    if record["experiment"] == "paired":
        require(not db.execute("""
            SELECT 1 FROM p07_candidates WHERE
                (parsed_attempts IS NULL) <> (eligible_lines IS NULL)
                OR parsed_attempts NOT BETWEEN 0 AND archive_count OR eligible_lines < 0
                OR (parsed_attempts = 0 AND eligible_lines <> 0)
                OR (eligible_lines > 0 AND (fingerprint_available_at_utc IS NULL
                                             OR fingerprint_available_at_utc < created_at_utc))
                OR p06_exclusion IS DISTINCT FROM CASE
                     WHEN parsed_attempts IS NULL THEN 'p06_missing_run'
                     WHEN parsed_attempts = 0 THEN 'p06_unparsed'
                     WHEN eligible_lines = 0 THEN 'p06_no_eligible_lines'
                     WHEN score_at_utc IS NULL OR fingerprint_available_at_utc > score_at_utc
                         THEN 'p06_not_yet_visible' END
            LIMIT 1""").fetchone(), "联合候选的指纹支持或可见时间不符")


def _rank_table(db, record):
    paired = record["experiment"] == "paired"
    missing_key = db.execute("""
        SELECT 1 FROM (SELECT * FROM p07_candidates WHERE exclusion IS NULL) c
        FULL JOIN p07_rankings r ON c.run_id=r.run_id
        WHERE c.run_id IS NULL OR r.run_id IS NULL OR
              (c.repo_id, c.workflow_path, c.score_at_utc, c.split) IS DISTINCT FROM
              (r.repo_id, r.workflow_path, r.score_at_utc, r.split) LIMIT 1
    """).fetchone()
    require(not missing_key, "排名键与入选候选不符")
    sizes = dict(db.execute("SELECT split, count(*) FROM p07_rankings GROUP BY split").fetchall())
    require(set(sizes) == {"train", "validation", "evaluation"} and sizes == record["model_rows_by_split"],
            "各时间段参与排名的运行数与模型记录不同")
    invalid = db.execute("""
        WITH ordered AS (
            SELECT *, count(*) OVER (PARTITION BY run_id) AS multiplicity,
                   row_number() OVER (PARTITION BY split ORDER BY structured_score DESC, run_id) AS s_rank,
                   row_number() OVER (PARTITION BY split ORDER BY joint_score DESC, run_id) AS j_rank
              FROM p07_rankings
        )
        SELECT 1 FROM ordered WHERE multiplicity <> 1 OR NOT coalesce(isfinite(structured_score),false)
            OR structured_rank IS DISTINCT FROM s_rank
            OR CASE WHEN ? THEN NOT coalesce(isfinite(joint_score),false) OR joint_rank IS DISTINCT FROM j_rank
                    ELSE joint_rank IS NOT NULL OR joint_score IS NOT NULL END LIMIT 1
    """, [paired]).fetchone()
    require(not invalid, "同一时间段内分数与排名不一致，请检查同分运行的顺序")


def attach(db, folder, sources, paths, *, p06=None):
    root = Path(folder).resolve()
    raw = _file(root, "manifest.json").read_bytes()
    record = json.loads(raw)
    require(record.get("status") == "success", "模型结果还没有生成完成")
    identity = [record[k] for k in ("inputs", "config", "environment", "code_sha256")]
    digest = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    require(record["batch_id"] == "p07-" + digest, "模型批次标识与输入、配置或代码不符")
    kind = _sources(record, sources, paths, p06)
    _tables(db, root, record)
    _cohort(db, record, sources)
    _rank_table(db, record)
    return {**{k: record[k] for k in ("batch_id", "mode", "experiment", "model_rows_by_split")},
            "source_kind": kind, "manifest_sha256": hashlib.sha256(raw).hexdigest(),
            "p06_batch": (record["inputs"]["p06"] or {}).get("batch_id")}


def for_run(db, run_id):
    cursor = db.execute("""
        SELECT CASE WHEN c.run_id IS NULL THEN 'outside_cohort' WHEN c.exclusion IS NOT NULL THEN 'excluded'
                    WHEN r.joint_rank IS NULL THEN 'structured_only' ELSE 'paired' END AS status,
               c.split, c.exclusion, r.structured_score, r.structured_rank, r.joint_score, r.joint_rank,
               r.structured_rank - r.joint_rank AS rank_change
          FROM (SELECT ? AS run_id) q LEFT JOIN p07_candidates c USING(run_id)
          LEFT JOIN p07_rankings r USING(run_id)
    """, [run_id])
    return dict(zip([desc[0] for desc in cursor.description], cursor.fetchone()))
