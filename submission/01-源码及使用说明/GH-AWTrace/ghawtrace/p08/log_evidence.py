"""Read the two P06 exports and resolve evidence without opening any raw archive."""
import hashlib
import json
import os
from datetime import timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


FINGERPRINT_FILE = "run_fingerprint.parquet"
EVIDENCE_FILE = "log_evidence.parquet"
MAX_EXCERPT = 500


def require(condition, message):
    if not condition:
        raise ValueError(f"P06: {message}")


def local_file(folder, name):
    path = folder / name
    require(path.is_file() and path.resolve().parent == folder, f"缺少日志文件 {name}")
    return path


def fingerprint_names(groups):
    require(isinstance(groups, dict) and groups, "feature_groups 须列出指纹组")
    names = []
    for key, signals in groups.items():
        require(isinstance(key, str) and key.strip() and isinstance(signals, list) and signals,
                "指纹组须含字段")
        for name in signals:
            require(isinstance(name, str) and name.startswith("fp_") and name.isidentifier()
                    and not name.endswith("__missing"), "无效的指纹列名")
        names.extend(signals)
    require(len(names) == len({name.casefold() for name in names}), "重复的指纹列")
    return names


def columns_to_read(schema, integers, signals):
    names = schema.names
    require(len(names) == len({name.casefold() for name in names}), "产物有重复或含义不明的列名")
    required = [*integers, *signals, "available_at_utc"] if signals else [*integers, "member"]
    require(set(required) <= set(names), "产物缺少字段 " + ", ".join(sorted(set(required) - set(names))))
    columns = list(required)
    if not signals:
        columns.extend(c for c in ("repo_id", "redacted_excerpt") if c in names)
        label = next((c for c in ("feature_groups", "labels") if c in names), None)
        if label:
            columns.append(label)
            kind = schema.field(label).type
            require(pa.types.is_null(kind) or ((pa.types.is_list(kind) or pa.types.is_large_list(kind))
                    and (pa.types.is_string(kind.value_type) or pa.types.is_large_string(kind.value_type)
                         or pa.types.is_null(kind.value_type))), "证据标签须为字符串列表")
        for c in ("member", "redacted_excerpt"):
            if c in columns:
                kind = schema.field(c).type
                require(pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_null(kind),
                        f"{c} 须为文本")
    for c in columns:
        kind = schema.field(c).type
        if c in integers or c == "repo_id":
            require(pa.types.is_integer(kind), f"{c} 须为整数")
        elif c in signals:
            require(pa.types.is_integer(kind) or pa.types.is_floating(kind) or pa.types.is_null(kind),
                    f"{c} 须为数值")
        elif c == "available_at_utc":
            require(pa.types.is_timestamp(kind) or pa.types.is_string(kind) or pa.types.is_large_string(kind)
                    or pa.types.is_null(kind), f"{c} 须为时间或 UTC 时间字符串")
    return columns


def materialize(db, folder, manifest, name, signals=()):
    """Hash the opened file and snapshot only allowlisted fields into the private connection."""
    path = local_file(folder, name)
    info = manifest.get("outputs", {}).get(name)
    require(isinstance(info, dict), f"清单缺少 {name}")
    with path.open("rb") as stream:
        before = os.fstat(stream.fileno())
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        require(info.get("sha256") == digest and info.get("bytes") == before.st_size, f"{name} 的内容或大小与解析时的记录不同")
        stream.seek(0)
        parquet = pq.ParquetFile(stream)
        require(parquet.metadata.num_rows == info.get("rows"), f"{name} 行数不符")
        integers = (("repo_id", "run_id", "archive_count", "parsed_attempts", "eligible_lines") if signals
                    else ("run_id", "attempt", "line_no"))
        schema = parquet.schema_arrow
        columns = columns_to_read(schema, integers, signals)
        projection = pa.schema([schema.field(col) for col in columns])
        reader = pa.RecordBatchReader.from_batches(projection, parquet.iter_batches(columns=columns))
        db.register("p06_incoming", reader)
        try:
            if signals:
                db.execute("CREATE TEMP TABLE p06_fingerprints AS SELECT * FROM p06_incoming")
            else:
                repo = "repo_id" if "repo_id" in columns else "NULL::BIGINT"
                labels = next((k for k in ("feature_groups", "labels") if k in columns), "NULL")
                excerpt = "redacted_excerpt" if "redacted_excerpt" in columns else "NULL::VARCHAR"
                db.execute(f"""
                    CREATE TEMP TABLE p06_evidence AS SELECT {repo} AS repo_id, run_id, attempt, member, line_no,
                        coalesce({labels}::VARCHAR[], []::VARCHAR[]) AS labels,
                        left({excerpt}, {MAX_EXCERPT}) AS redacted_excerpt,
                        coalesce(length({excerpt}) > {MAX_EXCERPT}, false) AS excerpt_truncated
                    FROM p06_incoming""")
        finally:
            db.unregister("p06_incoming")
        after = os.fstat(stream.fileno())
        require((before.st_size, before.st_ctime_ns) == (after.st_size, after.st_ctime_ns),
                f"{name} 在读取时被修改")
    return digest, columns


def attach(db, folder, sources):
    folder = Path(folder).resolve()
    raw = local_file(folder, "manifest.json").read_bytes()
    manifest = json.loads(raw)
    index_sha = sources.get("p01_artifact_sha256", {}).get("attempt_index.parquet")
    require(manifest.get("status") == "success" and isinstance(manifest.get("batch_id"), str)
            and manifest["batch_id"].strip() and manifest.get("source_kind") in ("fixture", "course"),
            "清单缺少成功状态、批次或显式来源")
    require(manifest.get("p01_batch") == sources["p01"] and manifest.get("p02_batch") == sources["p02"]
            and index_sha and manifest.get("attempt_index_sha256") == index_sha, "P01/P02/归档索引来源不符")
    groups = manifest.get("feature_groups")
    signals = fingerprint_names(groups)
    fp_sha, _ = materialize(db, folder, manifest, FINGERPRINT_FILE, signals)
    evidence_sha, evidence_columns = materialize(db, folder, manifest, EVIDENCE_FILE)
    # Signal names are validated identifiers and cannot contain SQL quotes.
    unusable = " OR ".join(f'("{s}" IS NOT NULL)' for s in signals)
    invalid = " OR ".join(f'("{s}" IS NULL OR NOT isfinite(CAST("{s}" AS DOUBLE)) OR "{s}" < 0)' for s in signals)
    positive = ", ".join(f"""CASE WHEN "{s}" > 0 THEN '{s}' END""" for s in signals)
    require(not db.execute("""SELECT run_id FROM p06_fingerprints GROUP BY run_id HAVING count(*)>1 LIMIT 1""").fetchone(),
            "run_fingerprint 重复 run")
    require(not db.execute(f"""
        WITH archives AS (SELECT repo_id,run_id,count(*) n FROM attempts WHERE archive_bytes>0 GROUP BY ALL)
        SELECT 1 FROM p06_fingerprints f LEFT JOIN archives a USING(repo_id,run_id)
        LEFT JOIN scores s USING(repo_id,run_id)
        WHERE a.n IS NULL OR s.run_id IS NULL OR f.archive_count IS DISTINCT FROM a.n
           OR f.parsed_attempts IS NULL OR f.parsed_attempts NOT BETWEEN 0 AND a.n
           OR f.eligible_lines IS NULL OR f.eligible_lines<0 OR (f.parsed_attempts=0 AND f.eligible_lines<>0)
           OR (f.eligible_lines=0 AND ({unusable}))
           OR (f.eligible_lines>0 AND (({invalid}) OR try_cast(f.available_at_utc AS TIMESTAMPTZ) IS NULL
                OR try_cast(f.available_at_utc AS TIMESTAMPTZ)<s.created_at_utc))
        LIMIT 1""").fetchone(), "指纹 run 的归档、解析分母、信号或观测时间不符")
    db.execute(f"""CREATE TEMP TABLE p06_run_info AS SELECT f.repo_id, f.run_id, f.parsed_attempts,
        f.eligible_lines, try_cast(f.available_at_utc AS TIMESTAMPTZ) AS available_at_utc,
        CAST(s.score_at_utc AS TIMESTAMPTZ) AS score_at_utc,
        list_filter([{positive}], lambda x: x IS NOT NULL) AS positive_signals
        FROM p06_fingerprints f JOIN scores s USING(repo_id,run_id)""")
    db.execute("DROP TABLE p06_fingerprints")
    require(not db.execute("""
        SELECT 1 FROM p06_evidence GROUP BY run_id,attempt,member,line_no HAVING count(*)>1 LIMIT 1
    """).fetchone(), "证据定位重复")
    repo_check = "e.repo_id IS DISTINCT FROM a.repo_id" if "repo_id" in evidence_columns else "FALSE"
    require(not db.execute(f"""
        SELECT 1 FROM p06_evidence e LEFT JOIN attempts a ON e.run_id=a.run_id AND e.attempt=a.attempt
        WHERE a.repo_id IS NULL OR a.archive_bytes<=0 OR {repo_check}
           OR e.line_no IS NULL OR e.line_no<1 OR e.member IS NULL OR trim(e.member)=''
           OR regexp_matches(e.member, '[[:cntrl:]]') OR len(e.labels)<>list_count(e.labels)
        LIMIT 1""").fetchone(), "证据行的仓库、归档 attempt、成员、行号或标签不符")
    # The P06 group dictionary defines the signal labels. Other free-text annotations
    # are outside the display contract; exposing them would bypass redacted_excerpt.
    db.execute("UPDATE p06_evidence SET labels=list_filter(labels, lambda x: list_contains(?::VARCHAR[], x))",
               [list(groups) + signals])
    return {"batch_id": manifest["batch_id"], "source_kind": manifest["source_kind"],
            "manifest_sha256": hashlib.sha256(raw).hexdigest(), "feature_groups": groups,
            "run_fingerprint_sha256": fp_sha, "log_evidence_sha256": evidence_sha}


def for_run(db, repo_id, run_id, attempts, *, attempt=None, offset=0, limit=100):
    require(isinstance(limit, int) and 1 <= limit <= 200 and isinstance(offset, int) and offset >= 0,
            "证据分页参数不符")
    if attempt is not None:
        require(isinstance(attempt, int) and any(a["attempt"] == attempt for a in attempts), "所选 attempt 不在归档索引内")
    summary = db.execute("""SELECT parsed_attempts,eligible_lines,positive_signals,available_at_utc,score_at_utc
                            FROM p06_run_info
                            WHERE repo_id=? AND run_id=?""", [repo_id, run_id]).fetchone()
    n, matching = db.execute("""SELECT count(*),count(*) FILTER(WHERE ? IS NULL OR attempt=?)
        FROM p06_evidence e JOIN attempts a USING(run_id,attempt) WHERE a.repo_id=? AND run_id=?""",
                             [attempt, attempt, repo_id, run_id]).fetchone()
    cursor = db.execute("""SELECT e.attempt,e.member,e.line_no,e.labels,e.redacted_excerpt,e.excerpt_truncated
        FROM p06_evidence e JOIN attempts a USING(run_id,attempt) WHERE a.repo_id=? AND run_id=?
        AND (? IS NULL OR e.attempt=?) ORDER BY e.attempt,e.member,e.line_no LIMIT ? OFFSET ?""",
                        [repo_id, run_id, attempt, attempt, limit, offset])
    names = [c[0] for c in cursor.description]
    lines = [dict(zip(names, row)) for row in cursor.fetchall()]
    parsed, eligible, signals, observed, scored = summary or (None, None, [], None, None)
    if not attempts:
        status = "no_archive"
    elif not summary:
        status = "evidence_without_fingerprint" if n else "missing_fingerprint"
    elif n and not eligible:
        status = "context_without_usable_fingerprint"
    elif not parsed:
        status = "unparsed"
    elif not eligible:
        status = "no_eligible_lines"
    elif signals:
        status = "evidence_available" if n else "hit_without_evidence"
    elif n:
        status = "context_only"
    else:
        status = "no_match" if parsed == len(attempts) else "partial_no_match"
    if not eligible:
        visibility = "unavailable"
    elif scored is None:
        visibility = "no_score_time"
    else:
        visibility = "visible" if observed <= scored else "after_score"
    return {"status": status, "archive_count": len(attempts), "parsed_attempts": parsed,
            "eligible_lines": eligible, "positive_signals": signals, "evidence_count": n,
            "available_at_utc": observed.astimezone(timezone.utc).isoformat() if observed else None,
            "visibility_at_score": visibility,
            "matching_count": matching, "lines": lines}
