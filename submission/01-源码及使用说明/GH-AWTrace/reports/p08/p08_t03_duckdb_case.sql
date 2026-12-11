-- 一次历时 71.2 小时的运行（29189310525） · 黄志成
-- 填入下面两个路径：data_root 是集群导出的结果目录，p01_root 是含 attempt_index.parquet 的目录。
-- 在源码文件夹运行：duckdb < reports/p08/p08_t03_duckdb_case.sql

SET VARIABLE data_root = '/path/to/p08-base-replay';
SET VARIABLE p01_root = '/path/to/p01-batch';
SET TimeZone = 'UTC';

-- Q1. 这次运行花了多久？它平时要多久？
SELECT run_id, score, score_status, reason,
       elapsed_seconds, median_seconds, mad_seconds, n_history, run_attempts,
       strftime(created_at_utc, '%Y-%m-%d %H:%M:%S') AS created_at_utc,
       strftime(score_at_utc, '%Y-%m-%d %H:%M:%S') AS score_at_utc
FROM read_parquet(getvariable('data_root') || '/scores/run_scores/*.parquet')
WHERE run_id = 29189310525;

-- Q2. 在可以完整评分的运行中，这次排第几？
WITH r AS (
    SELECT score FROM read_parquet(getvariable('data_root') || '/scores/run_scores/*.parquet')
    WHERE run_id = 29189310525
), g AS (
    SELECT count(*) AS scored_runs,
           count(*) FILTER (WHERE score <= (SELECT score FROM r)) AS score_le
    FROM read_parquet(getvariable('data_root') || '/scores/run_scores/*.parquet')
    WHERE score_status = 'scored'
)
SELECT scored_runs, score_le,
       scored_runs - score_le + 1 AS descending_rank,
       100.0 * score_le / scored_runs AS percentile_pct
FROM g;

-- Q3. 运行表中，这个工作流运行了几次？其中多少次登记有日志？
SELECT count(*) AS workflow_runs,
       count(*) FILTER (WHERE log_archive_count > 0) AS unique_archived_runs,
       sum(log_archive_count) AS archived_attempts
FROM read_parquet(getvariable('data_root') || '/clean/runs_clean/*.parquet')
WHERE repo_id = 1059472549
  AND workflow_path = '.github/workflows/pr-review-panel.lock.yml';

-- Q3b. 课程提供的 ZIP 实际覆盖了多少次运行？按运行编号数覆盖了多少次运行，按 ZIP 数有多少次尝试。
WITH wf AS (
    SELECT repo_id, run_id
    FROM read_parquet(getvariable('data_root') || '/clean/runs_clean/*.parquet')
    WHERE repo_id = 1059472549 AND workflow_path = '.github/workflows/pr-review-panel.lock.yml'
), ai AS (
    SELECT repo_id, run_id, count(*) AS n_attempt
    FROM read_parquet(getvariable('p01_root') || '/attempt_index.parquet')
    WHERE archive_bytes > 0
    GROUP BY repo_id, run_id
)
SELECT count(*) AS workflow_runs,
       count(ai.run_id) AS unique_archived_runs,
       sum(ai.n_attempt) AS archived_attempts
FROM wf LEFT JOIN ai USING (repo_id, run_id);

-- Q4. 这个工作流属于哪一组？组里有多少个工作流？
SELECT c.cluster_id, c.cluster_status, c.run_count, s.cluster_size
FROM read_parquet(getvariable('data_root') || '/clusters-full/workflow_clusters/*.parquet') c
JOIN (SELECT cluster_id, count(*) AS cluster_size
      FROM read_parquet(getvariable('data_root') || '/clusters-full/workflow_clusters/*.parquet')
      GROUP BY cluster_id) s USING (cluster_id)
WHERE c.repo_id = 1059472549
  AND c.workflow_path = '.github/workflows/pr-review-panel.lock.yml';
