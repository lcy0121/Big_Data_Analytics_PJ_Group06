-- P08-T03 独立复算案例（黄志成）· DuckDB SQL
--
-- 目标 run：29189310525（repo 1059472549，.github/workflows/pr-review-panel.lock.yml）
--
-- 本轮输入批次（首轮集群验收，同 [p08_t01_base_acceptance.json] / [p08_course_demo.json]）：
--   P01 full-7ad7075ddaffa6b22dbc62527fef47fd39aec7373769c1ea70be6c2ce1b76ceb
--   P02 app-20261202010901-0048_7fbbdb78
--   P03 p03-0655cad6398456fffb1dfb655e7f7cf4594936488710292e65b19ab427928280
--   P04 app-20261202012513-0051（主跑）
--   P05 app-20261202012132-0050
--
-- 输入表行数（读回即核，与本轮批次一致）：
--   scores/run_scores 4,112,526 行、clean/runs_clean 4,112,526 行、
--   features/workflow_profile 11,396 行、clusters-full/workflow_clusters 11,396 行。
--
-- 数据目录布局（指向首轮 P08 基础复跑导出目录，例如 node1 的 /tmp/group06-p08.HK716TkU）：
--   <data_root>/clean/runs_clean/*.parquet
--   <data_root>/scores/run_scores/*.parquet
--   <data_root>/features/workflow_profile.parquet
--   <data_root>/clusters-full/workflow_clusters/*.parquet
--   <p01_root>/attempt_index.parquet（P01 全量批次，仅 Q3b 课程包覆盖对账用）
--
-- 运行命令（先按你的机器改好 data_root、p01_root，再执行）：
--   duckdb < reports/p08/p08_t03_duckdb_case.sql
--
-- 预期（原始精度，供逐值比对）：
--   Q1 评分  0.9980805075747837（scored，longer_elapsed，elapsed 256188，median 1788，mad 330，n_history 64，attempts 4）
--   Q2 分母  可评分 run 1,655,639；score <= 该分 1,631,387；降序第 24,253；百分位 98.53519%
--   Q3 工作流 run 数 1,102；有归档的唯一 run 135；归档 attempt 142（135 的单位是“唯一 run”，142 的单位是“attempt”）
--   Q3b 课程包覆盖对账：同样 1,102 / 135 / 142
--   Q4 原型  簇 4（规模 1,183）

SET VARIABLE data_root = '/path/to/p08-base-replay';
SET VARIABLE p01_root = '/path/to/p01-batch';
SET TimeZone = 'UTC';

-- Q1. P05 评分分项。
SELECT run_id, score, score_status, reason,
       elapsed_seconds, median_seconds, mad_seconds, n_history, run_attempts,
       strftime(created_at_utc, '%Y-%m-%d %H:%M:%S') AS created_at_utc,
       strftime(score_at_utc, '%Y-%m-%d %H:%M:%S') AS score_at_utc
FROM read_parquet(getvariable('data_root') || '/scores/run_scores/*.parquet')
WHERE run_id = 29189310525;

-- Q2. 全局评分分母与降序名次/百分位（保留原始精度）。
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

-- Q3. 工作流分母：run 数、有归档的唯一 run 数与归档 attempt 数。
-- 口径说明：log_archive_count 是清洗表的源表登记字段（全体 561,367 run / 562,877 attempt），
-- 不是课程包实际覆盖；课程包覆盖以 P01 attempt_index 的非空 ZIP 为准（全体 30,393 run / 30,427 attempt）。
-- 本例工作流两者逐键一致：1,102 run、135 个有归档唯一 run、142 个 attempt。
SELECT count(*) AS workflow_runs,
       count(*) FILTER (WHERE log_archive_count > 0) AS unique_archived_runs,
       sum(log_archive_count) AS archived_attempts
FROM read_parquet(getvariable('data_root') || '/clean/runs_clean/*.parquet')
WHERE repo_id = 1059472549
  AND workflow_path = '.github/workflows/pr-review-panel.lock.yml';

-- Q3b. 课程包实际覆盖对账：P01 attempt_index 按仓库、run 汇总非空 ZIP，再左连工作流 run，
-- 避免多 attempt 放大分母（结果应与 Q3 的 135/142 一致）。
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

-- Q4. P04 原型及其规模（原型口径的分母）。
SELECT c.cluster_id, c.cluster_status, c.run_count, s.cluster_size
FROM read_parquet(getvariable('data_root') || '/clusters-full/workflow_clusters/*.parquet') c
JOIN (SELECT cluster_id, count(*) AS cluster_size
      FROM read_parquet(getvariable('data_root') || '/clusters-full/workflow_clusters/*.parquet')
      GROUP BY cluster_id) s USING (cluster_id)
WHERE c.repo_id = 1059472549
  AND c.workflow_path = '.github/workflows/pr-review-panel.lock.yml';
