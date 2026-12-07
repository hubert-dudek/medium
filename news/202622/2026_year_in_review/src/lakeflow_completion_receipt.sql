WITH upstream AS (
  SELECT EXPLODE_OUTER(FROM_JSON(
    :upstream_completions,
    'ARRAY<STRUCT<workspace_id: STRING, job_id: STRING, run_id: STRING, termination_code: STRING, completion_time: TIMESTAMP>>'
  )) AS completed_job
)
SELECT
  CASE WHEN completed_job.run_id IS NULL THEN 'Manual run' ELSE 'Upstream job completion' END AS start_reason,
  completed_job.workspace_id AS upstream_workspace_id,
  completed_job.job_id AS upstream_job_id,
  completed_job.run_id AS upstream_run_id,
  completed_job.termination_code AS upstream_result,
  completed_job.completion_time AS upstream_completed_at
FROM upstream
