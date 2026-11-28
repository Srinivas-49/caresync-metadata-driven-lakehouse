/* =====================================================================
   CareSync — Control Framework v2 : operational views
   Used for monitoring dashboards and on-call triage.
   ===================================================================== */

/* Latest outcome per table — "is everything fresh?" */
CREATE OR ALTER VIEW ctrl.vw_table_latest_status AS
WITH ranked AS (
    SELECT a.*, ROW_NUMBER() OVER (PARTITION BY a.table_id, a.stage ORDER BY a.start_time DESC) AS rn
    FROM ctrl.audit_log a
)
SELECT c.table_name, r.stage, r.status, r.adf_run_id, r.rows_read, r.rows_written,
       r.rows_quarantined, r.start_time, r.end_time, w.watermark_value,
       DATEDIFF(HOUR, w.last_updated_timestamp, SYSUTCDATETIME()) AS hours_since_watermark_moved,
       r.error_message
FROM ranked r
JOIN ctrl.table_config c ON c.table_id = r.table_id
LEFT JOIN ctrl.watermark w ON w.table_id = r.table_id
WHERE r.rn = 1;
GO

/* Run history with duration — trend runtime regressions */
CREATE OR ALTER VIEW ctrl.vw_pipeline_run_history AS
SELECT run_id, pipeline_name, environment, trigger_type, status, tables_total, tables_failed,
       start_time, end_time, DATEDIFF(SECOND, start_time, end_time) AS duration_seconds
FROM ctrl.pipeline_run;
GO

/* DQ failure trend per rule — spot a partner feed degrading over time */
CREATE OR ALTER VIEW ctrl.vw_dq_trend AS
SELECT c.table_name, d.rule_name, d.action,
       CAST(d.created_timestamp AS DATE) AS run_date,
       SUM(d.total_count) AS total_rows, SUM(d.failed_count) AS failed_rows,
       CAST(100.0 * SUM(d.failed_count) / NULLIF(SUM(d.total_count), 0) AS DECIMAL(6,2)) AS failed_pct
FROM ctrl.dq_result d
JOIN ctrl.table_config c ON c.table_id = d.table_id
GROUP BY c.table_name, d.rule_name, d.action, CAST(d.created_timestamp AS DATE);
GO
