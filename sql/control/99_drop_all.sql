/* =====================================================================
   CareSync — drop the whole control framework (DEV ONLY).
   ===================================================================== */
DROP VIEW      IF EXISTS ctrl.vw_dq_trend, ctrl.vw_pipeline_run_history, ctrl.vw_table_latest_status;
DROP PROCEDURE IF EXISTS ctrl.usp_get_run_summary, ctrl.usp_end_pipeline_run, ctrl.usp_end_table_run,
                         ctrl.usp_start_table_run, ctrl.usp_get_tables_to_run, ctrl.usp_start_pipeline_run;
DROP TABLE     IF EXISTS ctrl.dq_result, ctrl.audit_log, ctrl.pipeline_run, ctrl.dq_rule, ctrl.watermark, ctrl.table_config;
GO
