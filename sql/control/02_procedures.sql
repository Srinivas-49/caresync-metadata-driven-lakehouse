/* =====================================================================
   CareSync — Control Framework v2 : stored procedures
   All ADF <-> control-DB interaction goes through these procedures:
   no ad-hoc string-built SQL in pipelines, one place to change logic,
   parameterised (no SQL injection through pipeline expressions).
   ===================================================================== */

/* ---------------------------------------------------------------------
   usp_start_pipeline_run — called first by PL_MASTER
   --------------------------------------------------------------------- */
CREATE OR ALTER PROCEDURE ctrl.usp_start_pipeline_run
    @run_id        VARCHAR(100),
    @pipeline_name VARCHAR(128),
    @trigger_type  VARCHAR(50) = NULL,
    @environment   VARCHAR(10) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    MERGE ctrl.pipeline_run AS t
    USING (SELECT @run_id AS run_id) AS s ON t.run_id = s.run_id
    WHEN MATCHED THEN UPDATE SET status = 'RUNNING', end_time = NULL
    WHEN NOT MATCHED THEN
        INSERT (run_id, pipeline_name, trigger_type, environment, status)
        VALUES (@run_id, @pipeline_name, @trigger_type, @environment, 'RUNNING');

    SELECT run_id,
           CONVERT(VARCHAR(10), start_time, 23) AS run_date,
           -- One window end for the whole run: files landing after this instant
           -- belong to the next run (no race between listing and watermarking).
           CONVERT(VARCHAR(33), start_time, 127) + 'Z' AS window_end
    FROM ctrl.pipeline_run WHERE run_id = @run_id;
END;
GO

/* ---------------------------------------------------------------------
   usp_get_tables_to_run — drives the ForEach in each stage.
   SILVER_TO_GOLD: a gold table is SKIPPED (and audited as such) if any
   upstream silver table FAILED in this run, so gold never publishes a
   half-refreshed picture.
   --------------------------------------------------------------------- */
CREATE OR ALTER PROCEDURE ctrl.usp_get_tables_to_run
    @run_id        VARCHAR(100),
    @stage         VARCHAR(20),
    @source_system VARCHAR(50) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @stage = 'SILVER_TO_GOLD'
    BEGIN
        ;WITH failed_upstream AS (
            SELECT g.table_id, STRING_AGG(s.table_name, ',') AS failed_deps
            FROM ctrl.table_config g
            CROSS APPLY STRING_SPLIT(g.depends_on, ',') d
            JOIN ctrl.table_config s
              ON s.table_name = LTRIM(RTRIM(d.value)) AND s.stage = 'SOURCE_TO_SILVER'
            JOIN ctrl.audit_log a
              ON a.table_id = s.table_id AND a.adf_run_id = @run_id
             AND a.stage = 'SOURCE_TO_SILVER' AND a.status = 'FAILED'
            WHERE g.stage = 'SILVER_TO_GOLD' AND g.is_active = 1
            GROUP BY g.table_id
        )
        MERGE ctrl.audit_log AS t
        USING failed_upstream AS f
           ON t.adf_run_id = @run_id AND t.table_id = f.table_id AND t.stage = 'SILVER_TO_GOLD'
        WHEN MATCHED THEN UPDATE SET status = 'SKIPPED', end_time = SYSUTCDATETIME(),
             error_message = 'Upstream failed: ' + f.failed_deps
        WHEN NOT MATCHED THEN
             INSERT (adf_run_id, table_id, stage, status, end_time, error_message)
             VALUES (@run_id, f.table_id, 'SILVER_TO_GOLD', 'SKIPPED', SYSUTCDATETIME(),
                     'Upstream failed: ' + f.failed_deps);
    END;

    SELECT c.table_id, c.table_name, c.source_system, c.load_priority
    FROM ctrl.table_config c
    WHERE c.is_active = 1
      AND c.stage = @stage
      AND (@source_system IS NULL OR c.source_system = @source_system)
      AND NOT EXISTS (SELECT 1 FROM ctrl.audit_log a
                      WHERE a.adf_run_id = @run_id AND a.table_id = c.table_id
                        AND a.stage = @stage AND a.status = 'SKIPPED')
    ORDER BY c.load_priority, c.table_id;
END;
GO

/* ---------------------------------------------------------------------
   usp_start_table_run — marks IN_PROGRESS and returns the complete
   run contract for one table as a single JSON document. Databricks
   never connects to the control DB; everything it needs is in here.
   --------------------------------------------------------------------- */
CREATE OR ALTER PROCEDURE ctrl.usp_start_table_run
    @run_id   VARCHAR(100),
    @table_id INT,
    @stage    VARCHAR(20)
AS
BEGIN
    SET NOCOUNT ON;

    MERGE ctrl.audit_log AS t
    USING (SELECT @run_id AS adf_run_id, @table_id AS table_id, @stage AS stage) AS s
       ON t.adf_run_id = s.adf_run_id AND t.table_id = s.table_id AND t.stage = s.stage
    WHEN MATCHED THEN UPDATE SET status = 'IN_PROGRESS', attempt = t.attempt + 1,
         start_time = SYSUTCDATETIME(), end_time = NULL, error_message = NULL
    WHEN NOT MATCHED THEN INSERT (adf_run_id, table_id, stage, status)
         VALUES (@run_id, @table_id, @stage, 'IN_PROGRESS');

    DECLARE @window_end VARCHAR(40), @run_date VARCHAR(10);
    SELECT @window_end = CONVERT(VARCHAR(33), start_time, 127) + 'Z',
           @run_date   = CONVERT(VARCHAR(10), start_time, 23)
    FROM ctrl.pipeline_run WHERE run_id = @run_id;

    -- Standalone child-pipeline runs (no master row) still get a window.
    SET @window_end = COALESCE(@window_end, CONVERT(VARCHAR(33), SYSUTCDATETIME(), 127) + 'Z');
    SET @run_date   = COALESCE(@run_date, CONVERT(VARCHAR(10), SYSUTCDATETIME(), 23));

    DECLARE @watermark_from VARCHAR(64) =
        COALESCE((SELECT watermark_value FROM ctrl.watermark WHERE table_id = @table_id),
                 '1900-01-01T00:00:00');

    UPDATE ctrl.audit_log SET watermark_from = @watermark_from
    WHERE adf_run_id = @run_id AND table_id = @table_id AND stage = @stage;

    SELECT
        c.table_id,
        c.table_name,
        c.source_system,
        c.source_schema_name,
        c.source_object,
        c.load_type,
        c.watermark_type,
        c.watermark_column,
        @watermark_from AS watermark_from,
        @window_end     AS window_end,
        -- e.g. neon_postgres/patients/run_date=2026-11-28/run_id=<guid>
        CONCAT(c.source_system, '/', c.table_name, '/run_date=', @run_date, '/run_id=', @run_id) AS landing_folder,
        -- Fully-built extract query for SQL sources (ADF Copy just executes it).
        -- '>=' (not '>') deliberately re-reads the boundary timestamp: rows committed
        -- in the same microsecond as the last watermark are never lost, and the
        -- hash-checked MERGE/SCD2 in silver makes the overlap a no-op.
        CASE WHEN c.source_system = 'neon_postgres' THEN
             CONCAT('SELECT * FROM ', c.source_schema_name, '.', c.source_object,
                    CASE WHEN c.watermark_type = 'COLUMN'
                         THEN CONCAT(' WHERE ', c.watermark_column, ' >= ''', @watermark_from, '''')
                         ELSE '' END)
        END AS extract_query,
        (
            SELECT
                c.table_id, c.table_name, c.stage, c.source_system, c.source_object,
                c.source_file_format, c.load_type, c.watermark_type, c.watermark_column,
                c.merge_keys, c.dedupe_order_by, c.scd2_effective_column,
                JSON_QUERY(c.schema_hints) AS schema_hints,
                CAST(c.allow_schema_evolution AS BIT) AS allow_schema_evolution,
                c.cluster_by, c.pii_columns, c.depends_on, c.description,
                @watermark_from AS watermark_from,
                @window_end     AS window_end,
                @run_id         AS run_id,
                CONCAT(c.source_system, '/', c.table_name, '/run_date=', @run_date, '/run_id=', @run_id) AS landing_folder,
                JSON_QUERY(COALESCE((
                    SELECT r.rule_id, r.rule_name, r.rule_type, r.column_name,
                           JSON_QUERY(r.rule_params) AS rule_params, r.action, r.threshold_pct
                    FROM ctrl.dq_rule r
                    WHERE r.table_id = c.table_id AND r.is_active = 1
                    ORDER BY r.rule_id
                    FOR JSON PATH, INCLUDE_NULL_VALUES), '[]')) AS dq_rules
            FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES
        ) AS config_json
    FROM ctrl.table_config c
    WHERE c.table_id = @table_id;
END;
GO

/* ---------------------------------------------------------------------
   usp_end_table_run — records the outcome. On SUCCESS, parses the
   notebook's JSON result (metrics + DQ outcomes) and advances the
   watermark monotonically (never backwards, never on failure).
   --------------------------------------------------------------------- */
CREATE OR ALTER PROCEDURE ctrl.usp_end_table_run
    @run_id        VARCHAR(100),
    @table_id      INT,
    @stage         VARCHAR(20),
    @status        VARCHAR(20),            -- SUCCESS | FAILED
    @result_json   NVARCHAR(MAX) = NULL,   -- dbutils.notebook.exit() payload
    @error_message NVARCHAR(4000) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @result_json IS NOT NULL AND ISJSON(@result_json) = 0
    BEGIN
        SET @error_message = CONCAT('Non-JSON notebook output: ', LEFT(@result_json, 3000));
        SET @result_json = NULL;
        SET @status = 'FAILED';
    END;

    DECLARE @final_status VARCHAR(20) =
        CASE WHEN @status = 'SUCCESS' AND JSON_VALUE(@result_json, '$.status') = 'NO_DATA' THEN 'NO_DATA'
             WHEN @status = 'SUCCESS' THEN 'SUCCESS'
             ELSE 'FAILED' END;
    DECLARE @new_wm VARCHAR(64) = JSON_VALUE(@result_json, '$.new_watermark');

    BEGIN TRANSACTION;

    UPDATE ctrl.audit_log
       SET status           = @final_status,
           end_time         = SYSUTCDATETIME(),
           rows_read        = TRY_CAST(JSON_VALUE(@result_json, '$.rows_read')        AS BIGINT),
           rows_inserted    = TRY_CAST(JSON_VALUE(@result_json, '$.rows_inserted')    AS BIGINT),
           rows_updated     = TRY_CAST(JSON_VALUE(@result_json, '$.rows_updated')     AS BIGINT),
           rows_written     = TRY_CAST(JSON_VALUE(@result_json, '$.rows_written')     AS BIGINT),
           rows_quarantined = TRY_CAST(JSON_VALUE(@result_json, '$.rows_quarantined') AS BIGINT),
           watermark_to     = CASE WHEN @final_status IN ('SUCCESS','NO_DATA') THEN @new_wm END,
           result_json      = @result_json,
           error_message    = LEFT(@error_message, 4000)
     WHERE adf_run_id = @run_id AND table_id = @table_id AND stage = @stage;

    IF @result_json IS NOT NULL
        INSERT INTO ctrl.dq_result (adf_run_id, table_id, rule_name, action, total_count, failed_count, failed_pct, passed)
        SELECT @run_id, @table_id, j.rule_name, j.action, j.total_count, j.failed_count, j.failed_pct, j.passed
        FROM OPENJSON(@result_json, '$.dq_results')
             WITH (rule_name    VARCHAR(128) '$.rule_name',
                   action       VARCHAR(12)  '$.action',
                   total_count  BIGINT       '$.total_count',
                   failed_count BIGINT       '$.failed_count',
                   failed_pct   DECIMAL(6,2) '$.failed_pct',
                   passed       BIT          '$.passed') AS j;

    IF @final_status IN ('SUCCESS','NO_DATA') AND @new_wm IS NOT NULL
    BEGIN
        MERGE ctrl.watermark AS t
        USING (SELECT @table_id AS table_id) AS s ON t.table_id = s.table_id
        WHEN MATCHED AND TRY_CONVERT(DATETIME2(6), REPLACE(@new_wm, 'Z', ''))
                       > TRY_CONVERT(DATETIME2(6), REPLACE(t.watermark_value, 'Z', ''))
             THEN UPDATE SET watermark_value = @new_wm, last_run_id = @run_id,
                             last_updated_timestamp = SYSUTCDATETIME()
        WHEN NOT MATCHED THEN INSERT (table_id, watermark_value, last_run_id)
             VALUES (@table_id, @new_wm, @run_id);
    END;

    COMMIT TRANSACTION;
END;
GO

/* ---------------------------------------------------------------------
   usp_end_pipeline_run — closes the run; ADF fails the master pipeline
   when status <> SUCCESS so monitoring/alerting sees the real outcome.
   --------------------------------------------------------------------- */
CREATE OR ALTER PROCEDURE ctrl.usp_end_pipeline_run
    @run_id VARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @total INT, @failed INT, @skipped INT;

    SELECT @total   = COUNT(*),
           @failed  = SUM(CASE WHEN status IN ('FAILED','IN_PROGRESS') THEN 1 ELSE 0 END),
           @skipped = SUM(CASE WHEN status = 'SKIPPED' THEN 1 ELSE 0 END)
    FROM ctrl.audit_log WHERE adf_run_id = @run_id;

    -- Anything still IN_PROGRESS when the master ends was killed (timeout / cancel).
    UPDATE ctrl.audit_log
       SET status = 'FAILED', end_time = SYSUTCDATETIME(),
           error_message = COALESCE(error_message, 'Run ended while table was IN_PROGRESS')
     WHERE adf_run_id = @run_id AND status = 'IN_PROGRESS';

    UPDATE ctrl.pipeline_run
       SET status = CASE WHEN COALESCE(@total, 0) = 0           THEN 'FAILED'
                         WHEN @failed = 0 AND @skipped = 0      THEN 'SUCCESS'
                         WHEN @failed + @skipped >= @total      THEN 'FAILED'
                         ELSE 'PARTIAL' END,
           tables_total  = COALESCE(@total, 0),
           tables_failed = COALESCE(@failed, 0) + COALESCE(@skipped, 0),
           end_time      = SYSUTCDATETIME()
     WHERE run_id = @run_id;

    SELECT run_id, status, tables_total, tables_failed,
           DATEDIFF(SECOND, start_time, end_time) AS duration_seconds
    FROM ctrl.pipeline_run WHERE run_id = @run_id;
END;
GO

/* ---------------------------------------------------------------------
   usp_get_run_summary — feeds the run-report e-mail (Logic App)
   --------------------------------------------------------------------- */
CREATE OR ALTER PROCEDURE ctrl.usp_get_run_summary
    @run_id VARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;
    SELECT c.table_name, a.stage, a.status, a.attempt,
           a.rows_read, a.rows_inserted, a.rows_updated, a.rows_quarantined,
           a.watermark_from, a.watermark_to,
           DATEDIFF(SECOND, a.start_time, a.end_time) AS duration_seconds,
           (SELECT COUNT(*) FROM ctrl.dq_result d
             WHERE d.adf_run_id = a.adf_run_id AND d.table_id = a.table_id AND d.passed = 0) AS dq_rules_failed,
           a.error_message
    FROM ctrl.audit_log a
    JOIN ctrl.table_config c ON c.table_id = a.table_id
    WHERE a.adf_run_id = @run_id
    ORDER BY CASE a.stage WHEN 'SOURCE_TO_SILVER' THEN 1 ELSE 2 END, c.load_priority, c.table_name;
END;
GO
