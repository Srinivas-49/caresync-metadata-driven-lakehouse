/* =====================================================================
   GENERATED FILE — DO NOT EDIT.
   Source: metadata/tables.yml, metadata/dq_rules.yml
   Regenerate with: python tools/generate_seed.py
   Idempotent upsert of pipeline metadata (8 tables, 21 DQ rules).
   ===================================================================== */
SET NOCOUNT ON;
SET XACT_ABORT ON;
BEGIN TRANSACTION;

MERGE ctrl.table_config AS t
USING (VALUES
    (N'hospitals', N'SOURCE_TO_SILVER', N'neon_postgres', N'public', N'hospitals', NULL, N'MERGE', N'COLUMN', N'updated_at', N'hospital_id', N'updated_at', NULL, NULL, 0, N'hospital_id', NULL, NULL, 10, N'Hospital / facility master data.', 1),
    (N'doctors', N'SOURCE_TO_SILVER', N'neon_postgres', N'public', N'doctors', NULL, N'MERGE', N'COLUMN', N'updated_at', N'doctor_id', N'updated_at', NULL, NULL, 0, N'hospital_id', NULL, NULL, 10, N'Physician roster.', 1),
    (N'patients', N'SOURCE_TO_SILVER', N'neon_postgres', N'public', N'patients', NULL, N'SCD2', N'COLUMN', N'updated_at', N'patient_id', N'updated_at', N'updated_at', NULL, 0, N'patient_id', N'first_name,last_name,date_of_birth', NULL, 20, N'Patient demographics with full change history (SCD Type 2).', 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'adls_csv', NULL, N'lab_results', N'csv', N'MERGE', N'FILE_MODIFIED', NULL, N'lab_result_id', N'reported_at', NULL, N'{"lab_result_id":"bigint","patient_id":"int","hospital_id":"int","doctor_id":"int","test_name":"string","test_date":"date","result_value":"decimal(10,2)","result_unit":"string","result_status":"string","reported_at":"timestamp"}', 1, N'test_date', NULL, NULL, 30, N'Partner lab feed. Partners re-send corrected results with the same lab_result_id, so this is a MERGE (not APPEND) on lab_result_id.', 1),
    (N'insurance_providers', N'SOURCE_TO_SILVER', N'adls_csv', NULL, N'insurance_providers', N'csv', N'FULL', N'FILE_MODIFIED', NULL, N'insurance_provider_id', NULL, NULL, N'{"insurance_provider_id":"int","provider_name":"string","provider_type":"string","contact_email":"string","coverage_region":"string"}', 0, NULL, NULL, NULL, 30, N'Partner insurance reference file (full snapshot each drop).', 1),
    (N'patient_360', N'SILVER_TO_GOLD', N'silver', NULL, NULL, NULL, N'FULL', N'NONE', NULL, N'patient_id', NULL, NULL, NULL, 0, NULL, N'first_name,last_name,date_of_birth', N'patients,hospitals,insurance_providers,lab_results', 100, N'One row per current patient with hospital, insurance and lab summary.', 1),
    (N'hospital_daily_summary', N'SILVER_TO_GOLD', N'silver', NULL, NULL, NULL, N'FULL', N'NONE', NULL, N'hospital_id,summary_date', NULL, NULL, NULL, 0, NULL, NULL, N'lab_results,hospitals', 100, N'One row per hospital per day with lab volume, rates and day-over-day trend.', 1),
    (N'lab_test_trends', N'SILVER_TO_GOLD', N'silver', NULL, NULL, NULL, N'FULL', N'NONE', NULL, N'test_name,year,month', NULL, NULL, NULL, 0, NULL, NULL, N'lab_results', 100, N'One row per test type per month with abnormal/critical rates and MoM trend.', 1)
) AS s (table_name, stage, source_system, source_schema_name, source_object, source_file_format, load_type, watermark_type, watermark_column, merge_keys, dedupe_order_by, scd2_effective_column, schema_hints, allow_schema_evolution, cluster_by, pii_columns, depends_on, load_priority, description, is_active)
ON t.table_name = s.table_name AND t.stage = s.stage
WHEN MATCHED THEN UPDATE SET
        t.source_system = s.source_system,
        t.source_schema_name = s.source_schema_name,
        t.source_object = s.source_object,
        t.source_file_format = s.source_file_format,
        t.load_type = s.load_type,
        t.watermark_type = s.watermark_type,
        t.watermark_column = s.watermark_column,
        t.merge_keys = s.merge_keys,
        t.dedupe_order_by = s.dedupe_order_by,
        t.scd2_effective_column = s.scd2_effective_column,
        t.schema_hints = s.schema_hints,
        t.allow_schema_evolution = s.allow_schema_evolution,
        t.cluster_by = s.cluster_by,
        t.pii_columns = s.pii_columns,
        t.depends_on = s.depends_on,
        t.load_priority = s.load_priority,
        t.description = s.description,
        t.is_active = s.is_active,
        t.updated_timestamp = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN
    INSERT (table_name, stage, source_system, source_schema_name, source_object, source_file_format, load_type, watermark_type, watermark_column, merge_keys, dedupe_order_by, scd2_effective_column, schema_hints, allow_schema_evolution, cluster_by, pii_columns, depends_on, load_priority, description, is_active)
    VALUES (s.table_name, s.stage, s.source_system, s.source_schema_name, s.source_object, s.source_file_format, s.load_type, s.watermark_type, s.watermark_column, s.merge_keys, s.dedupe_order_by, s.scd2_effective_column, s.schema_hints, s.allow_schema_evolution, s.cluster_by, s.pii_columns, s.depends_on, s.load_priority, s.description, s.is_active)
WHEN NOT MATCHED BY SOURCE THEN
    UPDATE SET t.is_active = 0, t.updated_timestamp = SYSUTCDATETIME();

MERGE ctrl.dq_rule AS t
USING (
    SELECT c.table_id, v.rule_name, v.rule_type, v.column_name, v.rule_params,
           v.action, v.threshold_pct, v.is_active
    FROM (VALUES
    (N'patients', N'SOURCE_TO_SILVER', N'patient_id_not_null', N'NOT_NULL', N'patient_id', NULL, N'QUARANTINE', 0.0, 1),
    (N'patients', N'SOURCE_TO_SILVER', N'gender_valid', N'ACCEPTED_VALUES', N'gender', N'{"values":["M","F","O","U"]}', N'WARN', 0.0, 1),
    (N'patients', N'SOURCE_TO_SILVER', N'dob_not_in_future', N'EXPRESSION', N'date_of_birth', N'{"expr":"date_of_birth IS NULL OR date_of_birth <= current_date()"}', N'QUARANTINE', 0.0, 1),
    (N'hospitals', N'SOURCE_TO_SILVER', N'hospital_id_not_null', N'NOT_NULL', N'hospital_id', NULL, N'QUARANTINE', 0.0, 1),
    (N'hospitals', N'SOURCE_TO_SILVER', N'bed_count_positive', N'RANGE', N'bed_count', N'{"min":1,"max":5000}', N'WARN', 0.0, 1),
    (N'doctors', N'SOURCE_TO_SILVER', N'doctor_id_not_null', N'NOT_NULL', N'doctor_id', NULL, N'QUARANTINE', 0.0, 1),
    (N'doctors', N'SOURCE_TO_SILVER', N'phone_format', N'REGEX', N'phone_number', N'{"pattern":"^[0-9]{3}-[0-9]{4}$"}', N'WARN', 0.0, 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'lab_result_id_not_null', N'NOT_NULL', N'lab_result_id', NULL, N'QUARANTINE', 0.0, 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'patient_id_not_null', N'NOT_NULL', N'patient_id', NULL, N'QUARANTINE', 0.0, 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'result_status_valid', N'ACCEPTED_VALUES', N'result_status', N'{"values":["Normal","Abnormal","Critical"]}', N'QUARANTINE', 0.0, 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'result_value_non_negative', N'RANGE', N'result_value', N'{"min":0}', N'QUARANTINE', 0.0, 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'test_date_not_in_future', N'EXPRESSION', N'test_date', N'{"expr":"test_date <= current_date()"}', N'QUARANTINE', 0.0, 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'reported_after_test', N'EXPRESSION', N'reported_at', N'{"expr":"reported_at IS NULL OR CAST(reported_at AS DATE) >= test_date"}', N'WARN', 0.0, 1),
    (N'lab_results', N'SOURCE_TO_SILVER', N'batch_mostly_valid', N'EXPRESSION', N'result_status', N'{"expr":"result_status IS NOT NULL"}', N'FAIL', 50.0, 1),
    (N'insurance_providers', N'SOURCE_TO_SILVER', N'provider_id_not_null', N'NOT_NULL', N'insurance_provider_id', NULL, N'QUARANTINE', 0.0, 1),
    (N'insurance_providers', N'SOURCE_TO_SILVER', N'email_format', N'REGEX', N'contact_email', N'{"pattern":"^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$"}', N'WARN', 0.0, 1),
    (N'patient_360', N'SILVER_TO_GOLD', N'pk_unique', N'UNIQUE', N'patient_id', NULL, N'FAIL', 0.0, 1),
    (N'patient_360', N'SILVER_TO_GOLD', N'not_empty', N'ROW_COUNT_MIN', NULL, N'{"min":1}', N'FAIL', 0.0, 1),
    (N'hospital_daily_summary', N'SILVER_TO_GOLD', N'pk_unique', N'UNIQUE', N'hospital_id,summary_date', NULL, N'FAIL', 0.0, 1),
    (N'hospital_daily_summary', N'SILVER_TO_GOLD', N'rates_in_range', N'RANGE', N'abnormal_rate_pct', N'{"min":0,"max":100}', N'FAIL', 0.0, 1),
    (N'lab_test_trends', N'SILVER_TO_GOLD', N'pk_unique', N'UNIQUE', N'test_name,year,month', NULL, N'FAIL', 0.0, 1)
    ) AS v (table_name, stage, rule_name, rule_type, column_name, rule_params, action, threshold_pct, is_active)
    JOIN ctrl.table_config c ON c.table_name = v.table_name AND c.stage = v.stage
) AS s
ON t.table_id = s.table_id AND t.rule_name = s.rule_name
WHEN MATCHED THEN UPDATE SET
        t.rule_type = s.rule_type, t.column_name = s.column_name, t.rule_params = s.rule_params,
        t.action = s.action, t.threshold_pct = s.threshold_pct, t.is_active = s.is_active
WHEN NOT MATCHED BY TARGET THEN
    INSERT (table_id, rule_name, rule_type, column_name, rule_params, action, threshold_pct, is_active)
    VALUES (s.table_id, s.rule_name, s.rule_type, s.column_name, s.rule_params, s.action, s.threshold_pct, s.is_active)
WHEN NOT MATCHED BY SOURCE THEN
    UPDATE SET t.is_active = 0;

COMMIT TRANSACTION;
GO
