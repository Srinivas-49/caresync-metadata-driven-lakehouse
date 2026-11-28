/* =====================================================================
   CareSync — Control Framework v2 : tables
   Target : Azure SQL Database (ctrl schema)
   Run order: 01_tables.sql -> 02_procedures.sql -> 03_views.sql
              -> 04_seed_metadata.sql (generated from /metadata/*.yml)
   Idempotent: safe to re-run (objects are created only if missing).
   ===================================================================== */

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'ctrl')
    EXEC('CREATE SCHEMA ctrl');
GO

/* ---------------------------------------------------------------------
   ctrl.table_config — one row per managed table, per stage.
   This row IS the contract passed to Databricks (as JSON) at run time.
   --------------------------------------------------------------------- */
IF OBJECT_ID('ctrl.table_config') IS NULL
CREATE TABLE ctrl.table_config (
    table_id               INT IDENTITY(1,1) CONSTRAINT pk_table_config PRIMARY KEY,
    table_name             VARCHAR(128)  NOT NULL,
    stage                  VARCHAR(20)   NOT NULL
                           CONSTRAINT ck_table_config_stage CHECK (stage IN ('SOURCE_TO_SILVER','SILVER_TO_GOLD')),
    source_system          VARCHAR(50)   NULL,     -- neon_postgres | adls_csv | silver
    source_schema_name     VARCHAR(128)  NULL,
    source_object          VARCHAR(256)  NULL,     -- table name or ADLS folder
    source_file_format     VARCHAR(20)   NULL,     -- csv | parquet | json
    load_type              VARCHAR(10)   NOT NULL
                           CONSTRAINT ck_table_config_load_type CHECK (load_type IN ('FULL','APPEND','MERGE','SCD2')),
    watermark_type         VARCHAR(20)   NOT NULL CONSTRAINT df_table_config_wm_type DEFAULT 'NONE'
                           CONSTRAINT ck_table_config_wm_type CHECK (watermark_type IN ('NONE','COLUMN','FILE_MODIFIED')),
    watermark_column       VARCHAR(128)  NULL,
    merge_keys             VARCHAR(512)  NULL,     -- comma separated business keys
    dedupe_order_by        VARCHAR(128)  NULL,     -- latest record per key wins
    scd2_effective_column  VARCHAR(128)  NULL,
    schema_hints           NVARCHAR(MAX) NULL      -- JSON {"col":"type"} for untyped sources (CSV)
                           CONSTRAINT ck_table_config_schema_hints CHECK (schema_hints IS NULL OR ISJSON(schema_hints) = 1),
    allow_schema_evolution BIT           NOT NULL CONSTRAINT df_table_config_evo DEFAULT 0,
    cluster_by             VARCHAR(512)  NULL,     -- Delta liquid clustering keys
    pii_columns            VARCHAR(512)  NULL,     -- masked by Unity Catalog column masks
    depends_on             VARCHAR(512)  NULL,     -- gold: upstream silver tables
    load_priority          INT           NOT NULL CONSTRAINT df_table_config_prio DEFAULT 100,
    description            NVARCHAR(1000) NULL,
    is_active              BIT           NOT NULL CONSTRAINT df_table_config_active DEFAULT 1,
    created_timestamp      DATETIME2(3)  NOT NULL CONSTRAINT df_table_config_created DEFAULT SYSUTCDATETIME(),
    updated_timestamp      DATETIME2(3)  NOT NULL CONSTRAINT df_table_config_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT uq_table_config_name_stage UNIQUE (table_name, stage),
    CONSTRAINT ck_table_config_wm_column CHECK (watermark_type <> 'COLUMN' OR watermark_column IS NOT NULL),
    CONSTRAINT ck_table_config_keys CHECK (load_type NOT IN ('MERGE','SCD2') OR merge_keys IS NOT NULL)
);
GO

/* ---------------------------------------------------------------------
   ctrl.watermark — high-water mark per table. Only ever moves forward.
   --------------------------------------------------------------------- */
IF OBJECT_ID('ctrl.watermark') IS NULL
CREATE TABLE ctrl.watermark (
    table_id               INT           NOT NULL CONSTRAINT pk_watermark PRIMARY KEY
                           CONSTRAINT fk_watermark_table REFERENCES ctrl.table_config (table_id),
    watermark_value        VARCHAR(64)   NOT NULL, -- ISO-8601 UTC timestamp
    last_run_id            VARCHAR(100)  NULL,
    last_updated_timestamp DATETIME2(3)  NOT NULL CONSTRAINT df_watermark_updated DEFAULT SYSUTCDATETIME()
);
GO

/* ---------------------------------------------------------------------
   ctrl.dq_rule — data quality rules evaluated by the Databricks DQ engine
   --------------------------------------------------------------------- */
IF OBJECT_ID('ctrl.dq_rule') IS NULL
CREATE TABLE ctrl.dq_rule (
    rule_id         INT IDENTITY(1,1) CONSTRAINT pk_dq_rule PRIMARY KEY,
    table_id        INT           NOT NULL CONSTRAINT fk_dq_rule_table REFERENCES ctrl.table_config (table_id),
    rule_name       VARCHAR(128)  NOT NULL,
    rule_type       VARCHAR(30)   NOT NULL
                    CONSTRAINT ck_dq_rule_type CHECK (rule_type IN
                    ('NOT_NULL','ACCEPTED_VALUES','RANGE','REGEX','EXPRESSION','UNIQUE','ROW_COUNT_MIN')),
    column_name     VARCHAR(256)  NULL,
    rule_params     NVARCHAR(MAX) NULL CONSTRAINT ck_dq_rule_params CHECK (rule_params IS NULL OR ISJSON(rule_params) = 1),
    action          VARCHAR(12)   NOT NULL CONSTRAINT ck_dq_rule_action CHECK (action IN ('QUARANTINE','WARN','FAIL')),
    threshold_pct   DECIMAL(5,2)  NOT NULL CONSTRAINT df_dq_rule_threshold DEFAULT 0,
    is_active       BIT           NOT NULL CONSTRAINT df_dq_rule_active DEFAULT 1,
    CONSTRAINT uq_dq_rule UNIQUE (table_id, rule_name)
);
GO

/* ---------------------------------------------------------------------
   ctrl.pipeline_run — one row per PL_MASTER execution
   --------------------------------------------------------------------- */
IF OBJECT_ID('ctrl.pipeline_run') IS NULL
CREATE TABLE ctrl.pipeline_run (
    run_id          VARCHAR(100)  NOT NULL CONSTRAINT pk_pipeline_run PRIMARY KEY,
    pipeline_name   VARCHAR(128)  NOT NULL,
    trigger_type    VARCHAR(50)   NULL,
    environment     VARCHAR(10)   NULL,
    status          VARCHAR(20)   NOT NULL
                    CONSTRAINT ck_pipeline_run_status CHECK (status IN ('RUNNING','SUCCESS','PARTIAL','FAILED')),
    tables_total    INT           NULL,
    tables_failed   INT           NULL,
    start_time      DATETIME2(3)  NOT NULL CONSTRAINT df_pipeline_run_start DEFAULT SYSUTCDATETIME(),
    end_time        DATETIME2(3)  NULL
);
GO

/* ---------------------------------------------------------------------
   ctrl.audit_log — one row per table, per run, per stage
   (unique per run+table+stage, so ADF retries update the same row)
   --------------------------------------------------------------------- */
IF OBJECT_ID('ctrl.audit_log') IS NULL
CREATE TABLE ctrl.audit_log (
    audit_id          BIGINT IDENTITY(1,1) CONSTRAINT pk_audit_log PRIMARY KEY,
    adf_run_id        VARCHAR(100)  NOT NULL,
    table_id          INT           NOT NULL CONSTRAINT fk_audit_table REFERENCES ctrl.table_config (table_id),
    stage             VARCHAR(20)   NOT NULL
                      CONSTRAINT ck_audit_stage CHECK (stage IN ('SOURCE_TO_SILVER','SILVER_TO_GOLD')),
    status            VARCHAR(20)   NOT NULL
                      CONSTRAINT ck_audit_status CHECK (status IN ('IN_PROGRESS','SUCCESS','NO_DATA','SKIPPED','FAILED')),
    attempt           INT           NOT NULL CONSTRAINT df_audit_attempt DEFAULT 1,
    rows_read         BIGINT        NULL,
    rows_inserted     BIGINT        NULL,
    rows_updated      BIGINT        NULL,
    rows_written      BIGINT        NULL,
    rows_quarantined  BIGINT        NULL,
    watermark_from    VARCHAR(64)   NULL,
    watermark_to      VARCHAR(64)   NULL,
    result_json       NVARCHAR(MAX) NULL,
    error_message     NVARCHAR(4000) NULL,
    start_time        DATETIME2(3)  NOT NULL CONSTRAINT df_audit_start DEFAULT SYSUTCDATETIME(),
    end_time          DATETIME2(3)  NULL,
    CONSTRAINT uq_audit_run_table_stage UNIQUE (adf_run_id, table_id, stage)
);
GO

/* ---------------------------------------------------------------------
   ctrl.dq_result — outcome of every DQ rule, every run
   --------------------------------------------------------------------- */
IF OBJECT_ID('ctrl.dq_result') IS NULL
CREATE TABLE ctrl.dq_result (
    dq_result_id   BIGINT IDENTITY(1,1) CONSTRAINT pk_dq_result PRIMARY KEY,
    adf_run_id     VARCHAR(100)  NOT NULL,
    table_id       INT           NOT NULL CONSTRAINT fk_dq_result_table REFERENCES ctrl.table_config (table_id),
    rule_name      VARCHAR(128)  NOT NULL,
    action         VARCHAR(12)   NOT NULL,
    total_count    BIGINT        NOT NULL,
    failed_count   BIGINT        NOT NULL,
    failed_pct     DECIMAL(6,2)  NOT NULL,
    passed         BIT           NOT NULL,
    created_timestamp DATETIME2(3) NOT NULL CONSTRAINT df_dq_result_created DEFAULT SYSUTCDATETIME()
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_audit_log_run')
    CREATE INDEX ix_audit_log_run ON ctrl.audit_log (adf_run_id, stage) INCLUDE (status);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dq_result_run')
    CREATE INDEX ix_dq_result_run ON ctrl.dq_result (adf_run_id, table_id);
GO
