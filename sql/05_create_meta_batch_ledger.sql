/* ============================================================================
 * TRENDORA_DW — 05_create_meta_batch_ledger.sql
 * Target DBMS : Microsoft SQL Server 2025 (compat level 170)
 * Database    : TRENDORA_DW
 * Schema      : meta
 * Purpose     : Create the authoritative SQL-side transactional batch ledger
 *               used by TRENDORA's Python ETL loaders for crash-safe
 *               checkpointing, restartability, and duplicate prevention.
 *
 * Critical atomicity design:
 * - Each batch's 'COMMITTED' row in meta.etl_batch_ledger MUST be inserted
 *   inside the EXACT SAME SQL Server transaction as the target-table rows.
 * - Eliminates the dual-write crash window between SQL COMMIT and external
 *   JSON checkpoint files.
 * - Filtered unique index UX_meta_etl_batch_ledger_committed enforces at most
 *   one COMMITTED entry per (target_table, source_file, batch_number), while
 *   still allowing optional post-rollback 'FAILED' diagnostic records to be
 *   written before a subsequent successful retry.
 * - No foreign keys added (avoids coupling operational metadata to analytical
 *   schemas).
 * - Safely rerunnable: checks OBJECT_ID / index existence; never drops or
 *   truncates existing objects.
 * ============================================================================ */

SET NOCOUNT ON;
GO

IF SCHEMA_ID(N'meta') IS NULL
    EXEC(N'CREATE SCHEMA meta AUTHORIZATION dbo;');
GO

IF OBJECT_ID(N'meta.etl_batch_ledger', N'U') IS NULL
BEGIN
    CREATE TABLE meta.etl_batch_ledger
    (
        ledger_id            BIGINT          IDENTITY(1,1) NOT NULL,
        target_table         VARCHAR(128)    NOT NULL,
        source_file          VARCHAR(260)    NOT NULL,
        source_fingerprint   CHAR(64)        NOT NULL, -- SHA-256 hex digest of source file
        batch_number         INT             NOT NULL,
        row_offset           BIGINT          NOT NULL,
        expected_row_count   INT             NOT NULL,
        committed_row_count  INT             NOT NULL,
        first_key            NVARCHAR(128)   NULL,
        last_key             NVARCHAR(128)   NULL,
        [status]             VARCHAR(24)     NOT NULL, -- 'COMMITTED' or 'FAILED'
        elapsed_ms           INT             NULL,
        error_detail         NVARCHAR(2000)  NULL,
        committed_utc        DATETIME2(3)    NOT NULL
            CONSTRAINT DF_meta_etl_batch_ledger_committed_utc DEFAULT (SYSUTCDATETIME()),

        CONSTRAINT PK_meta_etl_batch_ledger
            PRIMARY KEY CLUSTERED (ledger_id),
        CONSTRAINT CK_meta_etl_batch_ledger_status
            CHECK ([status] IN ('COMMITTED', 'FAILED')),
        CONSTRAINT CK_meta_etl_batch_ledger_batch_number
            CHECK (batch_number >= 0),
        CONSTRAINT CK_meta_etl_batch_ledger_row_offset
            CHECK (row_offset >= 0),
        CONSTRAINT CK_meta_etl_batch_ledger_expected_rows
            CHECK (expected_row_count >= 0),
        CONSTRAINT CK_meta_etl_batch_ledger_committed_rows
            CHECK (
                ([status] = 'COMMITTED' AND committed_row_count = expected_row_count)
                OR ([status] = 'FAILED' AND committed_row_count = 0)
            ),
        CONSTRAINT CK_meta_etl_batch_ledger_elapsed_ms
            CHECK (elapsed_ms IS NULL OR elapsed_ms >= 0)
    );
END;
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'meta.etl_batch_ledger')
      AND name = N'UX_meta_etl_batch_ledger_committed'
)
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX UX_meta_etl_batch_ledger_committed
        ON meta.etl_batch_ledger (target_table, source_file, batch_number)
        WHERE [status] = 'COMMITTED';
END;
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'meta.etl_batch_ledger')
      AND name = N'IX_meta_etl_batch_ledger_table_status'
)
BEGIN
    CREATE NONCLUSTERED INDEX IX_meta_etl_batch_ledger_table_status
        ON meta.etl_batch_ledger (target_table, [status], batch_number)
        INCLUDE (source_fingerprint, row_offset, committed_row_count, committed_utc);
END;
GO
