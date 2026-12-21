/* ============================================================================
 * TRENDORA_DW — 01_create_shared_tables.sql
 * Target DBMS : Microsoft SQL Server 2025 (compat level 170)
 * Database    : TRENDORA_DW
 * Schema      : shared
 * Purpose     : Create the shared calendar dimension table DDL ONLY.
 *               No data is loaded by this script (population of 4,383 dates
 *               from 2015-01-01 through 2026-12-31 belongs to the ETL phase).
 *
 * Design notes:
 * - Zero cross-dataset entity dimensions are created; shared.dim_date is the
 *   sole shared reference table.
 * - In Power BI, expose separate role-playing Date tables (DimDate_GT,
 *   DimDate_RR, DimDate_AMZ) so 2015 RetailRocket and 2021-2026 Google Trends
 *   are never unintentionally plotted on the same axis.
 * - Safely rerunnable: checks OBJECT_ID before CREATE TABLE; never drops,
 *   truncates, or modifies existing objects.
 * ============================================================================ */

SET NOCOUNT ON;
GO

IF SCHEMA_ID(N'shared') IS NULL
    EXEC(N'CREATE SCHEMA shared AUTHORIZATION dbo;');
GO

IF OBJECT_ID(N'shared.dim_date', N'U') IS NULL
BEGIN
    CREATE TABLE shared.dim_date
    (
        full_date                DATE         NOT NULL,
        date_key                 INT          NOT NULL,
        year_month               CHAR(7)      NOT NULL,
        year_num                 SMALLINT     NOT NULL,
        quarter_num              TINYINT      NOT NULL,
        month_num                TINYINT      NOT NULL,
        month_name               VARCHAR(9)   NOT NULL,
        day_of_month             TINYINT      NOT NULL,
        day_of_week_iso          TINYINT      NOT NULL,
        is_month_start           BIT          NOT NULL,
        in_retailrocket_window   BIT          NOT NULL,
        in_amazon_window         BIT          NOT NULL,
        in_google_trends_window  BIT          NOT NULL,

        CONSTRAINT PK_shared_dim_date
            PRIMARY KEY CLUSTERED (full_date),
        CONSTRAINT UQ_shared_dim_date_date_key
            UNIQUE (date_key),
        CONSTRAINT CK_shared_dim_date_range
            CHECK (full_date >= '2015-01-01' AND full_date <= '2026-12-31'),
        CONSTRAINT CK_shared_dim_date_year_num
            CHECK (year_num BETWEEN 2015 AND 2026),
        CONSTRAINT CK_shared_dim_date_quarter_num
            CHECK (quarter_num BETWEEN 1 AND 4),
        CONSTRAINT CK_shared_dim_date_month_num
            CHECK (month_num BETWEEN 1 AND 12),
        CONSTRAINT CK_shared_dim_date_day_of_month
            CHECK (day_of_month BETWEEN 1 AND 31),
        CONSTRAINT CK_shared_dim_date_day_of_week_iso
            CHECK (day_of_week_iso BETWEEN 1 AND 7),
        CONSTRAINT CK_shared_dim_date_year_month_format
            CHECK (
                year_month LIKE '[0-9][0-9][0-9][0-9]-0[1-9]'
                OR year_month LIKE '[0-9][0-9][0-9][0-9]-1[0-2]'
            ),
        CONSTRAINT CK_shared_dim_date_date_key_match
            CHECK (date_key = (YEAR(full_date) * 10000) + (MONTH(full_date) * 100) + DAY(full_date))
    );
END;
GO
