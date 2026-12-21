/* ============================================================================
 * TRENDORA_DW — 02_create_gt_tables.sql
 * Target DBMS : Microsoft SQL Server 2025 (compat level 170)
 * Database    : TRENDORA_DW
 * Schema      : gt (Google Trends, 2021-12-01 to 2026-12-01)
 * Purpose     : Create core Google Trends tables matching verified Parquet
 *               schemas exactly (no data loaded; no extra NCIs).
 *
 * Source Parquet mapping:
 * - gt.keywords     <- datasets/processed/google_trends/google_trends_keywords.parquet (5 rows)
 * - gt.fact_monthly <- datasets/processed/google_trends/google_trends_monthly.parquet (305 rows)
 *
 * Key analytical guardrails:
 * - Each Google Trends CSV was exported separately and independently scaled
 *   (0-100 relative to its own peak). Never compare raw interest_index values
 *   across keywords as absolute popularity or sum them in Power BI.
 * - December 2026 (2026-12-01) is incomplete as of pinned export_date 2026-12-20;
 *   mom_pct_change and yoy_pct_change are NULL for partial months.
 * - Retrospective extrema (series_min, series_max, peak_date,
 *   peak_interest_index, peak_is_partial_month) live strictly in gt.keywords
 *   and must NOT be used as historical model features.
 * - Running Shoes and Sports Shoes peak (100) in partial month 2026-12, which
 *   may influence retrospective normalization of earlier months.
 *
 * Encoding note:
 * - All string columns verified 100% ASCII-only. normalization_warning uses
 *   NVARCHAR(400) (measured max 283 ASCII chars) for headroom & safety.
 * - Safely rerunnable: existence checks only; no DROP/DELETE/TRUNCATE.
 * ============================================================================ */

SET NOCOUNT ON;
GO

IF SCHEMA_ID(N'gt') IS NULL
    EXEC(N'CREATE SCHEMA gt AUTHORIZATION dbo;');
GO

/* ----------------------------------------------------------------------------
 * gt.keywords — Keyword dimension / metadata (grain: keyword_slug, 5 rows)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'gt.keywords', N'U') IS NULL
BEGIN
    CREATE TABLE gt.keywords
    (
        keyword                      VARCHAR(32)   NOT NULL,
        keyword_slug                 VARCHAR(32)   NOT NULL,
        source_file                  VARCHAR(64)   NOT NULL,
        is_independently_normalized  BIT           NOT NULL,
        export_date                  DATE          NOT NULL,
        first_date                   DATE          NOT NULL,
        last_date                    DATE          NOT NULL,
        total_months                 SMALLINT      NOT NULL,
        complete_months              SMALLINT      NOT NULL,
        series_min                   SMALLINT      NOT NULL,
        series_max                   SMALLINT      NOT NULL,
        peak_date                    DATE          NOT NULL,
        peak_interest_index          SMALLINT      NOT NULL,
        peak_is_partial_month        BIT           NOT NULL,
        normalization_warning        NVARCHAR(400) NOT NULL,

        CONSTRAINT PK_gt_keywords
            PRIMARY KEY CLUSTERED (keyword_slug),
        CONSTRAINT UQ_gt_keywords_keyword
            UNIQUE (keyword),
        CONSTRAINT CK_gt_keywords_date_order
            CHECK (first_date <= last_date AND peak_date BETWEEN first_date AND last_date),
        CONSTRAINT CK_gt_keywords_month_counts
            CHECK (total_months >= 0 AND complete_months >= 0 AND complete_months <= total_months),
        CONSTRAINT CK_gt_keywords_index_bounds
            CHECK (
                series_min BETWEEN 0 AND 100
                AND series_max BETWEEN 0 AND 100
                AND series_min <= series_max
                AND peak_interest_index BETWEEN 0 AND 100
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * gt.fact_monthly — Monthly search-interest fact (grain: date, keyword_slug; 305 rows)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'gt.fact_monthly', N'U') IS NULL
BEGIN
    CREATE TABLE gt.fact_monthly
    (
        [date]                       DATE         NOT NULL,
        year_month                   CHAR(7)      NOT NULL,
        [year]                       SMALLINT     NOT NULL,
        [month]                      TINYINT      NOT NULL,
        keyword                      VARCHAR(32)  NOT NULL,
        keyword_slug                 VARCHAR(32)  NOT NULL,
        interest_index               SMALLINT     NOT NULL,
        is_partial_month             BIT          NOT NULL,
        is_independently_normalized  BIT          NOT NULL,
        mom_pct_change               FLOAT        NULL,
        yoy_pct_change               FLOAT        NULL,
        source_file                  VARCHAR(64)  NOT NULL,

        CONSTRAINT PK_gt_fact_monthly
            PRIMARY KEY CLUSTERED ([date], keyword_slug),
        CONSTRAINT FK_gt_fact_monthly_dim_date
            FOREIGN KEY ([date]) REFERENCES shared.dim_date (full_date),
        CONSTRAINT FK_gt_fact_monthly_keywords
            FOREIGN KEY (keyword_slug) REFERENCES gt.keywords (keyword_slug),
        CONSTRAINT CK_gt_fact_monthly_interest_index
            CHECK (interest_index BETWEEN 0 AND 100),
        CONSTRAINT CK_gt_fact_monthly_month
            CHECK ([month] BETWEEN 1 AND 12),
        CONSTRAINT CK_gt_fact_monthly_year_month_format
            CHECK (
                year_month LIKE '[0-9][0-9][0-9][0-9]-0[1-9]'
                OR year_month LIKE '[0-9][0-9][0-9][0-9]-1[0-2]'
            ),
        CONSTRAINT CK_gt_fact_monthly_partial_no_pct_change
            CHECK (
                is_partial_month = 0
                OR (mom_pct_change IS NULL AND yoy_pct_change IS NULL)
            )
    );
END;
GO
