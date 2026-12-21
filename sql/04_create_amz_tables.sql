/* ============================================================================
 * TRENDORA_DW — 04_create_amz_tables.sql
 * Target DBMS : Microsoft SQL Server 2025 (compat level 170)
 * Database    : TRENDORA_DW
 * Schema      : amz (Amazon Reviews 2023 — Strict Shoes, 2021-01-01 to 2023-09-12)
 * Purpose     : Create all 5 core Amazon Reviews tables matching the approved
 *               architecture (no data loaded; no extra NCIs; optional 1NF
 *               amz.product_categories and amz.product_features deferred).
 *
 * Source Parquet mapping:
 * - amz.footwear_metadata       <- footwear_metadata.parquet                    (1,689,680 rows)
 * - amz.fact_reviews_analytics  <- footwear_reviews_analytics_2021_2023.parquet (3,962,125 rows)
 * - amz.footwear_reviews_text   <- footwear_reviews_text_2021_2023.parquet      (3,962,125 rows)
 * - amz.fact_monthly_trends     <- footwear_monthly_trends.parquet              (33 rows)
 * - amz.fact_product_summary    <- footwear_product_summary.parquet             (362,434 rows)
 *
 * Important conversion, encoding & analytical caveats:
 * 1. Decimal conversion validation (ETL phase): Parquet stores price and
 *    rating as double. Loading MUST assert zero overflow and zero unexpected
 *    rounding loss when converting price -> DECIMAL(10,2) and
 *    rating -> DECIMAL(2,1) (expected exact 1.0..5.0).
 * 2. List column handling: categories (1-6 ASCII items, max serialized JSON
 *    125 bytes) is stored as categories_json NVARCHAR(400) (JSON array with
 *    ensure_ascii=False). Parquet features list is deferred to optional
 *    amz.product_features (not part of the 16 core tables).
 * 3. Unicode widths (verified against 100% of rows):
 *    - footwear_metadata.title : max 1,633 UTF-16 units -> NVARCHAR(2000)
 *    - footwear_metadata.store : max   722 UTF-16 units -> NVARCHAR(800)
 *    - footwear_reviews_text.title : max 135 UTF-16 units / 200 UTF-8 B -> NVARCHAR(256)
 *    - footwear_reviews_text.text  : max 12,766 UTF-16 units / 12,803 UTF-8 B -> NVARCHAR(MAX)
 *    All other string columns verified 100% ASCII-only.
 * 4. LOB compression caveat: PAGE compression on amz.footwear_reviews_text
 *    compresses in-row columns/metadata, NOT off-row/LOB NVARCHAR(MAX) values.
 *    Benchmark a representative 100k-250k row sample before finalizing storage.
 * 5. Partial period semantics: In amz.fact_reviews_analytics, source
 *    is_partial_period flags ONLY September 2023 (2023-09; 1,369 rows) -- NOT
 *    full-year 2023. The future bi.vw_amz_reviews_analytics view will expose
 *    separate is_partial_month and is_partial_year columns.
 * 6. Price sparsity: 92.02% NULL in footwear_metadata; 1 row has price = 0.00
 *    (price_is_zero = 1); 994 placeholder strings normalized to NULL.
 * 7. Negative helpful vote: 1 review has helpful_vote = -1 (preserved verbatim
 *    and flagged is_negative_helpful_vote = 1).
 * 8. Empty review text: 14,889 empty/whitespace texts retained in BOTH
 *    analytics (has_review_text = 0) and text tables for 1:1 parity; future
 *    NLP must filter TRIM(text) <> '' or has_review_text = 1.
 * 9. Reviews != sales or total demand; heuristic brand/keyword flags are NOT
 *    verified brand ownership.
 *
 * Safely rerunnable: existence checks only; no DROP/DELETE/TRUNCATE.
 * ============================================================================ */

SET NOCOUNT ON;
GO

IF SCHEMA_ID(N'amz') IS NULL
    EXEC(N'CREATE SCHEMA amz AUTHORIZATION dbo;');
GO

/* ----------------------------------------------------------------------------
 * amz.footwear_metadata — Strict Shoes catalog dimension (incl. 2,496 track & field spikes)
 * Grain: parent_asin (1,689,680 rows)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'amz.footwear_metadata', N'U') IS NULL
BEGIN
    CREATE TABLE amz.footwear_metadata
    (
        parent_asin            CHAR(10)       NOT NULL,
        title                  NVARCHAR(2000) NULL,     -- Unicode; measured max 1,633 UTF-16 units
        store                  NVARCHAR(800)  NULL,     -- Unicode; measured max 722 UTF-16 units
        main_category          VARCHAR(64)    NULL,     -- ASCII-only; measured max 28 chars
        categories_json        NVARCHAR(400)  NOT NULL, -- derived JSON array; measured max 125 bytes
        footwear_subcategory   VARCHAR(64)    NOT NULL, -- ASCII-only; measured max 50 chars
        average_rating         FLOAT          NOT NULL,
        rating_number          INT            NOT NULL,
        price                  DECIMAL(10,2)  NULL,     -- validate no overflow/rounding from double on load
        price_is_zero          BIT            NOT NULL,
        price_was_placeholder  BIT            NOT NULL,
        is_nike                BIT            NOT NULL, -- heuristic flag (NOT verified brand ownership)
        is_adidas              BIT            NOT NULL, -- heuristic flag
        is_running             BIT            NOT NULL, -- heuristic flag
        is_sneaker             BIT            NOT NULL, -- heuristic flag
        is_sports_athletic     BIT            NOT NULL, -- heuristic flag

        CONSTRAINT PK_amz_footwear_metadata
            PRIMARY KEY CLUSTERED (parent_asin)
            WITH (DATA_COMPRESSION = PAGE),
        CONSTRAINT CK_amz_metadata_rating_bounds
            CHECK (average_rating BETWEEN 0.0 AND 5.0 AND rating_number >= 0),
        CONSTRAINT CK_amz_metadata_price_flags
            CHECK (
                (price_was_placeholder = 0 OR price IS NULL)
                AND (price_is_zero = 0 OR price = 0.00)
                AND (price IS NULL OR price >= 0.00)
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * amz.fact_reviews_analytics — Compact review-level fact (NO raw text or images)
 * Grain: review_id (3,962,125 rows; canonical full-record SHA-256 deduplicated)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'amz.fact_reviews_analytics', N'U') IS NULL
BEGIN
    CREATE TABLE amz.fact_reviews_analytics
    (
        review_id                 CHAR(32)      NOT NULL, -- 128-bit SHA-256 hex
        parent_asin               CHAR(10)      NOT NULL,
        asin                      CHAR(10)      NOT NULL,
        user_id                   VARCHAR(32)   NOT NULL,
        review_date               DATE          NOT NULL,
        review_year               SMALLINT      NOT NULL,
        review_month              CHAR(7)       NOT NULL,
        rating                    DECIMAL(2,1)  NOT NULL, -- validate exact 1.0..5.0 conversion on load
        helpful_vote              INT           NOT NULL, -- negative values preserved (1 row = -1)
        verified_purchase         BIT           NOT NULL,
        has_review_text           BIT           NOT NULL,
        has_images                BIT           NOT NULL,
        is_negative_helpful_vote  BIT           NOT NULL,
        -- Source flag covers partial month 2023-09 ONLY (NOT full-year 2023).
        is_partial_period         BIT           NOT NULL,

        CONSTRAINT PK_amz_fact_reviews_analytics
            PRIMARY KEY CLUSTERED (review_id)
            WITH (DATA_COMPRESSION = PAGE),
        CONSTRAINT FK_amz_reviews_analytics_metadata
            FOREIGN KEY (parent_asin) REFERENCES amz.footwear_metadata (parent_asin),
        CONSTRAINT FK_amz_reviews_analytics_dim_date
            FOREIGN KEY (review_date) REFERENCES shared.dim_date (full_date),
        CONSTRAINT CK_amz_reviews_analytics_rating
            CHECK (rating BETWEEN 1.0 AND 5.0),
        CONSTRAINT CK_amz_reviews_analytics_year
            CHECK (review_year BETWEEN 2021 AND 2023),
        CONSTRAINT CK_amz_reviews_analytics_month_format
            CHECK (
                review_month LIKE '[0-9][0-9][0-9][0-9]-0[1-9]'
                OR review_month LIKE '[0-9][0-9][0-9][0-9]-1[0-2]'
            ),
        CONSTRAINT CK_amz_reviews_analytics_neg_helpful_flag
            CHECK (
                (is_negative_helpful_vote = 1 AND helpful_vote < 0)
                OR (is_negative_helpful_vote = 0 AND helpful_vote >= 0)
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * amz.footwear_reviews_text — Raw title & review text (isolated from Power BI)
 * Grain: review_id (3,962,125 rows; exact 1:1 vertical split of analytics)
 * NOTE: PAGE compression benefits in-row columns/metadata only; off-row LOB
 * NVARCHAR(MAX) data requires benchmarking during ETL.
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'amz.footwear_reviews_text', N'U') IS NULL
BEGIN
    CREATE TABLE amz.footwear_reviews_text
    (
        review_id    CHAR(32)       NOT NULL,
        parent_asin  CHAR(10)       NOT NULL,
        review_date  DATE           NOT NULL,
        title        NVARCHAR(256)  NOT NULL, -- Unicode; max 135 UTF-16 units / 200 UTF-8 B
        [text]       NVARCHAR(MAX)  NOT NULL, -- Unicode; max 12,766 UTF-16 units / 12,803 UTF-8 B

        CONSTRAINT PK_amz_footwear_reviews_text
            PRIMARY KEY CLUSTERED (review_id)
            WITH (DATA_COMPRESSION = PAGE),
        CONSTRAINT FK_amz_reviews_text_analytics
            FOREIGN KEY (review_id) REFERENCES amz.fact_reviews_analytics (review_id),
        CONSTRAINT FK_amz_reviews_text_metadata
            FOREIGN KEY (parent_asin) REFERENCES amz.footwear_metadata (parent_asin)
    );
END;
GO

/* ----------------------------------------------------------------------------
 * amz.fact_monthly_trends — Monthly aggregate (grain: review_month, 33 rows)
 * Note: 2023-09 is partial month; all of 2023 is partial year.
 * Future bi.vw_amz_monthly_trends will expose review_month_start DATE for Power BI.
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'amz.fact_monthly_trends', N'U') IS NULL
BEGIN
    CREATE TABLE amz.fact_monthly_trends
    (
        review_month             CHAR(7)   NOT NULL,
        review_year              SMALLINT  NOT NULL,
        review_count             INT       NOT NULL,
        distinct_product_count   INT       NOT NULL,
        average_rating           FLOAT     NOT NULL,
        verified_purchase_count  INT       NOT NULL,
        helpful_vote_total       BIGINT    NOT NULL,
        empty_text_count         INT       NOT NULL,
        is_partial_month         BIT       NOT NULL, -- 1 iff review_month = '2023-09'
        is_partial_year          BIT       NOT NULL, -- 1 iff review_year = 2023

        CONSTRAINT PK_amz_fact_monthly_trends
            PRIMARY KEY CLUSTERED (review_month),
        CONSTRAINT CK_amz_monthly_trends_format
            CHECK (
                review_month LIKE '[0-9][0-9][0-9][0-9]-0[1-9]'
                OR review_month LIKE '[0-9][0-9][0-9][0-9]-1[0-2]'
            ),
        CONSTRAINT CK_amz_monthly_trends_counts
            CHECK (
                review_count >= 0
                AND distinct_product_count >= 0
                AND distinct_product_count <= review_count
                AND verified_purchase_count BETWEEN 0 AND review_count
                AND empty_text_count BETWEEN 0 AND review_count
                AND average_rating BETWEEN 1.0 AND 5.0
            ),
        CONSTRAINT CK_amz_monthly_trends_partial_consistency
            CHECK (is_partial_month = 0 OR is_partial_year = 1)
    );
END;
GO

/* ----------------------------------------------------------------------------
 * amz.fact_product_summary — Product-level feedback summary (grain: parent_asin; 362,434 rows)
 * Reviews are post-purchase feedback proxies -- NOT sales or total demand.
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'amz.fact_product_summary', N'U') IS NULL
BEGIN
    CREATE TABLE amz.fact_product_summary
    (
        parent_asin              CHAR(10)  NOT NULL,
        review_count             INT       NOT NULL,
        average_rating           FLOAT     NOT NULL,
        rating_1_count           INT       NOT NULL,
        rating_2_count           INT       NOT NULL,
        rating_3_count           INT       NOT NULL,
        rating_4_count           INT       NOT NULL,
        rating_5_count           INT       NOT NULL,
        verified_purchase_count  INT       NOT NULL,
        helpful_vote_total       BIGINT    NOT NULL,
        first_review_date        DATE      NOT NULL,
        last_review_date         DATE      NOT NULL,

        CONSTRAINT PK_amz_fact_product_summary
            PRIMARY KEY CLUSTERED (parent_asin),
        CONSTRAINT FK_amz_product_summary_metadata
            FOREIGN KEY (parent_asin) REFERENCES amz.footwear_metadata (parent_asin),
        CONSTRAINT CK_amz_product_summary_counts
            CHECK (
                review_count >= 0
                AND rating_1_count >= 0
                AND rating_2_count >= 0
                AND rating_3_count >= 0
                AND rating_4_count >= 0
                AND rating_5_count >= 0
                AND (rating_1_count + rating_2_count + rating_3_count + rating_4_count + rating_5_count) = review_count
                AND verified_purchase_count BETWEEN 0 AND review_count
                AND average_rating BETWEEN 1.0 AND 5.0
                AND first_review_date <= last_review_date
            )
    );
END;
GO
