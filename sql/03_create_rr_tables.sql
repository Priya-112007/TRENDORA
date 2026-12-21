/* ============================================================================
 * TRENDORA_DW — 03_create_rr_tables.sql
 * Target DBMS : Microsoft SQL Server 2025 (compat level 170)
 * Database    : TRENDORA_DW
 * Schema      : rr (RetailRocket historical e-commerce dataset, May-Sep 2015)
 * Purpose     : Create all 9 core RetailRocket tables matching verified Parquet
 *               schemas exactly (no data loaded; no extra NCIs).
 *
 * Source Parquet mapping (all names match Parquet filenames verbatim):
 * - rr.dim_category               (1,670 rows)
 * - rr.dim_item                   (466,868 rows)
 * - rr.item_category_snapshots    (788,214 rows)
 * - rr.item_available_snapshots   (1,503,639 rows)
 * - rr.fact_events                (2,755,641 rows)
 * - rr.fact_event_state_history   (2,755,641 rows)
 * - rr.fact_daily_funnel          (417 rows)
 * - rr.fact_daily_sequential      (139 rows)
 * - rr.fact_item_funnel           (235,061 rows)
 *
 * Key referential integrity & analytical caveats:
 * - NO hard FK on rr.dim_item.latest_categoryid or
 *   rr.item_category_snapshots.categoryid because 30 catalog-only category IDs
 *   from item_properties are absent from category_tree.csv (no synthetic rows
 *   invented).
 * - Hard FK IS enforced on rr.fact_event_state_history.categoryid_at_event
 *   (verified 0 missing values; reserved -1 maps to Unknown row in dim_category).
 * - rr.dim_category.depth uses SMALLINT (NOT TINYINT) because Unknown uses -1.
 * - NO fact-to-fact relationships except the strict 1:1 extension table
 *   rr.fact_event_state_history -> rr.fact_events on PK event_id (keeps snapshot
 *   metadata off fact_events while guaranteeing 1:1 event integrity).
 * - In rr.fact_daily_sequential, sequential counts are DAILY counts of events
 *   on event_date whose prior matching event was evaluated globally across the
 *   full 138-day deduplicated history (NOT global totals repeated per date).
 * - Distinct transactions: 17,672 globally vs 17,674 summed across days
 *   (transactionid 14083 and 14550 span UTC midnight).
 * - Missing weekly snapshot 2015-06-21 is intentionally preserved (not invented).
 * - Anonymized 2015 data only: do not combine with Google Trends (2021-2026) or
 *   Amazon Reviews. No prices, revenue, GMV, brands, or category names exist.
 *
 * Encoding note:
 * - All string columns verified 100% ASCII-only (VARCHAR safe under
 *   SQL_Latin1_General_CP1_CI_AS).
 * - Safely rerunnable: existence checks only; no DROP/DELETE/TRUNCATE.
 * ============================================================================ */

SET NOCOUNT ON;
GO

IF SCHEMA_ID(N'rr') IS NULL
    EXEC(N'CREATE SCHEMA rr AUTHORIZATION dbo;');
GO

/* ----------------------------------------------------------------------------
 * rr.dim_category — Flattened numeric hierarchy + reserved Unknown (-1)
 * Grain: categoryid (1,670 rows: 1,669 real + 1 Unknown)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.dim_category', N'U') IS NULL
BEGIN
    CREATE TABLE rr.dim_category
    (
        categoryid       INT          NOT NULL,
        parentid         INT          NULL,
        root_categoryid  INT          NOT NULL,
        depth            SMALLINT     NOT NULL, -- SMALLINT: SQL Server TINYINT cannot store -1
        level_0          INT          NULL,
        level_1          INT          NULL,
        level_2          INT          NULL,
        level_3          INT          NULL,
        level_4          INT          NULL,
        level_5          INT          NULL,
        path_str         VARCHAR(64)  NOT NULL, -- measured max 37 ASCII chars
        is_unknown       BIT          NOT NULL,

        CONSTRAINT PK_rr_dim_category
            PRIMARY KEY CLUSTERED (categoryid),
        CONSTRAINT FK_rr_dim_category_parent
            FOREIGN KEY (parentid) REFERENCES rr.dim_category (categoryid),
        CONSTRAINT CK_rr_dim_category_depth
            CHECK (depth BETWEEN -1 AND 5),
        CONSTRAINT CK_rr_dim_category_unknown_consistency
            CHECK (
                (is_unknown = 1 AND categoryid = -1 AND depth = -1 AND parentid IS NULL)
                OR (is_unknown = 0 AND categoryid <> -1 AND depth BETWEEN 0 AND 5)
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.dim_item — Item catalog dimension (descriptive LATEST snapshot ONLY)
 * Grain: itemid (466,868 rows: events UNION item_properties)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.dim_item', N'U') IS NULL
BEGIN
    CREATE TABLE rr.dim_item
    (
        itemid                        BIGINT   NOT NULL,
        in_item_properties            BIT      NOT NULL,
        in_events                     BIT      NOT NULL,
        -- NO hard FK: 30 catalog-only category IDs do not exist in rr.dim_category.
        latest_categoryid             INT      NULL,
        latest_category_snapshot_ms   BIGINT   NULL,
        latest_available              TINYINT  NULL,
        latest_available_snapshot_ms  BIGINT   NULL,
        category_changed_flag         BIT      NOT NULL,
        available_changed_flag        BIT      NOT NULL,

        CONSTRAINT PK_rr_dim_item
            PRIMARY KEY CLUSTERED (itemid),
        CONSTRAINT CK_rr_dim_item_latest_available
            CHECK (latest_available IS NULL OR latest_available IN (0, 1))
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.item_category_snapshots — Historical categoryid snapshots (18 Sundays)
 * Grain: (itemid, snapshot_timestamp_ms) (788,214 rows)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.item_category_snapshots', N'U') IS NULL
BEGIN
    CREATE TABLE rr.item_category_snapshots
    (
        itemid                 BIGINT             NOT NULL,
        snapshot_timestamp_ms  BIGINT             NOT NULL,
        snapshot_ts_utc        DATETIMEOFFSET(3)  NOT NULL,
        snapshot_date          DATE               NOT NULL,
        -- NO hard FK: 30 catalog-only category IDs do not exist in rr.dim_category.
        categoryid             INT                NOT NULL,

        CONSTRAINT PK_rr_item_category_snapshots
            PRIMARY KEY CLUSTERED (itemid, snapshot_timestamp_ms)
            WITH (DATA_COMPRESSION = PAGE),
        CONSTRAINT FK_rr_item_category_snapshots_item
            FOREIGN KEY (itemid) REFERENCES rr.dim_item (itemid)
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.item_available_snapshots — Historical availability snapshots (18 Sundays)
 * Grain: (itemid, snapshot_timestamp_ms) (1,503,639 rows)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.item_available_snapshots', N'U') IS NULL
BEGIN
    CREATE TABLE rr.item_available_snapshots
    (
        itemid                 BIGINT             NOT NULL,
        snapshot_timestamp_ms  BIGINT             NOT NULL,
        snapshot_ts_utc        DATETIMEOFFSET(3)  NOT NULL,
        snapshot_date          DATE               NOT NULL,
        available              TINYINT            NOT NULL,

        CONSTRAINT PK_rr_item_available_snapshots
            PRIMARY KEY CLUSTERED (itemid, snapshot_timestamp_ms)
            WITH (DATA_COMPRESSION = PAGE),
        CONSTRAINT FK_rr_item_available_snapshots_item
            FOREIGN KEY (itemid) REFERENCES rr.dim_item (itemid),
        CONSTRAINT CK_rr_item_available_snapshots_val
            CHECK (available IN (0, 1))
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.fact_events — Deduplicated behavioral event log (460 exact dups removed)
 * Grain: event_id (2,755,641 rows)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.fact_events', N'U') IS NULL
BEGIN
    CREATE TABLE rr.fact_events
    (
        event_id       INT                NOT NULL,
        timestamp_ms   BIGINT             NOT NULL,
        event_ts_utc   DATETIMEOFFSET(3)  NOT NULL,
        event_date     DATE               NOT NULL,
        visitorid      BIGINT             NOT NULL,
        itemid         BIGINT             NOT NULL,
        [event]        VARCHAR(16)        NOT NULL, -- measured max 11 ASCII chars
        transactionid  BIGINT             NULL,

        CONSTRAINT PK_rr_fact_events
            PRIMARY KEY CLUSTERED (event_id)
            WITH (DATA_COMPRESSION = PAGE),
        CONSTRAINT FK_rr_fact_events_dim_date
            FOREIGN KEY (event_date) REFERENCES shared.dim_date (full_date),
        CONSTRAINT FK_rr_fact_events_dim_item
            FOREIGN KEY (itemid) REFERENCES rr.dim_item (itemid),
        CONSTRAINT CK_rr_fact_events_event_type
            CHECK ([event] IN ('view', 'addtocart', 'transaction')),
        CONSTRAINT CK_rr_fact_events_txid_invariant
            CHECK (
                ([event] = 'transaction' AND transactionid IS NOT NULL)
                OR ([event] <> 'transaction' AND transactionid IS NULL)
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.fact_event_state_history — Strict backward as-of state at event time
 * Grain: event_id (2,755,641 rows; 1:1 vertical split of fact_events)
 * Zero future leakage; no silent forward-fill past 2015-09-13 03:00:00 UTC.
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.fact_event_state_history', N'U') IS NULL
BEGIN
    CREATE TABLE rr.fact_event_state_history
    (
        event_id                  INT          NOT NULL,
        itemid                    BIGINT       NOT NULL,
        event_timestamp_ms        BIGINT       NOT NULL,
        categoryid_at_event       INT          NOT NULL, -- 0 unmapped values; -1 = Unknown
        category_snapshot_ts_ms   BIGINT       NULL,
        category_status           VARCHAR(32)  NOT NULL, -- measured max 29 ASCII chars
        available_at_event        TINYINT      NULL,
        available_snapshot_ts_ms  BIGINT       NULL,
        available_status          VARCHAR(32)  NOT NULL, -- measured max 29 ASCII chars

        CONSTRAINT PK_rr_fact_event_state_history
            PRIMARY KEY CLUSTERED (event_id)
            WITH (DATA_COMPRESSION = PAGE),
        CONSTRAINT FK_rr_state_history_fact_events
            FOREIGN KEY (event_id) REFERENCES rr.fact_events (event_id),
        CONSTRAINT FK_rr_state_history_dim_item
            FOREIGN KEY (itemid) REFERENCES rr.dim_item (itemid),
        CONSTRAINT FK_rr_state_history_dim_category
            FOREIGN KEY (categoryid_at_event) REFERENCES rr.dim_category (categoryid),
        CONSTRAINT CK_rr_state_history_cat_status
            CHECK (category_status IN (
                'known_at_event_time',
                'unknown_before_first_snapshot',
                'after_last_snapshot',
                'unavailable_item_metadata'
            )),
        CONSTRAINT CK_rr_state_history_avail_status
            CHECK (available_status IN (
                'known_at_event_time',
                'unknown_before_first_snapshot',
                'after_last_snapshot',
                'unavailable_item_metadata'
            )),
        CONSTRAINT CK_rr_state_history_avail_val
            CHECK (available_at_event IS NULL OR available_at_event IN (0, 1)),
        CONSTRAINT CK_rr_state_history_no_cat_future_leak
            CHECK (
                (category_status = 'known_at_event_time'
                    AND category_snapshot_ts_ms IS NOT NULL
                    AND category_snapshot_ts_ms <= event_timestamp_ms)
                OR (category_status <> 'known_at_event_time'
                    AND category_snapshot_ts_ms IS NULL
                    AND categoryid_at_event = -1)
            ),
        CONSTRAINT CK_rr_state_history_no_avail_future_leak
            CHECK (
                (available_status = 'known_at_event_time'
                    AND available_snapshot_ts_ms IS NOT NULL
                    AND available_snapshot_ts_ms <= event_timestamp_ms
                    AND available_at_event IS NOT NULL)
                OR (available_status <> 'known_at_event_time'
                    AND available_snapshot_ts_ms IS NULL
                    AND available_at_event IS NULL)
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.fact_daily_funnel — Daily event-type aggregate (grain: event_date, event_type; 417 rows)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.fact_daily_funnel', N'U') IS NULL
BEGIN
    CREATE TABLE rr.fact_daily_funnel
    (
        event_date                  DATE         NOT NULL,
        event_type                  VARCHAR(16)  NOT NULL,
        event_count                 INT          NOT NULL,
        unique_visitors             INT          NOT NULL, -- non-additive across days
        unique_items                INT          NOT NULL, -- non-additive across days
        distinct_transaction_count  INT          NOT NULL, -- non-additive across days (sums to 17,674 vs 17,672 global)

        CONSTRAINT PK_rr_fact_daily_funnel
            PRIMARY KEY CLUSTERED (event_date, event_type),
        CONSTRAINT FK_rr_fact_daily_funnel_dim_date
            FOREIGN KEY (event_date) REFERENCES shared.dim_date (full_date),
        CONSTRAINT CK_rr_fact_daily_funnel_event_type
            CHECK (event_type IN ('view', 'addtocart', 'transaction')),
        CONSTRAINT CK_rr_fact_daily_funnel_nonneg
            CHECK (
                event_count >= 0
                AND unique_visitors >= 0
                AND unique_items >= 0
                AND distinct_transaction_count >= 0
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.fact_daily_sequential — Daily aggregate ratios vs sequential behavior counts
 * Grain: event_date (139 rows). Sequential counts are daily event counts whose
 * prior matching event was evaluated globally across the full 138-day history.
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.fact_daily_sequential', N'U') IS NULL
BEGIN
    CREATE TABLE rr.fact_daily_sequential
    (
        event_date                         DATE   NOT NULL,
        view_count                         INT    NOT NULL,
        addtocart_count                    INT    NOT NULL,
        transaction_event_count            INT    NOT NULL,
        distinct_transaction_count         INT    NOT NULL, -- non-additive across days
        agg_ratio_cart_to_view             FLOAT  NOT NULL, -- NOT a conversion probability
        agg_ratio_tx_event_to_view         FLOAT  NOT NULL, -- NOT a conversion probability
        carts_with_prior_view              INT    NOT NULL,
        tx_events_with_prior_view          INT    NOT NULL,
        tx_events_with_prior_cart          INT    NOT NULL,
        tx_events_with_prior_view_and_cart INT    NOT NULL,

        CONSTRAINT PK_rr_fact_daily_sequential
            PRIMARY KEY CLUSTERED (event_date),
        CONSTRAINT FK_rr_fact_daily_sequential_dim_date
            FOREIGN KEY (event_date) REFERENCES shared.dim_date (full_date),
        CONSTRAINT CK_rr_fact_daily_sequential_counts
            CHECK (
                view_count >= 0
                AND addtocart_count >= 0
                AND transaction_event_count >= 0
                AND distinct_transaction_count >= 0
                AND distinct_transaction_count <= transaction_event_count
                AND carts_with_prior_view <= addtocart_count
                AND tx_events_with_prior_view <= transaction_event_count
                AND tx_events_with_prior_cart <= transaction_event_count
                AND tx_events_with_prior_view_and_cart <= tx_events_with_prior_view
                AND tx_events_with_prior_view_and_cart <= tx_events_with_prior_cart
            )
    );
END;
GO

/* ----------------------------------------------------------------------------
 * rr.fact_item_funnel — Item-level interaction & sequential funnel summary
 * Grain: itemid (235,061 interacted items)
 * ---------------------------------------------------------------------------- */
IF OBJECT_ID(N'rr.fact_item_funnel', N'U') IS NULL
BEGIN
    CREATE TABLE rr.fact_item_funnel
    (
        itemid                             BIGINT  NOT NULL,
        view_count                         INT     NOT NULL,
        addtocart_count                    INT     NOT NULL,
        transaction_event_count            INT     NOT NULL,
        distinct_transaction_count         INT     NOT NULL,
        unique_visitors_total              INT     NOT NULL,
        unique_view_visitors               INT     NOT NULL,
        repeat_view_pairs                  INT     NOT NULL, -- sums to 306,548 deduped pairs
        has_view                           BIT     NOT NULL,
        has_addtocart                      BIT     NOT NULL,
        has_transaction                    BIT     NOT NULL,
        agg_ratio_cart_to_view             FLOAT   NULL,     -- NULL when view_count = 0
        agg_ratio_tx_event_to_view         FLOAT   NULL,     -- NULL when view_count = 0
        carts_with_prior_view              INT     NOT NULL,
        tx_events_with_prior_view          INT     NOT NULL,
        tx_events_with_prior_cart          INT     NOT NULL,
        tx_events_with_prior_view_and_cart INT     NOT NULL,

        CONSTRAINT PK_rr_fact_item_funnel
            PRIMARY KEY CLUSTERED (itemid),
        CONSTRAINT FK_rr_fact_item_funnel_dim_item
            FOREIGN KEY (itemid) REFERENCES rr.dim_item (itemid),
        CONSTRAINT CK_rr_fact_item_funnel_counts
            CHECK (
                view_count >= 0
                AND addtocart_count >= 0
                AND transaction_event_count >= 0
                AND distinct_transaction_count >= 0
                AND distinct_transaction_count <= transaction_event_count
                AND unique_visitors_total >= 0
                AND unique_view_visitors >= 0
                AND repeat_view_pairs >= 0
                AND carts_with_prior_view <= addtocart_count
                AND tx_events_with_prior_view <= transaction_event_count
                AND tx_events_with_prior_cart <= transaction_event_count
                AND tx_events_with_prior_view_and_cart <= tx_events_with_prior_view
                AND tx_events_with_prior_view_and_cart <= tx_events_with_prior_cart
            )
    );
END;
GO
