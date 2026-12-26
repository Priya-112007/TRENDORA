/* ============================================================================
 * TRENDORA_DW — 06_create_bi_views.sql (Phase 9D)
 * Target DBMS : Microsoft SQL Server 2025 (compat level 170)
 * Database    : TRENDORA_DW
 * Schema      : bi
 * Design Ref  : reports/phase_9b_bi_architecture_design.md (v1.2, approved)
 * Index Ref   : reports/phase_9c_sql_index_strategy.md (0 extra NCIs created)
 *
 * Purpose:
 *   Implement the exact 14 approved, idempotent BI presentation views for
 *   Power BI Desktop (Import mode). Excludes raw review text (2.19 GiB LOB),
 *   weekly item snapshots, raw event/state-history rows, and operational
 *   meta.etl_batch_ledger records.
 *
 * Safety & Analytical Guardrails:
 * - Zero modifications to base tables, PKs, FKs, constraints, or data.
 * - Zero additional nonclustered indexes created (per Phase 9C decision).
 * - Zero fact-to-fact joins or cross-dataset entity joins.
 * - Google Trends keywords remain independently normalized in separate
 *   columns in bi.vw_cross_dataset_monthly (never averaged/summed).
 * - RetailRocket weekday labels use deterministic ISO mapping (not DATENAME).
 * - RetailRocket historical event-time category is kept separate from
 *   descriptive latest catalog category metadata.
 * - Amazon review ratings include exact weighted numerator rating_sum;
 *   is_partial_month and is_partial_year are exposed separately.
 * ============================================================================ */

SET NOCOUNT ON;
GO

IF SCHEMA_ID(N'bi') IS NULL
    EXEC(N'CREATE SCHEMA bi AUTHORIZATION dbo;');
GO

/* ----------------------------------------------------------------------------
 * 1. bi.vw_dim_date_gt — Continuous daily Google Trends Date Table (1,857 rows)
 *    Covers 2021-12-01 through 2026-12-31 (completes Dec 2026 for DAX time
 *    intelligence; flags all 31 days of incomplete 2026-12).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_dim_date_gt
AS
SELECT
    full_date,
    date_key,
    year_month,
    DATEFROMPARTS(year_num, month_num, 1) AS month_start_date,
    year_num,
    quarter_num,
    month_num,
    month_name,
    day_of_month,
    is_month_start,
    CAST(CASE WHEN year_month = '2026-12' THEN 1 ELSE 0 END AS BIT) AS is_partial_month
FROM shared.dim_date
WHERE full_date BETWEEN '2021-12-01' AND '2026-12-31';
GO

/* ----------------------------------------------------------------------------
 * 2. bi.vw_dim_date_rr — RetailRocket daily Date Table (139 rows)
 *    Uses deterministic ISO-weekday mapping (1=Monday .. 7=Sunday).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_dim_date_rr
AS
SELECT
    full_date,
    date_key,
    year_month,
    year_num,
    month_num,
    month_name,
    day_of_month,
    day_of_week_iso,
    CAST(
        CASE day_of_week_iso
            WHEN 1 THEN 'Monday'
            WHEN 2 THEN 'Tuesday'
            WHEN 3 THEN 'Wednesday'
            WHEN 4 THEN 'Thursday'
            WHEN 5 THEN 'Friday'
            WHEN 6 THEN 'Saturday'
            WHEN 7 THEN 'Sunday'
        END AS VARCHAR(9)
    ) AS day_name,
    CAST(CASE WHEN day_of_week_iso IN (6, 7) THEN 1 ELSE 0 END AS BIT) AS is_weekend
FROM shared.dim_date
WHERE in_retailrocket_window = 1;
GO

/* ----------------------------------------------------------------------------
 * 3. bi.vw_dim_date_amz — Amazon Reviews daily Date Table (985 rows)
 *    Separates partial month (2023-09) from partial year (2023).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_dim_date_amz
AS
SELECT
    full_date,
    date_key,
    year_month,
    DATEFROMPARTS(year_num, month_num, 1) AS month_start_date,
    year_num,
    quarter_num,
    month_num,
    month_name,
    day_of_month,
    day_of_week_iso,
    CAST(CASE WHEN year_month = '2023-09' THEN 1 ELSE 0 END AS BIT) AS is_partial_month,
    CAST(CASE WHEN year_num = 2023 THEN 1 ELSE 0 END AS BIT) AS is_partial_year
FROM shared.dim_date
WHERE in_amazon_window = 1;
GO

/* ----------------------------------------------------------------------------
 * 4. bi.vw_gt_keywords — Keyword dimension & normalization warnings (5 rows)
 *    Grain: keyword_slug (matches physical FK from gt.fact_monthly).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_gt_keywords
AS
SELECT
    keyword_slug,
    keyword,
    source_file,
    is_independently_normalized,
    export_date,
    first_date,
    last_date,
    total_months,
    complete_months,
    series_min,
    series_max,
    peak_date,
    peak_interest_index,
    peak_is_partial_month,
    normalization_warning
FROM gt.keywords;
GO

/* ----------------------------------------------------------------------------
 * 5. bi.vw_gt_monthly — Google Trends monthly fact (305 rows)
 *    Grain: ([date], keyword_slug). Partial 2026-12 retains NULL MoM/YoY.
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_gt_monthly
AS
SELECT
    [date],
    year_month,
    [year],
    [month],
    keyword_slug,
    keyword,
    interest_index,
    is_partial_month,
    is_independently_normalized,
    mom_pct_change,
    yoy_pct_change
FROM gt.fact_monthly;
GO

/* ----------------------------------------------------------------------------
 * 6. bi.vw_rr_dim_category — RetailRocket category hierarchy (1,670 rows)
 *    Includes reserved Unknown category (-1). Never invents category names.
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_rr_dim_category
AS
SELECT
    categoryid,
    parentid,
    root_categoryid,
    depth,
    level_0,
    level_1,
    level_2,
    level_3,
    level_4,
    level_5,
    path_str,
    is_unknown,
    CAST(
        CASE WHEN is_unknown = 1 THEN 'Unknown' ELSE CONCAT('Cat ', categoryid) END
        AS VARCHAR(32)
    ) AS category_label
FROM rr.dim_category;
GO

/* ----------------------------------------------------------------------------
 * 7. bi.vw_rr_daily_funnel — Daily events + sequential history (139 rows)
 *    Grain: event_date. Distinct tx sums to 17,674 across days vs. 17,672
 *    global (2 orders span UTC midnight: 14083, 14550).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_rr_daily_funnel
AS
SELECT
    event_date,
    view_count,
    addtocart_count,
    transaction_event_count,
    distinct_transaction_count,
    agg_ratio_cart_to_view,
    agg_ratio_tx_event_to_view,
    carts_with_prior_view,
    tx_events_with_prior_view,
    tx_events_with_prior_cart,
    tx_events_with_prior_view_and_cart
FROM rr.fact_daily_sequential;
GO

/* ----------------------------------------------------------------------------
 * 8. bi.vw_rr_daily_category_funnel — Event-time category pivot (90,973 rows)
 *    Grain: (event_date, categoryid_at_event, category_status).
 *    Uses strict backward as-of category attribution (zero future leakage).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_rr_daily_category_funnel
AS
SELECT
    e.event_date,
    h.categoryid_at_event,
    h.category_status,
    CAST(SUM(CASE WHEN e.[event] = 'view' THEN 1 ELSE 0 END) AS INT) AS view_count,
    CAST(SUM(CASE WHEN e.[event] = 'addtocart' THEN 1 ELSE 0 END) AS INT) AS addtocart_count,
    CAST(SUM(CASE WHEN e.[event] = 'transaction' THEN 1 ELSE 0 END) AS INT) AS transaction_event_count,
    CAST(COUNT(*) AS INT) AS total_event_count
FROM rr.fact_events e
INNER JOIN rr.fact_event_state_history h
    ON e.event_id = h.event_id
GROUP BY
    e.event_date,
    h.categoryid_at_event,
    h.category_status;
GO

/* ----------------------------------------------------------------------------
 * 9. bi.vw_rr_item_funnel — Item-level funnel + descriptive latest state
 *    Grain: itemid (235,061 event items). latest_* columns are descriptive
 *    catalog state ONLY — NOT historical event-time state.
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_rr_item_funnel
AS
SELECT
    f.itemid,
    f.view_count,
    f.addtocart_count,
    f.transaction_event_count,
    f.distinct_transaction_count,
    f.unique_visitors_total,
    f.unique_view_visitors,
    f.repeat_view_pairs,
    f.has_view,
    f.has_addtocart,
    f.has_transaction,
    f.agg_ratio_cart_to_view,
    f.agg_ratio_tx_event_to_view,
    f.carts_with_prior_view,
    f.tx_events_with_prior_view,
    f.tx_events_with_prior_cart,
    f.tx_events_with_prior_view_and_cart,
    i.latest_categoryid,
    i.latest_available,
    i.category_changed_flag,
    i.available_changed_flag,
    i.in_item_properties
FROM rr.fact_item_funnel f
INNER JOIN rr.dim_item i
    ON f.itemid = i.itemid;
GO

/* ----------------------------------------------------------------------------
 * 10. bi.vw_amz_dim_subcategory — Shared strict Shoes subcategory dim (48 rows)
 *     Enables single-direction slicing across monthly & product views.
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_amz_dim_subcategory
AS
SELECT DISTINCT
    footwear_subcategory,
    CAST(
        CASE
            WHEN footwear_subcategory = 'athletic > running > track & field & cross country'
                THEN 1
            ELSE 0
        END AS BIT
    ) AS is_track_field_spike_branch
FROM amz.footwear_metadata;
GO

/* ----------------------------------------------------------------------------
 * 11. bi.vw_amz_reviewed_products — Reviewed-only products (362,434 rows)
 *     Excludes 1,327,246 catalog SKUs with no 2021-2023 reviews.
 *     price is 92.02% NULL (excluded from headline KPIs).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_amz_reviewed_products
AS
SELECT
    m.parent_asin,
    m.title,
    m.store,
    m.main_category,
    m.footwear_subcategory,
    m.average_rating AS catalog_average_rating,
    m.rating_number AS catalog_rating_number,
    m.price,
    m.price_is_zero,
    m.price_was_placeholder,
    m.is_nike,
    m.is_adidas,
    m.is_running,
    m.is_sneaker,
    m.is_sports_athletic,
    p.review_count,
    p.average_rating AS review_average_rating,
    p.rating_1_count,
    p.rating_2_count,
    p.rating_3_count,
    p.rating_4_count,
    p.rating_5_count,
    p.verified_purchase_count,
    p.helpful_vote_total,
    p.first_review_date,
    p.last_review_date
FROM amz.footwear_metadata m
INNER JOIN amz.fact_product_summary p
    ON m.parent_asin = p.parent_asin;
GO

/* ----------------------------------------------------------------------------
 * 12. bi.vw_amz_monthly_subcategory — Additive monthly subcategory (1,546 rows)
 *     Grain: (review_month_start, footwear_subcategory).
 *     Exposes exact rating_sum numerator for weighted average rating in DAX.
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_amz_monthly_subcategory
AS
SELECT
    DATEFROMPARTS(a.review_year, CAST(RIGHT(a.review_month, 2) AS INT), 1) AS review_month_start,
    a.review_month,
    a.review_year,
    m.footwear_subcategory,
    CAST(COUNT(*) AS INT) AS review_count,
    CAST(SUM(CAST(a.rating AS DECIMAL(18,1))) AS DECIMAL(18,1)) AS rating_sum,
    CAST(SUM(CASE WHEN a.rating = 1.0 THEN 1 ELSE 0 END) AS INT) AS rating_1_count,
    CAST(SUM(CASE WHEN a.rating = 2.0 THEN 1 ELSE 0 END) AS INT) AS rating_2_count,
    CAST(SUM(CASE WHEN a.rating = 3.0 THEN 1 ELSE 0 END) AS INT) AS rating_3_count,
    CAST(SUM(CASE WHEN a.rating = 4.0 THEN 1 ELSE 0 END) AS INT) AS rating_4_count,
    CAST(SUM(CASE WHEN a.rating = 5.0 THEN 1 ELSE 0 END) AS INT) AS rating_5_count,
    CAST(SUM(CASE WHEN a.verified_purchase = 1 THEN 1 ELSE 0 END) AS INT) AS verified_purchase_count,
    CAST(SUM(CAST(a.helpful_vote AS BIGINT)) AS BIGINT) AS helpful_vote_total,
    CAST(SUM(CASE WHEN a.is_negative_helpful_vote = 1 THEN 1 ELSE 0 END) AS INT) AS negative_helpful_vote_count,
    CAST(SUM(CASE WHEN a.has_review_text = 0 THEN 1 ELSE 0 END) AS INT) AS empty_text_count,
    CAST(SUM(CASE WHEN a.has_images = 1 THEN 1 ELSE 0 END) AS INT) AS has_images_count,
    CAST(CASE WHEN a.review_month = '2023-09' THEN 1 ELSE 0 END AS BIT) AS is_partial_month,
    CAST(CASE WHEN a.review_year = 2023 THEN 1 ELSE 0 END AS BIT) AS is_partial_year
FROM amz.fact_reviews_analytics a
INNER JOIN amz.footwear_metadata m
    ON a.parent_asin = m.parent_asin
GROUP BY
    DATEFROMPARTS(a.review_year, CAST(RIGHT(a.review_month, 2) AS INT), 1),
    a.review_month,
    a.review_year,
    m.footwear_subcategory;
GO

/* ----------------------------------------------------------------------------
 * 13. bi.vw_amz_monthly_trends — Amazon monthly headline trends (33 rows)
 *     Exposes physical review_month_start DATE for Power BI relationship.
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_amz_monthly_trends
AS
SELECT
    DATEFROMPARTS(review_year, CAST(RIGHT(review_month, 2) AS INT), 1) AS review_month_start,
    review_month,
    review_year,
    review_count,
    distinct_product_count,
    average_rating,
    verified_purchase_count,
    helpful_vote_total,
    empty_text_count,
    is_partial_month,
    is_partial_year
FROM amz.fact_monthly_trends;
GO

/* ----------------------------------------------------------------------------
 * 14. bi.vw_cross_dataset_monthly — Descriptive GT + AMZ alignment (72 rows)
 *     Grain: month_start (2021-01-01 through 2026-12-01).
 *     GT keywords remain in SEPARATE columns (never averaged or summed).
 *     RetailRocket 2015 is intentionally EXCLUDED (6-year gap).
 * ---------------------------------------------------------------------------- */
CREATE OR ALTER VIEW bi.vw_cross_dataset_monthly
AS
WITH gt_pivoted AS (
    SELECT
        [date] AS month_start,
        MAX(CASE WHEN keyword_slug = 'adidas_shoes'  THEN interest_index END) AS gt_adidas_shoes_index,
        MAX(CASE WHEN keyword_slug = 'nike_shoes'    THEN interest_index END) AS gt_nike_shoes_index,
        MAX(CASE WHEN keyword_slug = 'running_shoes' THEN interest_index END) AS gt_running_shoes_index,
        MAX(CASE WHEN keyword_slug = 'sneakers'      THEN interest_index END) AS gt_sneakers_index,
        MAX(CASE WHEN keyword_slug = 'sports_shoes'  THEN interest_index END) AS gt_sports_shoes_index,
        CAST(MAX(CASE WHEN is_partial_month = 1 THEN 1 ELSE 0 END) AS BIT) AS gt_is_partial_month
    FROM gt.fact_monthly
    GROUP BY [date]
)
SELECT
    d.full_date AS month_start,
    d.year_month,
    d.year_num,
    d.month_num,
    g.gt_adidas_shoes_index,
    g.gt_nike_shoes_index,
    g.gt_running_shoes_index,
    g.gt_sneakers_index,
    g.gt_sports_shoes_index,
    g.gt_is_partial_month,
    a.review_count AS amz_review_count,
    a.distinct_product_count AS amz_distinct_product_count,
    a.average_rating AS amz_average_rating,
    a.is_partial_month AS amz_is_partial_month,
    a.is_partial_year AS amz_is_partial_year,
    CAST(
        CASE WHEN g.month_start IS NOT NULL AND a.review_month IS NOT NULL THEN 1 ELSE 0 END
        AS BIT
    ) AS is_overlap_month,
    CAST(
        CASE
            WHEN g.month_start IS NOT NULL
                 AND a.review_month IS NOT NULL
                 AND g.gt_is_partial_month = 0
                 AND a.is_partial_month = 0
                THEN 1
            ELSE 0
        END AS BIT
    ) AS is_complete_overlap_month
FROM shared.dim_date d
LEFT JOIN gt_pivoted g
    ON d.full_date = g.month_start
LEFT JOIN amz.fact_monthly_trends a
    ON d.year_month = a.review_month
WHERE d.is_month_start = 1
  AND d.full_date BETWEEN '2021-01-01' AND '2026-12-01';
GO
