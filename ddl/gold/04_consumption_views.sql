-- SPDX-License-Identifier: Apache-2.0
-- Copyright 2026 cat-pretrade-data-model contributors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- ============================================================================
-- File: 04_consumption_views.sql
-- Purpose: Gold layer - curated views for compliance, BI, and audit
-- Consumers: Power BI Direct Lake semantic model, Compliance analysts, Auditors
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. v_cat_order_reconstruction
-- The timeline of an equity order: its order events, the executions that name
-- it and the fulfillments that name it. Equity only (CAT IM Tech Specs
-- v4.1.0r15, Section 4): option and multi-leg orders are not in this view.
--
-- An order is its Order Key: orderKeyDate, CATReporterIMID, symbol, orderID.
-- An orderID alone does not identify an order.
--
-- Executions. A trade names the order on each side in its Trade Side Details
-- (Tables 49 and 51), by orderKeyDate and orderID. The order is under the
-- trade's CAT Reporter IMID unless the side gives an originatingIMID, which
-- "must be provided to support linkage to an event that was reported with a
-- different CATReporterIMID". A side that gives a firmDesignatedID names no
-- order and is not here. The price is that of the trade (MEOT) with the same
-- Trade Key, since a Trade Supplement (MEOTS) carries none. The quantity is
-- the side's own on a supplement, "the execution quantity associated with this
-- orderID", and the trade's on the trade, whose side details carry none.
--
-- Fulfillments are found the same way through their side details.
-- Allocations (MEPA, MEAA) carry no order key and are not in an order's
-- timeline.
--
-- lifecycle_sequence orders by eventTimestamp, then firmROEID so that the
-- order is the same on every read. It is not a CAT sequence.
-- Regulatory use: SEC Rule 613 lifecycle reconstruction.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_cat_order_reconstruction AS
WITH trades AS (
 SELECT trade_key_date, cat_reporter_imid, symbol, trade_id, price, quantity, cancel_flag
 FROM fact_equity_trade_events
 WHERE cat_event_code = 'MEOT'
),
timeline AS (
 SELECT
 o.order_key_date, o.cat_reporter_imid AS order_reporter_imid, o.symbol, o.cat_order_id,
 'ORDER' AS lifecycle_source,
 o.firm_roe_id, o.event_date, o.event_timestamp, o.cat_event_code, o.action_type, o.error_roe_id,
 o.cat_reporter_imid, o.event_type_sk, o.party_sk, o.instrument_sk, o.venue_sk, o.account_sk,
 o.side, o.order_type, o.time_in_force, o.quantity, o.leaves_quantity, o.price,
 CAST(NULL AS DECIMAL(38,18)) AS execution_price, CAST(NULL AS DECIMAL(38,18)) AS execution_quantity,
 CAST(NULL AS BOOLEAN) AS cancel_flag,
 o.parent_order_key_date, o.parent_order_id, o.destination, o.destination_type,
 o.dv2_source_hk
 FROM fact_equity_order_events o
 UNION ALL
 SELECT
 s.order_key_date, COALESCE(s.originating_imid, e.cat_reporter_imid), e.symbol, s.order_id,
 'TRADE',
 e.firm_roe_id, e.event_date, e.event_timestamp, e.cat_event_code, e.action_type, e.error_roe_id,
 e.cat_reporter_imid, e.event_type_sk, e.party_sk, e.instrument_sk, e.venue_sk, e.account_sk,
 s.side, CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS DECIMAL(38,18)), CAST(NULL AS DECIMAL(38,18)), CAST(NULL AS DECIMAL(38,18)),
 t.price, COALESCE(s.quantity, t.quantity),
 t.cancel_flag,
 CAST(NULL AS TIMESTAMP), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING),
 e.dv2_source_hk
 FROM fact_equity_trade_sides s
 JOIN fact_equity_trade_events e
 ON s.equity_trade_event_sk = e.equity_trade_event_sk
 LEFT JOIN trades t
 ON t.trade_key_date = e.trade_key_date AND t.cat_reporter_imid = e.cat_reporter_imid
 AND t.symbol = e.symbol AND t.trade_id = e.trade_id
 WHERE s.order_id IS NOT NULL
 UNION ALL
 SELECT
 s.order_key_date, COALESCE(s.originating_imid, e.cat_reporter_imid), e.symbol, s.order_id,
 'FULFILLMENT',
 e.firm_roe_id, e.event_date, e.event_timestamp, e.cat_event_code, e.action_type, e.error_roe_id,
 e.cat_reporter_imid, e.event_type_sk, e.party_sk, e.instrument_sk, e.venue_sk, e.account_sk,
 s.side, CAST(NULL AS STRING), CAST(NULL AS STRING), COALESCE(s.quantity, e.quantity), CAST(NULL AS DECIMAL(38,18)), e.price,
 CAST(NULL AS DECIMAL(38,18)), CAST(NULL AS DECIMAL(38,18)),
 e.cancel_flag,
 CAST(NULL AS TIMESTAMP), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING),
 e.dv2_source_hk
 FROM fact_equity_fulfillment_sides s
 JOIN fact_equity_fulfillment_events e
 ON s.equity_fulfillment_event_sk = e.equity_fulfillment_event_sk
 WHERE s.order_id IS NOT NULL
)
SELECT
 f.order_key_date,
 f.order_reporter_imid,
 f.symbol,
 f.cat_order_id,
 f.lifecycle_source,
 f.firm_roe_id,
 f.event_date,
 f.event_timestamp,
 f.cat_event_code,
 et.event_name,
 et.event_phase,
 et.submission_file_type,
 f.action_type,
 f.error_roe_id,
 p.party_id_bk AS reporting_firm_id,
 f.cat_reporter_imid AS reporting_firm_imid,
 i.isin,
 i.cusip,
 i.asset_class,
 v.mic AS venue_mic,
 v.venue_name,
 a.account_id_bk,
 a.account_type,
 f.side,
 f.order_type,
 f.time_in_force,
 f.quantity,
 f.leaves_quantity,
 f.price,
 f.execution_price,
 f.execution_quantity,
 f.cancel_flag,
 f.parent_order_key_date,
 f.parent_order_id,
 f.destination,
 f.destination_type,
 f.dv2_source_hk,
 ROW_NUMBER() OVER (
 PARTITION BY f.order_key_date, f.order_reporter_imid, f.symbol, f.cat_order_id
 ORDER BY f.event_timestamp, f.firm_roe_id
) AS lifecycle_sequence,
 LAG(f.cat_event_code) OVER (
 PARTITION BY f.order_key_date, f.order_reporter_imid, f.symbol, f.cat_order_id
 ORDER BY f.event_timestamp, f.firm_roe_id
) AS prior_event_code,
 LEAD(f.cat_event_code) OVER (
 PARTITION BY f.order_key_date, f.order_reporter_imid, f.symbol, f.cat_order_id
 ORDER BY f.event_timestamp, f.firm_roe_id
) AS next_event_code
FROM timeline f
JOIN dim_event_type et
 ON f.event_type_sk = et.dim_event_type_sk
JOIN dim_party p
 ON f.party_sk = p.dim_party_sk
LEFT JOIN dim_instrument i
 ON f.instrument_sk = i.dim_instrument_sk
LEFT JOIN dim_venue v
 ON f.venue_sk = v.dim_venue_sk
LEFT JOIN dim_account a
 ON f.account_sk = a.dim_account_sk;

-- ----------------------------------------------------------------------------
-- 2. v_cat_daily_submission_status
-- Daily dashboard: per firm, per file type - submitted, accepted, rejected,
-- open errors, deadline status. Drives regulatory ops dashboard.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_cat_daily_submission_status AS
WITH batches AS (
 SELECT
 event_date,
 cat_reporter_imid,
 submission_file_type,
 COUNT(*) AS batch_count,
 SUM(record_count) AS total_records,
 SUM(records_accepted) AS total_accepted,
 SUM(records_rejected) AS total_rejected,
 SUM(records_repaired) AS total_repaired,
 MIN(submission_timestamp) AS first_submission_ts,
 MAX(submission_timestamp) AS last_submission_ts,
 MIN(submission_deadline) AS submission_deadline,
 MAX(CASE WHEN is_late_submission THEN 1 ELSE 0 END) AS any_late_flag,
 COUNT(DISTINCT CASE WHEN ack_status='ACCEPTED' THEN batch_id END) AS accepted_batches,
 COUNT(DISTINCT CASE WHEN ack_status='REJECTED' THEN batch_id END) AS rejected_batches,
 COUNT(DISTINCT CASE WHEN ack_status IN ('PENDING','PROCESSING') THEN batch_id END) AS pending_batches
 FROM cat_submission_batch
 GROUP BY event_date, cat_reporter_imid, submission_file_type
),
errors AS (
 SELECT
 event_date,
 firm_roe_id,
 cat_event_code,
 COUNT(*) AS open_error_count,
 SUM(CASE WHEN resolution_status='OPEN' THEN 1 ELSE 0 END) AS unresolved_count,
 SUM(CASE WHEN days_to_deadline < 0 THEN 1 ELSE 0 END) AS overdue_count,
 MIN(t_plus_3_deadline) AS earliest_correction_deadline
 FROM cat_feedback_error
 WHERE resolution_status IN ('OPEN','IN_PROGRESS','ESCALATED')
 GROUP BY event_date, firm_roe_id, cat_event_code
),
errors_by_file AS (
 SELECT
 e.event_date,
 et.submission_file_type,
 SUM(e.open_error_count) AS open_error_count,
 SUM(e.unresolved_count) AS unresolved_count,
 SUM(e.overdue_count) AS overdue_count,
 MIN(e.earliest_correction_deadline) AS earliest_correction_deadline
 FROM errors e
 JOIN dim_event_type et
 ON e.cat_event_code = et.cat_event_code
 GROUP BY e.event_date, et.submission_file_type
)
SELECT
 b.event_date,
 b.cat_reporter_imid,
 b.submission_file_type,
 b.batch_count,
 b.total_records,
 b.total_accepted,
 b.total_rejected,
 b.total_repaired,
 b.first_submission_ts,
 b.last_submission_ts,
 b.submission_deadline,
 b.any_late_flag,
 b.accepted_batches,
 b.rejected_batches,
 b.pending_batches,
 COALESCE(e.open_error_count, 0) AS open_error_count,
 COALESCE(e.unresolved_count, 0) AS unresolved_count,
 COALESCE(e.overdue_count, 0) AS overdue_count,
 e.earliest_correction_deadline,
 CASE
 WHEN b.any_late_flag = 1 THEN 'LATE'
 WHEN COALESCE(e.overdue_count,0) > 0 THEN 'OVERDUE_CORRECTIONS'
 WHEN b.pending_batches > 0 THEN 'PENDING'
 WHEN b.rejected_batches > 0 THEN 'REJECTED'
 WHEN b.accepted_batches = b.batch_count AND b.batch_count > 0 THEN 'GREEN'
 ELSE 'UNKNOWN'
 END AS overall_status
FROM batches b
LEFT JOIN errors_by_file e
 ON b.event_date = e.event_date
 AND b.submission_file_type = e.submission_file_type;

-- ----------------------------------------------------------------------------
-- 3. v_cat_best_execution_audit
-- Equity executions with the quote context the firm reported on them. One row
-- for each side of each trade (MEOT), counting the sides its Trade Supplements
-- (MEOTS) add, and one row for a trade with no side details. Equity only:
-- option trades (MOOT) are not in this view.
--
-- The National Best Bid and Offer columns are the trade's own CAT fields
-- (nbbPrice, nbbQty, nboPrice, nboQty, nbboSource, nbboTimestamp).
-- The order on a side is named as in v_cat_order_reconstruction. The view does
-- not give the order's limit price or a price improvement: which of an
-- order's events holds the price in force at the execution is not settled.
-- Regulatory use: FINRA Rule 5310 best-execution review.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_cat_best_execution_audit AS
WITH sides AS (
 SELECT
 e.trade_key_date, e.cat_reporter_imid, e.symbol, e.trade_id,
 e.cat_event_code AS side_event_code, e.firm_roe_id AS side_firm_roe_id,
 s.detail_field, s.side, s.quantity, s.order_key_date, s.order_id, s.originating_imid,
 s.firm_designated_id, s.account_holder_type
 FROM fact_equity_trade_sides s
 JOIN fact_equity_trade_events e
 ON s.equity_trade_event_sk = e.equity_trade_event_sk
)
SELECT
 f.trade_key_date,
 f.cat_reporter_imid AS executing_firm_imid,
 f.symbol,
 f.trade_id,
 f.firm_roe_id,
 f.event_date,
 f.event_timestamp,
 f.cat_event_code,
 et.event_name,
 i.isin,
 i.cusip,
 i.asset_class,
 v.mic AS execution_venue_mic,
 v.venue_name AS execution_venue_name,
 v.venue_category AS venue_category,
 f.market_center_id,
 f.reporting_exception_code,
 f.tape_trade_id,
 f.capacity,
 f.cancel_flag,
 f.cancel_timestamp,
 f.price AS execution_price,
 f.quantity AS trade_quantity,
 s.side_event_code,
 s.side_firm_roe_id,
 s.detail_field,
 s.side,
 COALESCE(s.quantity, f.quantity) AS execution_quantity,
 s.order_key_date,
 CASE WHEN s.order_id IS NOT NULL THEN COALESCE(s.originating_imid, f.cat_reporter_imid) END AS order_reporter_imid,
 s.order_id AS cat_order_id,
 s.firm_designated_id,
 s.account_holder_type,
 f.nbb_price,
 f.nbb_qty,
 f.nbo_price,
 f.nbo_qty,
 f.nbbo_source,
 f.nbbo_timestamp,
 t.cat_trader_id,
 d.desk_name,
 f.dv2_source_hk
FROM fact_equity_trade_events f
JOIN dim_event_type et
 ON f.event_type_sk = et.dim_event_type_sk
LEFT JOIN sides s
 ON s.trade_key_date = f.trade_key_date AND s.cat_reporter_imid = f.cat_reporter_imid
 AND s.symbol = f.symbol AND s.trade_id = f.trade_id
LEFT JOIN dim_instrument i
 ON f.instrument_sk = i.dim_instrument_sk
LEFT JOIN dim_venue v
 ON f.venue_sk = v.dim_venue_sk
LEFT JOIN dim_trader t
 ON f.trader_sk = t.dim_trader_sk
LEFT JOIN dim_desk d
 ON f.desk_sk = d.dim_desk_sk
WHERE f.cat_event_code = 'MEOT';
