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
-- File: 07_order_stage_model_delta.sql
-- Purpose: Enterprise Order Stage Model (4 entities, Delta Lake)
-- order_modification)
-- Enhanced: order_event, order_route, order_modification - new columns
-- Net New: order_leg (multi-leg spread/combo orders)
-- CAT Events: MENO, MEOA, MEOJ, MECO, MECOC, MEOC, MEOCR, MENOS, MLNO,
-- MLOA, MLOC, MLCO, MONO, MOOA, MOOC, MONOS, MOCO, MOCOC, MOCOM,
-- MEOR, MEIR, MEIC, MEIM, MLOR, MOOR, MOFA, MEOM, MEOMR, MECOM,
-- MLOM, MLICR, MOOM, MOCOM
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 4: order_event (ENHANCED)
-- Source: existing in baseline DDL; enhancements per Line 297
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_event (
 -- === BASELINE (retained) ===
 order_event_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL COMMENT 'CAT event type: MENO, MEOA, MEOJ, MECO, MECOC, MEOC, MEOCR, MENOS, MLNO, MLOA, MLOC, MLCO, MONO, MOOA, MOOC, MONOS, MOCO, MOCOC, MOCOM, EOA, EOC (see references/fix-protocol-mappings.md)',
 event_timestamp TIMESTAMP NOT NULL COMMENT 'Event time - microsecond precision per CAT (50ms for electronic, 1s for manual)',
 event_date DATE NOT NULL COMMENT 'Partition key - derived from event_timestamp at Eastern time',
 cat_order_id STRING NOT NULL COMMENT 'CAT-assigned unique order lifecycle ID (persistent across modifications)',
 original_order_id STRING COMMENT 'Prior order ID when modifying/cancelling existing order',
 parent_order_id STRING COMMENT 'ENHANCED - FK to order_event.order_event_id; populated for MECO/MLCO combined and child algorithmic orders',
 reporter_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - the firm reporting this event to CAT',
 customer_account_id STRING COMMENT 'FK to account.account_id - customer account (null for proprietary/market-making)',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - the security being ordered',
 symbol STRING NOT NULL COMMENT 'Denormalized trading symbol for query efficiency',
 security_id STRING COMMENT 'CUSIP, ISIN, or OCC symbol',
 security_id_type STRING COMMENT 'Type of security_id: CUSIP, ISIN, OCC',
 asset_class STRING NOT NULL COMMENT 'Denormalized asset class (from instrument): EQUITY, OPTION, FIXED_INCOME, DIGITAL_ASSET, DERIVATIVE, STRUCTURED',
 side STRING NOT NULL COMMENT 'BUY, SELL, SELL_SHORT, SELL_SHORT_EXEMPT, CROSS, CROSS_SELL, BUY_MINUS, SELL_PLUS',
 order_type STRING NOT NULL COMMENT 'Order type code of ref_order_type: MARKET, LIMIT, STOP, STOP_LIMIT, PEGGED, MARKET_ON_CLOSE, LIMIT_ON_CLOSE, ALGO',
 price DECIMAL(18,8) COMMENT 'Limit/stop price (null for market orders)',
 stop_price DECIMAL(18,8) COMMENT 'Stop trigger price (for stop/stop-limit orders)',
 quantity DECIMAL(18,4) NOT NULL COMMENT 'Order quantity in shares/contracts/units',
 min_quantity DECIMAL(18,4) COMMENT 'Minimum execution quantity (all-or-none)',
 display_quantity DECIMAL(18,4) COMMENT 'Displayed quantity for iceberg/reserve orders',
 leaves_qty DECIMAL(18,4) COMMENT 'Remaining open quantity after executions',
 time_in_force STRING NOT NULL COMMENT 'DAY, GTC, IOC, FOK, GTD, OPG, CLO, GTX',
 expire_timestamp TIMESTAMP COMMENT 'Expiration timestamp for GTD orders',
 handling_instructions STRING COMMENT 'ENHANCED - CAT handlingInstructions (FIX tag 21): ALG, DIR, DMA, RAO, CMPX; also pipe-delimited: DNR, AON, NH, ISO, DIR, STP, PNP, ADD',
 desk_type STRING COMMENT 'AGENCY, PRINCIPAL, MARKET_MAKING, ALGO, PROGRAM, ELECTRONIC, SYSTEMATIC_INTERNALIZER',
 capacity STRING NOT NULL COMMENT 'A=Agent, P=Principal, R=Riskless_Principal, M=Mixed (CAT + FIX tag 528)',
 account_type STRING COMMENT 'C=Customer, F=Firm/Proprietary, M=Market_Maker, E=Error, A=Average_Price',
 sender_party_role_id STRING COMMENT 'FK to party_role.party_role_id - sending broker (for routed orders)',
 destination_venue_id STRING COMMENT 'FK to venue.venue_id - destination for routed orders',
 destination_type STRING COMMENT 'EXCHANGE, ATS, BROKER_DEALER, FOREIGN, INTERNAL, OTC_MARKET',
 ats_display_ind STRING COMMENT 'Y/N - required when destination is ATS (shows intent to display)',
 manual_order_ind STRING NOT NULL COMMENT 'Y/N - indicates manual entry; affects timestamp precision (CAT requires 50ms electronic / 1s manual)',
 electronic_timestamp TIMESTAMP COMMENT 'Electronic entry time for manual orders (user pressed submit)',
 routed_order_id STRING COMMENT 'Order ID at destination firm for cross-firm order linkage',
 aggregated_orders STRING COMMENT 'JSON array of constituent order IDs (e.g., for block orders, MECO)',
 special_price_condition STRING COMMENT 'VWAP, TWAP, BENCHMARK, AVG_PRC',
 algo_id STRING COMMENT 'Algorithm identifier for algorithmic orders (internal)',
 strategy_code STRING COMMENT 'Trading strategy code (internal classification)',

 -- === NEW ENHANCEMENTS (per) ===
 order_request_id STRING COMMENT 'NEW - FK to order_request.order_request_id; links MENO/MONO back to originating MEIR/MOIR',
 rfe_id STRING COMMENT 'NEW - FK to request_for_execution.rfe_id; populated when order originated from an RFE',
 order_handling_instruction STRING COMMENT 'NEW - FIX tag 21 OrderHandlingInstructions (distinct from legacy handling_instructions free-text)',
 algo_strategy STRING COMMENT 'NEW - VWAP, TWAP, IS (Implementation Shortfall), POV, PAIRS, CUSTOM (complements algo_id)',
 manual_flag BOOLEAN COMMENT 'NEW - Boolean mirror of manual_order_ind for downstream analytics',
 affiliate_flag BOOLEAN COMMENT 'NEW - CAT affiliateFlag: TRUE if counterparty is an affiliate of the reporter',
 solicitation_flag BOOLEAN COMMENT 'NEW - CAT solicitationFlag: TRUE if order resulted from broker solicitation',
 multi_leg_flag BOOLEAN COMMENT 'NEW - TRUE for MLNO/MLOA/MLOC/MLCO multi-leg orders (-> join order_leg)',
 info_barrier_id STRING COMMENT 'NEW - CAT information-barrier identifier (supports MAR surveillance and info-barrier compliance)',

 -- === Audit ===
 record_id STRING NOT NULL COMMENT 'Physical record ID for CAT error correction and linkage',
 ingestion_timestamp TIMESTAMP NOT NULL COMMENT 'Platform ingestion timestamp - UTC, when record entered data lake (renamed from ingestion_ts)',
 source_system STRING NOT NULL COMMENT 'Originating system identifier (e.g., OMS-PROD-01, FIX-GATEWAY-NYSE)',
 batch_id STRING COMMENT 'FK to reporting_submission.submission_id - links to CAT batch submission',
 data_quality_score DECIMAL(5,2) COMMENT 'DQ validation score 0-100 from platform validation pipeline',
 order_key_date TIMESTAMP COMMENT 'Date and time the order ID (cat_order_id) was assigned - CAT orderKeyDate; with the reporter, the symbol and the order ID it makes the Order Key',
 prior_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the order this one replaces when a new order ID was assigned; gives CAT priorOrderID and priorOrderKeyDate',
 manual_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the manual order that this electronic message repeats; gives CAT manualOrderID and manualOrderKeyDate',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag - TRUE when the event is a duplicative electronic message of a manual event',
 trading_session STRING COMMENT 'CAT tradingSession - the trading session(s) during which the order is eligible to trade, as the order system holds it',
 cust_dsp_intr_flag BOOLEAN COMMENT 'CAT custDspIntrFlag - TRUE when the customer instructed that a limit order not be displayed, or that a block size order be displayed',
 negotiated_trade_flag BOOLEAN COMMENT 'CAT negotiatedTradeFlag - TRUE when the order is the result of a negotiated trade between two parties',
 net_price DECIMAL(18,8) COMMENT 'CAT netPrice - the net price of the order when it is traded at a net price as part of a strategy',
 bfmm_flag BOOLEAN COMMENT 'CAT BFMMFlag - TRUE when a short sale relies on the bona fide market making exception of Regulation SHO',
 paired_order_id STRING COMMENT 'CAT pairedOrderID - internal identifier shared by the orders of a paired route',
 cancel_quantity DECIMAL(18,4) COMMENT 'CAT cancelQty - the quantity cancelled, on a cancel event; zero means the full remaining quantity',
 initiator STRING COMMENT 'CAT initiator - who initiated the cancel, as the order system holds it',
 request_timestamp TIMESTAMP COMMENT 'CAT requestTimestamp - when the cancel request was received, where no separate request event is kept',
 trigger_price DECIMAL(18,8) COMMENT 'CAT triggerPrice - the price at which the order became effective; differs from stop_price for a trailing stop or a stop formula',
 open_close_indicator STRING COMMENT 'CAT openCloseIndicator - whether the order opens or closes a position in the originator account, as the order system holds it; options',
 multi_leg_price_type STRING COMMENT 'CAT priceType - how the net price of a multi-leg order is represented, as the order system holds it',
 underlying_symbol STRING COMMENT 'CAT underlying - the symbol of the underlying instrument for one or more option legs of a multi-leg order (CAT IM Section 2.4.5)',
 originating_party_role_id STRING COMMENT 'FK to party_role.party_role_id - the firm that first reported the order, where a merger or acquisition moved it to this reporter; gives CAT originatingIMID',
 sender_type STRING COMMENT 'CAT senderType - the kind of party the order was received from, as the order system holds it',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Order events - core CAT pre-trade reporting (MENO/MONO/MEOA/MEOC/MLNO/MECO etc.); enhanced with order_request_id linkage, CAT flags (manual/affiliate/solicitation), multi-leg flag, and info-barrier'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'delta.logRetentionDuration' = 'interval 365 days',
 'delta.deletedFileRetentionDuration' = 'interval 90 days',
 'description' = 'Order events - CAT MENO/MEOA/MEOC/MEOJ + multi-leg + manual variants',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = 'baseline + section Order Stage'
);

-- Z-ORDER BY (cat_event_type, cat_order_id, event_timestamp)
-- LIQUID CLUSTERING BY (cat_event_type, asset_class, reporter_party_role_id)

-- ----------------------------------------------------------------------------
-- Entity 2 of 4: order_route (ENHANCED)
-- Source: existing in baseline; enhancements per Line 298
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_route (
 -- === BASELINE (retained) ===
 route_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id',
 sender_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - sending/originating firm',
 receiver_party_role_id STRING COMMENT 'FK to party_role.party_role_id - receiving firm (null if routed to venue)',
 destination_venue_id STRING COMMENT 'FK to venue.venue_id - destination exchange/ATS',
 destination_type STRING NOT NULL COMMENT 'EXCHANGE, ATS, BROKER_DEALER, FOREIGN, INTERNAL',
 routed_order_id STRING NOT NULL COMMENT 'Order ID at receiving firm for cross-firm order linkage',
 route_timestamp TIMESTAMP NOT NULL COMMENT 'Time of route with microsecond precision',
 route_reason STRING COMMENT 'Reason for route: BEST_EX, DIRECTED, INTERNALIZED, MAKER_TAKER, CLIENT_INSTRUCTION, ALGORITHMIC',
 session_id STRING COMMENT 'FIX session identifier (links to venue_connectivity.fix_sender_comp_id)',

 -- === NEW ENHANCEMENTS (per) ===
 cat_event_type STRING NOT NULL COMMENT 'NEW - CAT event: MEOR (external route), MEIR (internal desk-to-desk), MEIC (internal cancel), MEIM (internal modify), MLOR (multi-leg route), MOOR (manual route), MOFA (manual fulfillment)',
 routing_strategy STRING COMMENT 'NEW - SOR (Smart Order Router), DMA (Direct Market Access), ALGO, INTERNAL, DIRECTED',
 latency_ms DECIMAL(10,3) COMMENT 'NEW - Outbound latency in milliseconds (route_timestamp to destination acknowledgement)',
 route_status STRING COMMENT 'NEW - SENT, ACKNOWLEDGED, REJECTED, MODIFIED, CANCELLED',
 manual_flag BOOLEAN COMMENT 'NEW - TRUE for MOOR/MOFA manual routes',
 affiliate_flag BOOLEAN COMMENT 'NEW - CAT affiliateFlag on route',
 prior_routed_order_id STRING COMMENT 'NEW - CAT linkage: prior routed_order_id (for modified / re-routed orders)',
 iso_indicator BOOLEAN COMMENT 'NEW - Intermarket Sweep Order flag (ISO) - TRUE if route is an ISO per Rule 611',
 info_barrier_id STRING COMMENT 'NEW - CAT information-barrier identifier',

 -- === Audit ===
 event_date DATE NOT NULL COMMENT 'Partition key - derived from route_timestamp',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp - when a manual route was entered into an electronic system',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag - TRUE when the event is a duplicative electronic message of a manual event',
 trading_session STRING COMMENT 'CAT tradingSession - the trading session(s) the routed order is eligible for',
 net_price DECIMAL(18,8) COMMENT 'CAT netPrice of the routed order',
 dup_roid_cond BOOLEAN COMMENT 'CAT dupROIDCond - TRUE when a change to an order already routed to an exchange has to reuse the original routed order ID',
 paired_order_id STRING COMMENT 'CAT pairedOrderID - internal identifier shared by the orders of a paired route',
 cancel_quantity DECIMAL(18,4) COMMENT 'CAT cancelQty - the quantity cancelled, on a route cancel; zero means the full remaining quantity',
 initiator STRING COMMENT 'CAT initiator - who initiated the cancel or modification of the route, as the order system holds it',
 request_timestamp TIMESTAMP COMMENT 'CAT requestTimestamp - when the request to cancel or modify was received',
 receiving_desk_type STRING COMMENT 'CAT receivingDeskType - the kind of desk that received an internal route, as the order system holds it',
 desk_order_id STRING COMMENT 'CAT deskOrderID - identifier the desk assigned to an internal route',
 prior_desk_order_id STRING COMMENT 'CAT priorDeskOrderID - the desk order ID before an internal route was modified',
 exch_origin_code STRING COMMENT 'CAT exchOriginCode - the code for the origin of the account exactly as sent to an options exchange',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Order routes - CAT MEOR/MEIR/MEIC/MEIM/MLOR/MOOR; tracks orders routed between firms and to venues; enhanced with routing_strategy, latency, ISO indicator, and info-barrier'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Order routing events - MEOR/MEIR + multi-leg + manual',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = 'baseline + section Order Stage'
);

-- Z-ORDER BY (order_event_id, cat_event_type, route_status)

-- ----------------------------------------------------------------------------
-- Entity 3 of 4: order_modification (ENHANCED)
-- Source: existing in baseline; enhancements per Line 299
-- Phase 2d: Separate capture of customer request timestamp (MEOMR)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_modification (
 -- === BASELINE (retained) ===
 modification_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id',
 modified_field STRING NOT NULL COMMENT 'Field name that was changed (e.g., quantity, price, time_in_force)',
 prior_value STRING NOT NULL COMMENT 'Value before modification (stringified)',
 new_value STRING NOT NULL COMMENT 'Value after modification (stringified)',
 modification_timestamp TIMESTAMP NOT NULL COMMENT 'Timestamp of modification (broker accepted - CAT eventTimestamp)',
 modification_reason STRING COMMENT 'Reason: CLIENT_REQUEST, SYSTEM, REGULATORY, RISK, PARTIAL_FILL',

 -- === NEW ENHANCEMENTS (per) ===
 cat_event_type STRING NOT NULL COMMENT 'NEW - CAT event: MEOM (accepted mod), MEOMR (customer request - Phase 2d), MECOM (combined mod), MLOM (multi-leg mod), MLICR (multi-leg internal cancel request), MOOM (manual mod), MOCOM (manual combined mod)',
 modification_source STRING COMMENT 'NEW - CLIENT, ALGO, COMPLIANCE, MARKET (market-driven, e.g., limit up/down)',
 request_timestamp TIMESTAMP COMMENT 'NEW - CAT requestTimestamp: when customer requested the modification (Phase 2d field, for MEOMR)',
 event_timestamp TIMESTAMP COMMENT 'NEW - CAT eventTimestamp when broker accepted the modification (mirrors modification_timestamp; retained for schema symmetry with order_event)',
 prior_order_id STRING COMMENT 'NEW - CAT linkage: prior order_event_id before modification',
 manual_order_id STRING COMMENT 'NEW - For MOOM: manualOrderID linkage across manual mod events',
 manual_flag BOOLEAN COMMENT 'NEW - TRUE for MOOM/MOCOM manual modifications',

 -- === Audit ===
 event_date DATE COMMENT 'Partition key - derived from modification_timestamp',
 price DECIMAL(18,8) COMMENT 'The order price as it stands after this modification - CAT price on the modification event',
 quantity DECIMAL(18,4) COMMENT 'The order quantity as it stands after this modification - CAT quantity',
 min_quantity DECIMAL(18,4) COMMENT 'The minimum quantity as it stands after this modification - CAT minQty',
 leaves_qty DECIMAL(18,4) COMMENT 'The open quantity at the time of this modification - CAT leavesQty',
 trading_session STRING COMMENT 'CAT tradingSession as it stands after this modification',
 net_price DECIMAL(18,8) COMMENT 'CAT netPrice as it stands after this modification',
 cust_dsp_intr_flag BOOLEAN COMMENT 'CAT custDspIntrFlag as it stands after this modification',
 bfmm_flag BOOLEAN COMMENT 'CAT BFMMFlag as it stands after this modification',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp - when a manual modification was entered into an electronic system',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag - TRUE when the event is a duplicative electronic message of a manual event',
 manual_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the manual order that this electronic message repeats; gives CAT manualOrderKeyDate',
 open_close_indicator STRING COMMENT 'CAT openCloseIndicator as it stands after this modification',
 multi_leg_price_type STRING COMMENT 'CAT priceType as it stands after this modification',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Order modifications - CAT MEOM/MEOMR/MECOM/MLOM/MOOM; audit trail of order changes with Phase 2d customer request timestamp separation'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Order modifications - MEOM/MEOMR + multi-leg + manual',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = 'baseline + section Order Stage'
);

-- Z-ORDER BY (order_event_id, cat_event_type, modification_timestamp)

-- ----------------------------------------------------------------------------
-- Entity 4 of 4: order_leg (NEW)
-- Multi-leg order legs - spreads, combos, butterflies, straddles
-- Associated CAT events: MLNO, MLOA, MLOC, MLCO, MLOM, MLOR
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_leg (
 order_leg_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id (multi_leg_flag = TRUE)',
 leg_number INT NOT NULL COMMENT 'Sequential leg number (1, 2, 3...) within the order',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - instrument on this leg',
 leg_side STRING NOT NULL COMMENT 'BUY, SELL, SELL_SHORT (leg-specific side; may differ per leg in spreads)',
 leg_quantity DECIMAL(18,4) NOT NULL COMMENT 'Leg quantity (usually same units as order.quantity × leg_ratio)',
 leg_ratio DECIMAL(10,4) COMMENT 'Leg ratio (e.g., 1:1 for vertical spread, 1:2:1 for butterfly); signed for buy/sell directionality',
 leg_price DECIMAL(18,8) COMMENT 'Leg-specific price (null for market legs)',
 leg_order_type STRING COMMENT 'Order type code of ref_order_type: MARKET, LIMIT, STOP (typically inherits from parent but can override)',
 leg_reference_id STRING COMMENT 'FIX tag 654 LegRefID - reference ID from FIX leg definitions',
 settlement_currency STRING COMMENT 'ISO 4217 settlement currency for this leg (may differ in FX legs)',
 strategy_code STRING COMMENT 'SPREAD, BUTTERFLY, STRADDLE, STRANGLE, CONDOR, CALENDAR, COLLAR, RISK_REVERSAL, CUSTOM',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 open_close_indicator STRING COMMENT 'CAT openCloseIndicator of the leg - whether the leg opens or closes a position, as the order system holds it',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Multi-leg order legs - spreads, combos, butterflies, straddles; associated with MLNO/MLOA/MLOC/MLCO CAT events and FIX NewOrderMultileg (35=AB)'
PARTITIONED BY (strategy_code)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Multi-leg order legs',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = ' section Order Stage (multi-leg support)'
);

-- Z-ORDER BY (order_event_id, leg_number)


-- ----------------------------------------------------------------------------
-- Entity: order_aggregation (added 2026-12-31)
-- Orders represented by an order or a quote
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_aggregation (
 order_aggregation_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 representative_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the order that stands for others; empty on a row that belongs to a quote',
 order_modification_id STRING COMMENT 'FK to order_modification.modification_id - set when the row is the list as restated by a modification',
 quote_event_id STRING COMMENT 'FK to quote_event.quote_event_id - the quote that stands for orders; empty on a row that belongs to an order',
 quote_side STRING COMMENT 'ASK or BID - which side of the quote the represented order is on; empty on a row that belongs to an order',
 represented_order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id - the order represented; gives CAT orderID and orderKeyDate of the entry',
 represented_quantity DECIMAL(18,4) COMMENT 'Quantity of the represented order that is included - CAT quantity of the entry',
 event_date DATE NOT NULL COMMENT 'Partition key - the event date of the order or quote',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'One row for each order that a representative order, a modification of one, or a quote stands for - CAT aggregatedOrders, askAggregatedOrders and bidAggregatedOrders; replaces the list of IDs in order_event.aggregated_orders'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Orders represented by an order or a quote',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = ' section Order Stage - order_aggregation'
);


-- ============================================================================
-- END OF FILE - 5 CREATE TABLE statements
-- ============================================================================
