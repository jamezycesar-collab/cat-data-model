-- Equity Silver-layer DDL (Hive).
--
-- Data Vault 2.0 hubs, links and satellites for Section 4 of the FINRA CAT IM
-- Technical Specifications v4.2.0r4 (equity events). Decided 2026-12-22: the
-- equity facts are the model of record for equity events, and this is their
-- Silver source.
--
-- The 39 equity events fall into five families, by the key their table
-- carries. Each family has its own hub, event link and event satellite:
--
--   order        24 events  Order Key        orderKeyDate, CATReporterIMID, symbol, orderID
--   quote         8 events  Quote Key        quoteKeyDate, CATReporterIMID, symbol, quoteID
--   trade         2 events  Trade Key        tradeKeyDate, CATReporterIMID, symbol, tradeID
--   fulfillment   3 events  Fulfillment Key  fillKeyDate, CATReporterIMID, symbol, fulfillmentID
--   allocation    2 events  Allocation Key   allocationKeyDate, CATReporterIMID, symbol, allocationID
--
-- The key dates are timestamps, as the specification has them.
--
-- The reporter. CATReporterIMID is optional on every event: it is populated in
-- file names and optionally on CAT Events (Section 2.4.1.1). The event links
-- carry the IMID the record was reported under, from the event when given and
-- from the file otherwise, and its key in hub_cat_reporter. The satellite
-- keeps what the event itself gave.
--
-- A request for quote links orders and quotes: link_equity_order_rfq and
-- link_equity_quote_rfq point at hub_rfq, which the multi-leg model defines.
-- RFQID is not part of the quote hub key here: three of the eight quote
-- events do not carry it.
--
-- The side details of a trade (buyDetails, sellDetails) and of an order
-- fulfillment (clientDetails, firmDetails) are satellites with one row per
-- side given. Aggregated orders are kept as reported, in a JSON column.
--
-- Satellite columns are the fields of the family's event tables, from
-- primary-sources/cat_im_equity_field_requirements.csv, with the data types
-- the specification gives them. Parent and prior order keys are satellite
-- columns: no link relates an order to its parent or to the order it replaces.
--
-- Hive has no constraints: keys, NOT NULL and the event-code lists are in comments.


CREATE TABLE IF NOT EXISTS silver.hub_equity_order (
 equity_order_hk STRING COMMENT 'SHA-256(orderKeyDate || CATReporterIMID || symbol || orderID)',
 equity_order_bk_orderID STRING,
 equity_order_bk_keyDate TIMESTAMP COMMENT 'CAT orderKeyDate, a timestamp',
 equity_order_bk_symbol STRING,
 equity_order_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Equity orders. Business key is (orderKeyDate, CATReporterIMID, symbol, orderID), the Order Key of CAT IM Section 4.');


CREATE TABLE IF NOT EXISTS silver.hub_equity_quote (
 equity_quote_hk STRING COMMENT 'SHA-256(quoteKeyDate || CATReporterIMID || symbol || quoteID)',
 equity_quote_bk_quoteID STRING,
 equity_quote_bk_keyDate TIMESTAMP COMMENT 'CAT quoteKeyDate, a timestamp',
 equity_quote_bk_symbol STRING,
 equity_quote_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Equity quotes. Business key is (quoteKeyDate, CATReporterIMID, symbol, quoteID), the Quote Key of CAT IM Section 4.');


CREATE TABLE IF NOT EXISTS silver.hub_equity_trade (
 equity_trade_hk STRING COMMENT 'SHA-256(tradeKeyDate || CATReporterIMID || symbol || tradeID)',
 equity_trade_bk_tradeID STRING,
 equity_trade_bk_keyDate TIMESTAMP COMMENT 'CAT tradeKeyDate, a timestamp',
 equity_trade_bk_symbol STRING,
 equity_trade_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Equity trades. Business key is (tradeKeyDate, CATReporterIMID, symbol, tradeID), the Trade Key of CAT IM Section 4.');


CREATE TABLE IF NOT EXISTS silver.hub_equity_fulfillment (
 equity_fulfillment_hk STRING COMMENT 'SHA-256(fillKeyDate || CATReporterIMID || symbol || fulfillmentID)',
 equity_fulfillment_bk_fulfillmentID STRING,
 equity_fulfillment_bk_keyDate TIMESTAMP COMMENT 'CAT fillKeyDate, a timestamp',
 equity_fulfillment_bk_symbol STRING,
 equity_fulfillment_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Equity order fulfillments. Business key is (fillKeyDate, CATReporterIMID, symbol, fulfillmentID), the Fulfillment Key of CAT IM Section 4.');


CREATE TABLE IF NOT EXISTS silver.hub_equity_allocation (
 equity_allocation_hk STRING COMMENT 'SHA-256(allocationKeyDate || CATReporterIMID || symbol || allocationID)',
 equity_allocation_bk_allocationID STRING,
 equity_allocation_bk_keyDate TIMESTAMP COMMENT 'CAT allocationKeyDate, a timestamp',
 equity_allocation_bk_symbol STRING,
 equity_allocation_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Equity post-trade allocations. Business key is (allocationKeyDate, CATReporterIMID, symbol, allocationID), the Allocation Key of CAT IM Section 4.');


CREATE TABLE IF NOT EXISTS silver.link_equity_order_event (
 equity_order_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 equity_order_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MENO,MENOS,MEOR,MEMR,MECR,MEORS,MEMRS,MECRS,MEOA,MEIR,MEIM,MEIC,MEIMR,MEICR,MECO,MECOM,MECOC,MEOM,MEOMS,MEOMR,MEOJ,MEOC,MEOCR,MEOE',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 24 equity order events of CAT IM Section 4 (MENO to MEOE). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_equity_quote_event (
 equity_quote_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 equity_quote_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MENQ,MENQS,MERQ,MERQS,MEQR,MEQC,MEQM,MEQS',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 8 equity quote events of CAT IM Section 4 (MENQ to MEQS). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_equity_trade_event (
 equity_trade_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 equity_trade_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MEOT,MEOTS',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 2 equity trade events of CAT IM Section 4 (MEOT to MEOTS). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_equity_fulfillment_event (
 equity_fulfillment_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 equity_fulfillment_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MEOF,MEOFS,MEFA',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 3 equity fulfillment events of CAT IM Section 4 (MEOF to MEFA). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_equity_allocation_event (
 equity_allocation_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 equity_allocation_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MEPA,MEAA',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 2 equity allocation events of CAT IM Section 4 (MEPA to MEAA). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_equity_order_rfq (
 equity_order_rfq_hk STRING,
 equity_order_hk STRING,
 rfq_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: An equity order that responds to, or results from, a request for quote. From the RFQID of the New Order event.');


CREATE TABLE IF NOT EXISTS silver.link_equity_quote_rfq (
 equity_quote_rfq_hk STRING,
 equity_quote_hk STRING,
 rfq_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: An equity quote and the request for quote it responds to. From the RFQID of the quote events that carry one.');


CREATE TABLE IF NOT EXISTS silver.sat_equity_order_event_state (
 equity_order_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 cat_reporter_imid_on_event STRING COMMENT 'CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise',
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp',
 manual_order_key_date TIMESTAMP COMMENT 'CAT manualOrderKeyDate',
 manual_order_id STRING COMMENT 'CAT manualOrderID',
 dept_type STRING COMMENT 'CAT deptType',
 solicitation_flag BOOLEAN COMMENT 'CAT solicitationFlag',
 rfq_id STRING COMMENT 'CAT RFQID',
 side STRING COMMENT 'CAT side',
 price DECIMAL(38, 18) COMMENT 'CAT price',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 min_qty DECIMAL(38, 18) COMMENT 'CAT minQty',
 order_type STRING COMMENT 'CAT orderType',
 time_in_force STRING COMMENT 'CAT timeInForce, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): IOC or DAY=20190528',
 trading_session STRING COMMENT 'CAT tradingSession',
 handling_instructions STRING COMMENT 'CAT handlingInstructions, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): AOK|DISP=10.00|DLVT=MM1@MM2',
 cust_dsp_intr_flag BOOLEAN COMMENT 'CAT custDspIntrFlag',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 affiliate_flag BOOLEAN COMMENT 'CAT affiliateFlag',
 info_barrier_id STRING COMMENT 'CAT infoBarrierID',
 negotiated_trade_flag BOOLEAN COMMENT 'CAT negotiatedTradeFlag',
 representative_ind STRING COMMENT 'CAT representativeInd',
 seq_num STRING COMMENT 'CAT seqNum',
 ats_display_ind STRING COMMENT 'CAT atsDisplayInd',
 display_price DECIMAL(38, 18) COMMENT 'CAT displayPrice',
 working_price DECIMAL(38, 18) COMMENT 'CAT workingPrice',
 display_qty DECIMAL(38, 18) COMMENT 'CAT displayQty',
 ats_order_type STRING COMMENT 'CAT atsOrderType, held as the CSV text of the Array (CAT IM 2.5.1): PEG|midPEG',
 nbb_price DECIMAL(38, 18) COMMENT 'CAT nbbPrice',
 nbb_qty DECIMAL(38, 18) COMMENT 'CAT nbbQty',
 nbo_price DECIMAL(38, 18) COMMENT 'CAT nboPrice',
 nbo_qty DECIMAL(38, 18) COMMENT 'CAT nboQty',
 nbbo_source STRING COMMENT 'CAT nbboSource',
 nbbo_timestamp TIMESTAMP COMMENT 'CAT nbboTimestamp',
 net_price DECIMAL(38, 18) COMMENT 'CAT netPrice',
 bfmm_flag BOOLEAN COMMENT 'CAT BFMMFlag',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 sender_imid STRING COMMENT 'CAT senderIMID',
 destination STRING COMMENT 'CAT destination',
 destination_type STRING COMMENT 'CAT destinationType',
 routed_order_id STRING COMMENT 'CAT routedOrderID',
 session STRING COMMENT 'CAT session',
 iso_ind STRING COMMENT 'CAT isoInd',
 route_rejected_flag BOOLEAN COMMENT 'CAT routeRejectedFlag',
 dup_roid_cond BOOLEAN COMMENT 'CAT dupROIDCond',
 multi_leg_ind BOOLEAN COMMENT 'CAT multiLegInd',
 paired_order_id STRING COMMENT 'CAT pairedOrderID',
 quote_key_date TIMESTAMP COMMENT 'CAT quoteKeyDate',
 quote_id STRING COMMENT 'CAT quoteID',
 prior_routed_order_id STRING COMMENT 'CAT priorRoutedOrderID',
 cancel_qty DECIMAL(38, 18) COMMENT 'CAT cancelQty',
 receiver_imid STRING COMMENT 'CAT receiverIMID',
 sender_type STRING COMMENT 'CAT senderType',
 parent_order_key_date TIMESTAMP COMMENT 'CAT parentOrderKeyDate',
 parent_order_id STRING COMMENT 'CAT parentOrderID',
 receiving_desk_type STRING COMMENT 'CAT receivingDeskType',
 desk_order_id STRING COMMENT 'CAT deskOrderID',
 prior_order_key_date TIMESTAMP COMMENT 'CAT priorOrderKeyDate',
 prior_order_id STRING COMMENT 'CAT priorOrderID',
 initiator STRING COMMENT 'CAT initiator',
 leaves_quantity DECIMAL(38, 18) COMMENT 'CAT leavesQty',
 request_timestamp TIMESTAMP COMMENT 'CAT requestTimestamp',
 prior_desk_order_id STRING COMMENT 'CAT priorDeskOrderID',
 trigger_price DECIMAL(38, 18) COMMENT 'CAT triggerPrice',
 aggregated_orders_json STRING COMMENT 'CAT aggregatedOrders, held as the JSON text of the array of orders, as reported',
 instrument_hk STRING COMMENT 'The instrument in hub_instrument that the symbol names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each equity order event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_equity_quote_event_state (
 equity_quote_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 cat_reporter_imid_on_event STRING COMMENT 'CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise',
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 seq_num STRING COMMENT 'CAT seqNum',
 only_one_quote_flag BOOLEAN COMMENT 'CAT onlyOneQuoteFlag',
 bid_price DECIMAL(38, 18) COMMENT 'CAT bidPrice',
 bid_qty DECIMAL(38, 18) COMMENT 'CAT bidQty',
 ask_price DECIMAL(38, 18) COMMENT 'CAT askPrice',
 ask_qty DECIMAL(38, 18) COMMENT 'CAT askQty',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 unsolicited_ind STRING COMMENT 'CAT unsolicitedInd',
 unpriced_ind BOOLEAN COMMENT 'CAT unpricedInd',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp',
 representative_quote_ind STRING COMMENT 'CAT representativeQuoteInd',
 rfq_id STRING COMMENT 'CAT RFQID',
 rfq_flag BOOLEAN COMMENT 'CAT RFQFlag',
 bid_relative_price STRING COMMENT 'CAT bidRelativePrice',
 ask_relative_price STRING COMMENT 'CAT askRelativePrice',
 valid_until_duration DECIMAL(38, 18) COMMENT 'CAT validUntilDuration',
 sender_imid STRING COMMENT 'CAT senderIMID',
 destination STRING COMMENT 'CAT destination',
 routed_quote_id STRING COMMENT 'CAT routedQuoteID',
 quote_rejected_flag BOOLEAN COMMENT 'CAT quoteRejectedFlag',
 dup_roid_cond BOOLEAN COMMENT 'CAT dupROIDCond',
 destination_type STRING COMMENT 'CAT destinationType',
 session STRING COMMENT 'CAT session',
 received_quote_id STRING COMMENT 'CAT receivedQuoteID',
 receiver_imid STRING COMMENT 'CAT receiverIMID',
 quote_wanted_ind STRING COMMENT 'CAT quoteWantedInd',
 sender_type STRING COMMENT 'CAT senderType',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 initiator STRING COMMENT 'CAT initiator',
 prior_quote_key_date TIMESTAMP COMMENT 'CAT priorQuoteKeyDate',
 prior_quote_id STRING COMMENT 'CAT priorQuoteID',
 mp_status_code STRING COMMENT 'CAT mpStatusCode',
 ask_aggregated_orders_json STRING COMMENT 'CAT askAggregatedOrders, as reported',
 bid_aggregated_orders_json STRING COMMENT 'CAT bidAggregatedOrders, as reported',
 instrument_hk STRING COMMENT 'The instrument in hub_instrument that the symbol names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each equity quote event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_equity_trade_event_state (
 equity_trade_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 cat_reporter_imid_on_event STRING COMMENT 'CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise',
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp',
 cancel_flag BOOLEAN COMMENT 'CAT cancelFlag',
 cancel_timestamp TIMESTAMP COMMENT 'CAT cancelTimestamp',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 price DECIMAL(38, 18) COMMENT 'CAT price',
 capacity STRING COMMENT 'CAT capacity',
 tape_trade_id STRING COMMENT 'CAT tapeTradeID',
 market_center_id STRING COMMENT 'CAT marketCenterID',
 side_details_ind STRING COMMENT 'CAT sideDetailsInd',
 reporting_exception_code STRING COMMENT 'CAT reportingExceptionCode',
 seq_num STRING COMMENT 'CAT seqNum',
 nbb_price DECIMAL(38, 18) COMMENT 'CAT nbbPrice',
 nbb_qty DECIMAL(38, 18) COMMENT 'CAT nbbQty',
 nbo_price DECIMAL(38, 18) COMMENT 'CAT nboPrice',
 nbo_qty DECIMAL(38, 18) COMMENT 'CAT nboQty',
 nbbo_source STRING COMMENT 'CAT nbboSource',
 nbbo_timestamp TIMESTAMP COMMENT 'CAT nbboTimestamp',
 clearing_firm BIGINT COMMENT 'CAT clearingFirm',
 counterparty STRING COMMENT 'CAT counterparty',
 multi_leg_ind BOOLEAN COMMENT 'CAT multiLegInd',
 info_barrier_id STRING COMMENT 'CAT infoBarrierID',
 instrument_hk STRING COMMENT 'The instrument in hub_instrument that the symbol names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each equity trade event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_equity_fulfillment_event_state (
 equity_fulfillment_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 cat_reporter_imid_on_event STRING COMMENT 'CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise',
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp',
 fulfillment_link_type STRING COMMENT 'CAT fulfillmentLinkType',
 cancel_flag BOOLEAN COMMENT 'CAT cancelFlag',
 cancel_timestamp TIMESTAMP COMMENT 'CAT cancelTimestamp',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 price DECIMAL(38, 18) COMMENT 'CAT price',
 capacity STRING COMMENT 'CAT capacity',
 info_barrier_id STRING COMMENT 'CAT infoBarrierID',
 prior_fill_key_date TIMESTAMP COMMENT 'CAT priorFillKeyDate',
 prior_fulfillment_id STRING COMMENT 'CAT priorFulfillmentID',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 instrument_hk STRING COMMENT 'The instrument in hub_instrument that the symbol names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each equity fulfillment event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_equity_allocation_event_state (
 equity_allocation_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 cat_reporter_imid_on_event STRING COMMENT 'CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise',
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 cancel_flag BOOLEAN COMMENT 'CAT cancelFlag',
 cancel_timestamp TIMESTAMP COMMENT 'CAT cancelTimestamp',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 price DECIMAL(38, 18) COMMENT 'CAT price',
 side STRING COMMENT 'CAT side',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 institution_flag BOOLEAN COMMENT 'CAT institutionFlag',
 trade_date DATE COMMENT 'CAT tradeDate',
 settlement_date DATE COMMENT 'CAT settlementDate',
 allocation_type STRING COMMENT 'CAT allocationType',
 dvp_custodian_id STRING COMMENT 'CAT DVPCustodianID',
 correspondent_crd BIGINT COMMENT 'CAT correspondentCRD',
 new_order_fdid STRING COMMENT 'CAT newOrderFDID',
 allocation_instruction_time TIMESTAMP COMMENT 'CAT allocationInstructionTime',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 prior_allocation_key_date TIMESTAMP COMMENT 'CAT priorAllocationKeyDate',
 prior_allocation_id STRING COMMENT 'CAT priorAllocationID',
 instrument_hk STRING COMMENT 'The instrument in hub_instrument that the symbol names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each equity allocation event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_equity_trade_side (
 equity_trade_event_hk STRING,
 detail_field STRING COMMENT 'the CAT field the details were given in: buyDetails or sellDetails',
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 order_key_date TIMESTAMP COMMENT 'CAT orderKeyDate',
 order_id STRING COMMENT 'CAT orderID',
 side STRING COMMENT 'CAT side',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 bfmm_flag BOOLEAN COMMENT 'CAT BFMMFlag',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 equity_order_hk STRING COMMENT 'the order of this side in hub_equity_order, when the details name one',
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite (multi-active): The Trade Side Details of an equity trade event, one row per side given.');


CREATE TABLE IF NOT EXISTS silver.sat_equity_fulfillment_side (
 equity_fulfillment_event_hk STRING,
 detail_field STRING COMMENT 'the CAT field the details were given in: clientDetails or firmDetails',
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 order_key_date TIMESTAMP COMMENT 'CAT orderKeyDate',
 order_id STRING COMMENT 'CAT orderID',
 side STRING COMMENT 'CAT side',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 equity_order_hk STRING COMMENT 'the order of this side in hub_equity_order, when the details name one',
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite (multi-active): The Fulfillment Side Details of an equity fulfillment event, one row per side given.');
