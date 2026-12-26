-- Simple-option event Silver-layer DDL (Hive).
--
-- Data Vault 2.0 hubs, links and satellites for Section 5.1 of the FINRA CAT IM
-- Technical Specifications v4.2.0r4 (simple option events), on the pattern of
-- the equity Silver model (ddl/equity). Added 2026-12-26.
--
-- The 30 simple option events fall into four families, by the key their table
-- carries. Each family has its own hub, event link and event satellite:
--
--   order        24 events  Order Key        orderKeyDate, CATReporterIMID, optionID, orderID
--   trade         1 event   Trade Key        tradeKeyDate, CATReporterIMID, optionID, tradeID
--   fulfillment   3 events  Fulfillment Key  fillKeyDate, CATReporterIMID, optionID, fulfillmentID
--   allocation    2 events  Allocation Key   allocationKeyDate, CATReporterIMID, optionID, allocationID
--
-- The key dates are timestamps, as the specification has them, and optionID
-- stands where an equity key has symbol. The Order Effective table (MOOE)
-- gives its Order Key with "symbol" (PDF p.264). Its field table has optionID
-- and no symbol, as every other option order event has, so its orders are in
-- the same hub, keyed on optionID.
--
-- hub_option_order, the hub of the order family, is defined in
-- 03_option_silver_hive.sql, where it has always been. Its key was changed
-- with this model: see the note there.
--
-- The five simple option quote events (MONQ, MORQ, MOQR, MOQC, MOQM) were
-- retired by v4.2.0 and are not in this model. The older tables
-- link_option_event and sat_option_event_state still list them.
--
-- The reporter. CATReporterIMID is optional on every event (Section 2.4.1.1).
-- The event links carry the IMID the record was reported under, from the event
-- when given and from the file otherwise, and its key in hub_cat_reporter.
--
-- A request for quote: link_option_order_rfq points at hub_rfq, which the
-- multi-leg model defines. The New Option Order event (MONO) carries RFQID.
--
-- The side details of a trade (buyDetails, sellDetails) and of an order
-- fulfillment (clientDetails, firmDetails) are satellites with one row per
-- side given. Aggregated orders are kept as reported, in a JSON column.
--
-- The event satellites point to hub_option_instrument, the option the optionID
-- names. Their columns are the fields of the family's event tables, from
-- primary-sources/cat_im_option_field_requirements.csv, with the data types
-- the specification gives them, under the names the equity model gives the
-- same fields.
--
-- Nothing loads these tables, and no Gold table or notebook reads them yet.
--
-- Hive has no constraints: keys, NOT NULL and the event-code lists are in comments.


CREATE TABLE IF NOT EXISTS silver.hub_option_trade (
 option_trade_hk STRING COMMENT 'SHA-256(tradeKeyDate || CATReporterIMID || optionID || tradeID)',
 option_trade_bk_tradeID STRING,
 option_trade_bk_keyDate TIMESTAMP COMMENT 'CAT tradeKeyDate, a timestamp',
 option_trade_bk_optionID STRING COMMENT 'CAT optionID, the OSI symbol of the option',
 option_trade_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Simple option trades. Business key is (tradeKeyDate, CATReporterIMID, optionID, tradeID), the Trade Key of CAT IM Section 5.1.');


CREATE TABLE IF NOT EXISTS silver.hub_option_fulfillment (
 option_fulfillment_hk STRING COMMENT 'SHA-256(fillKeyDate || CATReporterIMID || optionID || fulfillmentID)',
 option_fulfillment_bk_fulfillmentID STRING,
 option_fulfillment_bk_keyDate TIMESTAMP COMMENT 'CAT fillKeyDate, a timestamp',
 option_fulfillment_bk_optionID STRING COMMENT 'CAT optionID, the OSI symbol of the option',
 option_fulfillment_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Simple option order fulfillments. Business key is (fillKeyDate, CATReporterIMID, optionID, fulfillmentID), the Fulfillment Key of CAT IM Section 5.1.');


CREATE TABLE IF NOT EXISTS silver.hub_option_allocation (
 option_allocation_hk STRING COMMENT 'SHA-256(allocationKeyDate || CATReporterIMID || optionID || allocationID)',
 option_allocation_bk_allocationID STRING,
 option_allocation_bk_keyDate TIMESTAMP COMMENT 'CAT allocationKeyDate, a timestamp',
 option_allocation_bk_optionID STRING COMMENT 'CAT optionID, the OSI symbol of the option',
 option_allocation_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Simple option post-trade allocations. Business key is (allocationKeyDate, CATReporterIMID, optionID, allocationID), the Allocation Key of CAT IM Section 5.1.');


CREATE TABLE IF NOT EXISTS silver.link_option_order_event (
 option_order_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 option_order_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MONO,MONOS,MOOR,MOMR,MOCR,MOORS,MOMRS,MOCRS,MOOA,MOIR,MOIM,MOIC,MOIMR,MOICR,MOCO,MOCOM,MOCOC,MOOM,MOOMS,MOOMR,MOOJ,MOOC,MOOCR,MOOE',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 24 simple option order events of CAT IM Section 5.1 (MONO to MOOE). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_option_trade_event (
 option_trade_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 option_trade_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MOOT',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for the one simple option trade event of CAT IM Section 5.1 (MOOT). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_option_fulfillment_event (
 option_fulfillment_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 option_fulfillment_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MOOF,MOOFS,MOFA',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 3 simple option fulfillment events of CAT IM Section 5.1 (MOOF to MOFA). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_option_allocation_event (
 option_allocation_event_hk STRING COMMENT 'SHA-256(event_date || cat_reporter_imid || firmROEID)',
 option_allocation_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID',
 event_code STRING COMMENT 'CHECK in MOPA,MOAA',
 event_timestamp TIMESTAMP COMMENT 'CAT eventTimestamp',
 cat_reporter_hk STRING COMMENT 'the reporter in hub_cat_reporter',
 cat_reporter_imid STRING COMMENT 'CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the 2 simple option allocation events of CAT IM Section 5.1 (MOPA to MOAA). One row per reported record.');


CREATE TABLE IF NOT EXISTS silver.link_option_order_rfq (
 option_order_rfq_hk STRING,
 option_order_hk STRING,
 rfq_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: A simple option order that responds to, or results from, a request for quote. From the RFQID of the New Option Order event.');


CREATE TABLE IF NOT EXISTS silver.sat_option_order_event_state (
 option_order_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 cat_reporter_imid_on_event STRING COMMENT 'CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise',
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag',
 manual_order_key_date TIMESTAMP COMMENT 'CAT manualOrderKeyDate',
 manual_order_id STRING COMMENT 'CAT manualOrderID',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp',
 dept_type STRING COMMENT 'CAT deptType',
 side STRING COMMENT 'CAT side',
 price DECIMAL(38, 18) COMMENT 'CAT price',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 min_qty DECIMAL(38, 18) COMMENT 'CAT minQty',
 order_type STRING COMMENT 'CAT orderType',
 time_in_force STRING COMMENT 'CAT timeInForce, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): IOC or DAY=20190528',
 trading_session STRING COMMENT 'CAT tradingSession',
 handling_instructions STRING COMMENT 'CAT handlingInstructions, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): AOK|DISP=10.00|DLVT=MM1@MM2',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 affiliate_flag BOOLEAN COMMENT 'CAT affiliateFlag',
 solicitation_flag BOOLEAN COMMENT 'CAT solicitationFlag',
 open_close_indicator STRING COMMENT 'CAT openCloseIndicator',
 representative_ind STRING COMMENT 'CAT representativeInd',
 rfq_id STRING COMMENT 'CAT RFQID',
 net_price DECIMAL(38, 18) COMMENT 'CAT netPrice',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 sender_imid STRING COMMENT 'CAT senderIMID',
 destination STRING COMMENT 'CAT destination',
 destination_type STRING COMMENT 'CAT destinationType',
 routed_order_id STRING COMMENT 'CAT routedOrderID',
 session STRING COMMENT 'CAT session',
 route_rejected_flag BOOLEAN COMMENT 'CAT routeRejectedFlag',
 exch_origin_code STRING COMMENT 'CAT exchOriginCode',
 multi_leg_ind BOOLEAN COMMENT 'CAT multiLegInd',
 paired_order_id STRING COMMENT 'CAT pairedOrderID',
 prior_routed_order_id STRING COMMENT 'CAT priorRoutedOrderID',
 dup_roid_cond BOOLEAN COMMENT 'CAT dupROIDCond',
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
 option_instrument_hk STRING COMMENT 'The option in hub_option_instrument that the optionID names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each simple option order event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_option_trade_event_state (
 option_trade_event_hk STRING,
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
 side_details_ind STRING COMMENT 'CAT sideDetailsInd',
 market_center_id STRING COMMENT 'CAT marketCenterID',
 multi_leg_ind BOOLEAN COMMENT 'CAT multiLegInd',
 clearing_firm BIGINT COMMENT 'CAT clearingFirm',
 option_instrument_hk STRING COMMENT 'The option in hub_option_instrument that the optionID names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each simple option trade event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_option_fulfillment_event_state (
 option_fulfillment_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 cat_reporter_imid_on_event STRING COMMENT 'CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise',
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 price DECIMAL(38, 18) COMMENT 'CAT price',
 fulfillment_link_type STRING COMMENT 'CAT fulfillmentLinkType',
 cancel_flag BOOLEAN COMMENT 'CAT cancelFlag',
 cancel_timestamp TIMESTAMP COMMENT 'CAT cancelTimestamp',
 prior_fill_key_date TIMESTAMP COMMENT 'CAT priorFillKeyDate',
 prior_fulfillment_id STRING COMMENT 'CAT priorFulfillmentID',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 option_instrument_hk STRING COMMENT 'The option in hub_option_instrument that the optionID names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each simple option fulfillment event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_option_allocation_event_state (
 option_allocation_event_hk STRING,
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
 correspondent_crd BIGINT COMMENT 'CAT correspondentCRD',
 new_order_fdid STRING COMMENT 'CAT newOrderFDID',
 allocation_instruction_time TIMESTAMP COMMENT 'CAT allocationInstructionTime',
 occ_clearing_member_id STRING COMMENT 'CAT occClearingMemberID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 prior_allocation_key_date TIMESTAMP COMMENT 'CAT priorAllocationKeyDate',
 prior_allocation_id STRING COMMENT 'CAT priorAllocationID',
 option_instrument_hk STRING COMMENT 'The option in hub_option_instrument that the optionID names. Resolved by the Silver loader',
 venue_hk STRING COMMENT 'The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader',
 account_hk STRING COMMENT 'The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader',
 desk_hk STRING COMMENT 'The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier',
 trader_hk STRING COMMENT 'The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each simple option allocation event, as reported. A correction or repair is a new row.');


CREATE TABLE IF NOT EXISTS silver.sat_option_trade_side (
 option_trade_event_hk STRING,
 detail_field STRING COMMENT 'the CAT field the details were given in: buyDetails or sellDetails',
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 order_key_date TIMESTAMP COMMENT 'CAT orderKeyDate',
 order_id STRING COMMENT 'CAT orderID',
 side STRING COMMENT 'CAT side',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 option_order_hk STRING COMMENT 'the order of this side in hub_option_order, when the details name one',
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite (multi-active): The Trade Side Details of a simple option trade event, one row per side given.');


CREATE TABLE IF NOT EXISTS silver.sat_option_fulfillment_side (
 option_fulfillment_event_hk STRING,
 detail_field STRING COMMENT 'the CAT field the details were given in: clientDetails or firmDetails',
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 order_key_date TIMESTAMP COMMENT 'CAT orderKeyDate',
 order_id STRING COMMENT 'CAT orderID',
 side STRING COMMENT 'CAT side',
 originating_imid STRING COMMENT 'CAT originatingIMID',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 quantity DECIMAL(38, 18) COMMENT 'CAT quantity',
 option_order_hk STRING COMMENT 'the order of this side in hub_option_order, when the details name one',
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite (multi-active): The Options Fulfillment Side Details of a simple option fulfillment event, one row per side given.');
