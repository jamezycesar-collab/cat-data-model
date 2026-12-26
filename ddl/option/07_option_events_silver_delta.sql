-- Simple-option event Silver-layer DDL (Delta Lake / Databricks).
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
-- 01_option_silver_delta.sql, where it has always been. Its key was changed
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


CREATE TABLE IF NOT EXISTS silver.hub_option_trade (
 option_trade_hk STRING NOT NULL, -- SHA-256(tradeKeyDate || CATReporterIMID || optionID || tradeID)
 option_trade_bk_tradeID STRING NOT NULL,
 option_trade_bk_keyDate TIMESTAMP NOT NULL, -- CAT tradeKeyDate, a timestamp
 option_trade_bk_optionID STRING NOT NULL, -- CAT optionID, the OSI symbol of the option
 option_trade_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_option_trade PRIMARY KEY (option_trade_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Simple option trades. Business key is (tradeKeyDate, CATReporterIMID, optionID, tradeID), the Trade Key of CAT IM Section 5.1.';


CREATE TABLE IF NOT EXISTS silver.hub_option_fulfillment (
 option_fulfillment_hk STRING NOT NULL, -- SHA-256(fillKeyDate || CATReporterIMID || optionID || fulfillmentID)
 option_fulfillment_bk_fulfillmentID STRING NOT NULL,
 option_fulfillment_bk_keyDate TIMESTAMP NOT NULL, -- CAT fillKeyDate, a timestamp
 option_fulfillment_bk_optionID STRING NOT NULL, -- CAT optionID, the OSI symbol of the option
 option_fulfillment_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_option_fulfillment PRIMARY KEY (option_fulfillment_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Simple option order fulfillments. Business key is (fillKeyDate, CATReporterIMID, optionID, fulfillmentID), the Fulfillment Key of CAT IM Section 5.1.';


CREATE TABLE IF NOT EXISTS silver.hub_option_allocation (
 option_allocation_hk STRING NOT NULL, -- SHA-256(allocationKeyDate || CATReporterIMID || optionID || allocationID)
 option_allocation_bk_allocationID STRING NOT NULL,
 option_allocation_bk_keyDate TIMESTAMP NOT NULL, -- CAT allocationKeyDate, a timestamp
 option_allocation_bk_optionID STRING NOT NULL, -- CAT optionID, the OSI symbol of the option
 option_allocation_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_option_allocation PRIMARY KEY (option_allocation_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Simple option post-trade allocations. Business key is (allocationKeyDate, CATReporterIMID, optionID, allocationID), the Allocation Key of CAT IM Section 5.1.';


CREATE TABLE IF NOT EXISTS silver.link_option_order_event (
 option_order_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 option_order_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MONO MONOS MOOR MOMR MOCR MOORS MOMRS MOCRS MOOA MOIR MOIM MOIC MOIMR MOICR MOCO MOCOM MOCOC MOOM MOOMS MOOMR MOOJ MOOC MOOCR MOOE
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_option_order_event PRIMARY KEY (option_order_event_hk),
 CONSTRAINT fk_link_opoe_order FOREIGN KEY (option_order_hk)
 REFERENCES silver.hub_option_order (option_order_hk),
 CONSTRAINT fk_link_opoe_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_opoe_code CHECK (event_code IN (
 'MONO','MONOS','MOOR','MOMR','MOCR','MOORS','MOMRS','MOCRS','MOOA','MOIR',
 'MOIM','MOIC','MOIMR','MOICR','MOCO','MOCOM','MOCOC','MOOM','MOOMS','MOOMR',
 'MOOJ','MOOC','MOOCR','MOOE'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 24 simple option order events of CAT IM Section 5.1 (MONO to MOOE). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_trade_event (
 option_trade_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 option_trade_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MOOT
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_option_trade_event PRIMARY KEY (option_trade_event_hk),
 CONSTRAINT fk_link_opte_trade FOREIGN KEY (option_trade_hk)
 REFERENCES silver.hub_option_trade (option_trade_hk),
 CONSTRAINT fk_link_opte_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_opte_code CHECK (event_code IN (
 'MOOT'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for the one simple option trade event of CAT IM Section 5.1 (MOOT). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_fulfillment_event (
 option_fulfillment_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 option_fulfillment_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MOOF MOOFS MOFA
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_option_fulfillment_event PRIMARY KEY (option_fulfillment_event_hk),
 CONSTRAINT fk_link_opfe_fulfillment FOREIGN KEY (option_fulfillment_hk)
 REFERENCES silver.hub_option_fulfillment (option_fulfillment_hk),
 CONSTRAINT fk_link_opfe_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_opfe_code CHECK (event_code IN (
 'MOOF','MOOFS','MOFA'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 3 simple option fulfillment events of CAT IM Section 5.1 (MOOF to MOFA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_allocation_event (
 option_allocation_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 option_allocation_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MOPA MOAA
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_option_allocation_event PRIMARY KEY (option_allocation_event_hk),
 CONSTRAINT fk_link_opae_allocation FOREIGN KEY (option_allocation_hk)
 REFERENCES silver.hub_option_allocation (option_allocation_hk),
 CONSTRAINT fk_link_opae_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_opae_code CHECK (event_code IN (
 'MOPA','MOAA'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 2 simple option allocation events of CAT IM Section 5.1 (MOPA to MOAA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_order_rfq (
 option_order_rfq_hk STRING NOT NULL,
 option_order_hk STRING NOT NULL,
 rfq_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_option_order_rfq PRIMARY KEY (option_order_rfq_hk),
 CONSTRAINT fk_link_oporfq_order FOREIGN KEY (option_order_hk)
 REFERENCES silver.hub_option_order (option_order_hk),
 CONSTRAINT fk_link_oporfq_rfq FOREIGN KEY (rfq_hk)
 REFERENCES silver.hub_rfq (rfq_hk)
)
USING DELTA
COMMENT 'DV2 Link: A simple option order that responds to, or results from, a request for quote. From the RFQID of the New Option Order event.';


CREATE TABLE IF NOT EXISTS silver.sat_option_order_event_state (
 option_order_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 cat_reporter_imid_on_event STRING, -- CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 manual_flag BOOLEAN, -- CAT manualFlag
 manual_order_key_date TIMESTAMP, -- CAT manualOrderKeyDate
 manual_order_id STRING, -- CAT manualOrderID
 electronic_dup_flag BOOLEAN, -- CAT electronicDupFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 dept_type STRING, -- CAT deptType
 side STRING, -- CAT side
 price DECIMAL(38, 18), -- CAT price
 quantity DECIMAL(38, 18), -- CAT quantity
 min_qty DECIMAL(38, 18), -- CAT minQty
 order_type STRING, -- CAT orderType
 time_in_force STRING, -- CAT timeInForce, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): IOC or DAY=20190528
 trading_session STRING, -- CAT tradingSession
 handling_instructions STRING, -- CAT handlingInstructions, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): AOK|DISP=10.00|DLVT=MM1@MM2
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 affiliate_flag BOOLEAN, -- CAT affiliateFlag
 solicitation_flag BOOLEAN, -- CAT solicitationFlag
 open_close_indicator STRING, -- CAT openCloseIndicator
 representative_ind STRING, -- CAT representativeInd
 rfq_id STRING, -- CAT RFQID
 net_price DECIMAL(38, 18), -- CAT netPrice
 originating_imid STRING, -- CAT originatingIMID
 sender_imid STRING, -- CAT senderIMID
 destination STRING, -- CAT destination
 destination_type STRING, -- CAT destinationType
 routed_order_id STRING, -- CAT routedOrderID
 session STRING, -- CAT session
 route_rejected_flag BOOLEAN, -- CAT routeRejectedFlag
 exch_origin_code STRING, -- CAT exchOriginCode
 multi_leg_ind BOOLEAN, -- CAT multiLegInd
 paired_order_id STRING, -- CAT pairedOrderID
 prior_routed_order_id STRING, -- CAT priorRoutedOrderID
 dup_roid_cond BOOLEAN, -- CAT dupROIDCond
 cancel_qty DECIMAL(38, 18), -- CAT cancelQty
 receiver_imid STRING, -- CAT receiverIMID
 sender_type STRING, -- CAT senderType
 parent_order_key_date TIMESTAMP, -- CAT parentOrderKeyDate
 parent_order_id STRING, -- CAT parentOrderID
 receiving_desk_type STRING, -- CAT receivingDeskType
 desk_order_id STRING, -- CAT deskOrderID
 prior_order_key_date TIMESTAMP, -- CAT priorOrderKeyDate
 prior_order_id STRING, -- CAT priorOrderID
 initiator STRING, -- CAT initiator
 leaves_quantity DECIMAL(38, 18), -- CAT leavesQty
 request_timestamp TIMESTAMP, -- CAT requestTimestamp
 prior_desk_order_id STRING, -- CAT priorDeskOrderID
 trigger_price DECIMAL(38, 18), -- CAT triggerPrice
 aggregated_orders_json STRING, -- CAT aggregatedOrders, held as the JSON text of the array of orders, as reported
 option_instrument_hk STRING, -- The option in hub_option_instrument that the optionID names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_option_order_event PRIMARY KEY (option_order_event_hk, load_dts),
 CONSTRAINT fk_sat_opoe_event FOREIGN KEY (option_order_event_hk)
 REFERENCES silver.link_option_order_event (option_order_event_hk),
 CONSTRAINT fk_sat_opoe_instr FOREIGN KEY (option_instrument_hk)
 REFERENCES silver.hub_option_instrument (option_instrument_hk),
 CONSTRAINT fk_sat_opoe_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_opoe_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_opoe_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_opoe_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option order event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_trade_event_state (
 option_trade_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 cat_reporter_imid_on_event STRING, -- CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 manual_flag BOOLEAN, -- CAT manualFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 cancel_flag BOOLEAN, -- CAT cancelFlag
 cancel_timestamp TIMESTAMP, -- CAT cancelTimestamp
 quantity DECIMAL(38, 18), -- CAT quantity
 price DECIMAL(38, 18), -- CAT price
 capacity STRING, -- CAT capacity
 tape_trade_id STRING, -- CAT tapeTradeID
 side_details_ind STRING, -- CAT sideDetailsInd
 market_center_id STRING, -- CAT marketCenterID
 multi_leg_ind BOOLEAN, -- CAT multiLegInd
 clearing_firm BIGINT, -- CAT clearingFirm
 option_instrument_hk STRING, -- The option in hub_option_instrument that the optionID names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_option_trade_event PRIMARY KEY (option_trade_event_hk, load_dts),
 CONSTRAINT fk_sat_opte_event FOREIGN KEY (option_trade_event_hk)
 REFERENCES silver.link_option_trade_event (option_trade_event_hk),
 CONSTRAINT fk_sat_opte_instr FOREIGN KEY (option_instrument_hk)
 REFERENCES silver.hub_option_instrument (option_instrument_hk),
 CONSTRAINT fk_sat_opte_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_opte_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_opte_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_opte_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option trade event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_fulfillment_event_state (
 option_fulfillment_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 cat_reporter_imid_on_event STRING, -- CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 manual_flag BOOLEAN, -- CAT manualFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 quantity DECIMAL(38, 18), -- CAT quantity
 price DECIMAL(38, 18), -- CAT price
 fulfillment_link_type STRING, -- CAT fulfillmentLinkType
 cancel_flag BOOLEAN, -- CAT cancelFlag
 cancel_timestamp TIMESTAMP, -- CAT cancelTimestamp
 prior_fill_key_date TIMESTAMP, -- CAT priorFillKeyDate
 prior_fulfillment_id STRING, -- CAT priorFulfillmentID
 originating_imid STRING, -- CAT originatingIMID
 option_instrument_hk STRING, -- The option in hub_option_instrument that the optionID names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_option_fulfillment_event PRIMARY KEY (option_fulfillment_event_hk, load_dts),
 CONSTRAINT fk_sat_opfe_event FOREIGN KEY (option_fulfillment_event_hk)
 REFERENCES silver.link_option_fulfillment_event (option_fulfillment_event_hk),
 CONSTRAINT fk_sat_opfe_instr FOREIGN KEY (option_instrument_hk)
 REFERENCES silver.hub_option_instrument (option_instrument_hk),
 CONSTRAINT fk_sat_opfe_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_opfe_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_opfe_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_opfe_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option fulfillment event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_allocation_event_state (
 option_allocation_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 cat_reporter_imid_on_event STRING, -- CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 cancel_flag BOOLEAN, -- CAT cancelFlag
 cancel_timestamp TIMESTAMP, -- CAT cancelTimestamp
 quantity DECIMAL(38, 18), -- CAT quantity
 price DECIMAL(38, 18), -- CAT price
 side STRING, -- CAT side
 firm_designated_id STRING, -- CAT firmDesignatedID
 institution_flag BOOLEAN, -- CAT institutionFlag
 trade_date DATE, -- CAT tradeDate
 settlement_date DATE, -- CAT settlementDate
 allocation_type STRING, -- CAT allocationType
 correspondent_crd BIGINT, -- CAT correspondentCRD
 new_order_fdid STRING, -- CAT newOrderFDID
 allocation_instruction_time TIMESTAMP, -- CAT allocationInstructionTime
 occ_clearing_member_id STRING, -- CAT occClearingMemberID
 account_holder_type STRING, -- CAT accountHolderType
 prior_allocation_key_date TIMESTAMP, -- CAT priorAllocationKeyDate
 prior_allocation_id STRING, -- CAT priorAllocationID
 option_instrument_hk STRING, -- The option in hub_option_instrument that the optionID names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the option events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the option events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_option_allocation_event PRIMARY KEY (option_allocation_event_hk, load_dts),
 CONSTRAINT fk_sat_opae_event FOREIGN KEY (option_allocation_event_hk)
 REFERENCES silver.link_option_allocation_event (option_allocation_event_hk),
 CONSTRAINT fk_sat_opae_instr FOREIGN KEY (option_instrument_hk)
 REFERENCES silver.hub_option_instrument (option_instrument_hk),
 CONSTRAINT fk_sat_opae_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_opae_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_opae_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_opae_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option allocation event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_trade_side (
 option_trade_event_hk STRING NOT NULL,
 detail_field STRING NOT NULL, -- the CAT field the details were given in: buyDetails or sellDetails
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING, -- CAT side
 originating_imid STRING, -- CAT originatingIMID
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 option_order_hk STRING, -- the order of this side in hub_option_order, when the details name one
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_option_trade_side PRIMARY KEY (option_trade_event_hk, detail_field, load_dts),
 CONSTRAINT fk_sat_opts_event FOREIGN KEY (option_trade_event_hk)
 REFERENCES silver.link_option_trade_event (option_trade_event_hk),
 CONSTRAINT fk_sat_opts_order FOREIGN KEY (option_order_hk)
 REFERENCES silver.hub_option_order (option_order_hk)
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Trade Side Details of a simple option trade event, one row per side given.';


CREATE TABLE IF NOT EXISTS silver.sat_option_fulfillment_side (
 option_fulfillment_event_hk STRING NOT NULL,
 detail_field STRING NOT NULL, -- the CAT field the details were given in: clientDetails or firmDetails
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING, -- CAT side
 originating_imid STRING, -- CAT originatingIMID
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 quantity DECIMAL(38, 18), -- CAT quantity
 option_order_hk STRING, -- the order of this side in hub_option_order, when the details name one
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_option_fulfillment_side PRIMARY KEY (option_fulfillment_event_hk, detail_field, load_dts),
 CONSTRAINT fk_sat_opfs_event FOREIGN KEY (option_fulfillment_event_hk)
 REFERENCES silver.link_option_fulfillment_event (option_fulfillment_event_hk),
 CONSTRAINT fk_sat_opfs_order FOREIGN KEY (option_order_hk)
 REFERENCES silver.hub_option_order (option_order_hk)
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Options Fulfillment Side Details of a simple option fulfillment event, one row per side given.';
