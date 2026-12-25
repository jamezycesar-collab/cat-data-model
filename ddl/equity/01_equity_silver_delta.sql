-- Equity Silver-layer DDL (Delta Lake / Databricks).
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


CREATE TABLE IF NOT EXISTS silver.hub_equity_order (
 equity_order_hk STRING NOT NULL, -- SHA-256(orderKeyDate || CATReporterIMID || symbol || orderID)
 equity_order_bk_orderID STRING NOT NULL,
 equity_order_bk_keyDate TIMESTAMP NOT NULL, -- CAT orderKeyDate, a timestamp
 equity_order_bk_symbol STRING NOT NULL,
 equity_order_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_equity_order PRIMARY KEY (equity_order_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Equity orders. Business key is (orderKeyDate, CATReporterIMID, symbol, orderID), the Order Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_quote (
 equity_quote_hk STRING NOT NULL, -- SHA-256(quoteKeyDate || CATReporterIMID || symbol || quoteID)
 equity_quote_bk_quoteID STRING NOT NULL,
 equity_quote_bk_keyDate TIMESTAMP NOT NULL, -- CAT quoteKeyDate, a timestamp
 equity_quote_bk_symbol STRING NOT NULL,
 equity_quote_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_equity_quote PRIMARY KEY (equity_quote_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Equity quotes. Business key is (quoteKeyDate, CATReporterIMID, symbol, quoteID), the Quote Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_trade (
 equity_trade_hk STRING NOT NULL, -- SHA-256(tradeKeyDate || CATReporterIMID || symbol || tradeID)
 equity_trade_bk_tradeID STRING NOT NULL,
 equity_trade_bk_keyDate TIMESTAMP NOT NULL, -- CAT tradeKeyDate, a timestamp
 equity_trade_bk_symbol STRING NOT NULL,
 equity_trade_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_equity_trade PRIMARY KEY (equity_trade_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Equity trades. Business key is (tradeKeyDate, CATReporterIMID, symbol, tradeID), the Trade Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_fulfillment (
 equity_fulfillment_hk STRING NOT NULL, -- SHA-256(fillKeyDate || CATReporterIMID || symbol || fulfillmentID)
 equity_fulfillment_bk_fulfillmentID STRING NOT NULL,
 equity_fulfillment_bk_keyDate TIMESTAMP NOT NULL, -- CAT fillKeyDate, a timestamp
 equity_fulfillment_bk_symbol STRING NOT NULL,
 equity_fulfillment_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_equity_fulfillment PRIMARY KEY (equity_fulfillment_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Equity order fulfillments. Business key is (fillKeyDate, CATReporterIMID, symbol, fulfillmentID), the Fulfillment Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_allocation (
 equity_allocation_hk STRING NOT NULL, -- SHA-256(allocationKeyDate || CATReporterIMID || symbol || allocationID)
 equity_allocation_bk_allocationID STRING NOT NULL,
 equity_allocation_bk_keyDate TIMESTAMP NOT NULL, -- CAT allocationKeyDate, a timestamp
 equity_allocation_bk_symbol STRING NOT NULL,
 equity_allocation_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_equity_allocation PRIMARY KEY (equity_allocation_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Equity post-trade allocations. Business key is (allocationKeyDate, CATReporterIMID, symbol, allocationID), the Allocation Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.link_equity_order_event (
 equity_order_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 equity_order_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MENO MENOS MEOR MEMR MECR MEORS MEMRS MECRS MEOA MEIR MEIM MEIC MEIMR MEICR MECO MECOM MECOC MEOM MEOMS MEOMR MEOJ MEOC MEOCR MEOE
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_equity_order_event PRIMARY KEY (equity_order_event_hk),
 CONSTRAINT fk_link_eqoe_order FOREIGN KEY (equity_order_hk)
 REFERENCES silver.hub_equity_order (equity_order_hk),
 CONSTRAINT fk_link_eqoe_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_eqoe_code CHECK (event_code IN (
 'MENO','MENOS','MEOR','MEMR','MECR','MEORS','MEMRS','MECRS','MEOA','MEIR',
 'MEIM','MEIC','MEIMR','MEICR','MECO','MECOM','MECOC','MEOM','MEOMS','MEOMR',
 'MEOJ','MEOC','MEOCR','MEOE'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 24 equity order events of CAT IM Section 4 (MENO to MEOE). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_quote_event (
 equity_quote_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 equity_quote_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MENQ MENQS MERQ MERQS MEQR MEQC MEQM MEQS
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_equity_quote_event PRIMARY KEY (equity_quote_event_hk),
 CONSTRAINT fk_link_eqqe_quote FOREIGN KEY (equity_quote_hk)
 REFERENCES silver.hub_equity_quote (equity_quote_hk),
 CONSTRAINT fk_link_eqqe_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_eqqe_code CHECK (event_code IN (
 'MENQ','MENQS','MERQ','MERQS','MEQR','MEQC','MEQM','MEQS'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 8 equity quote events of CAT IM Section 4 (MENQ to MEQS). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_trade_event (
 equity_trade_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 equity_trade_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MEOT MEOTS
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_equity_trade_event PRIMARY KEY (equity_trade_event_hk),
 CONSTRAINT fk_link_eqte_trade FOREIGN KEY (equity_trade_hk)
 REFERENCES silver.hub_equity_trade (equity_trade_hk),
 CONSTRAINT fk_link_eqte_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_eqte_code CHECK (event_code IN (
 'MEOT','MEOTS'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 2 equity trade events of CAT IM Section 4 (MEOT to MEOTS). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_fulfillment_event (
 equity_fulfillment_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 equity_fulfillment_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MEOF MEOFS MEFA
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_equity_fulfillment_event PRIMARY KEY (equity_fulfillment_event_hk),
 CONSTRAINT fk_link_eqfe_fulfillment FOREIGN KEY (equity_fulfillment_hk)
 REFERENCES silver.hub_equity_fulfillment (equity_fulfillment_hk),
 CONSTRAINT fk_link_eqfe_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_eqfe_code CHECK (event_code IN (
 'MEOF','MEOFS','MEFA'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 3 equity fulfillment events of CAT IM Section 4 (MEOF to MEFA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_allocation_event (
 equity_allocation_event_hk STRING NOT NULL, -- SHA-256(event_date || cat_reporter_imid || firmROEID)
 equity_allocation_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record, unique for the Event Date and CAT Reporter IMID
 event_code STRING NOT NULL, -- CAT type: one of MEPA MEAA
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 event_date DATE NOT NULL, -- CAT Event Date, the date part of firmROEID
 cat_reporter_hk STRING NOT NULL, -- the reporter in hub_cat_reporter
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under: CATReporterIMID of the event when given, else of the file
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_equity_allocation_event PRIMARY KEY (equity_allocation_event_hk),
 CONSTRAINT fk_link_eqae_allocation FOREIGN KEY (equity_allocation_hk)
 REFERENCES silver.hub_equity_allocation (equity_allocation_hk),
 CONSTRAINT fk_link_eqae_reporter FOREIGN KEY (cat_reporter_hk)
 REFERENCES silver.hub_cat_reporter (cat_reporter_hk),
 CONSTRAINT chk_link_eqae_code CHECK (event_code IN (
 'MEPA','MEAA'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 2 equity allocation events of CAT IM Section 4 (MEPA to MEAA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_order_rfq (
 equity_order_rfq_hk STRING NOT NULL,
 equity_order_hk STRING NOT NULL,
 rfq_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_equity_order_rfq PRIMARY KEY (equity_order_rfq_hk),
 CONSTRAINT fk_link_eqorfq_order FOREIGN KEY (equity_order_hk)
 REFERENCES silver.hub_equity_order (equity_order_hk),
 CONSTRAINT fk_link_eqorfq_rfq FOREIGN KEY (rfq_hk)
 REFERENCES silver.hub_rfq (rfq_hk)
)
USING DELTA
COMMENT 'DV2 Link: An equity order that responds to, or results from, a request for quote. From the RFQID of the New Order event.';


CREATE TABLE IF NOT EXISTS silver.link_equity_quote_rfq (
 equity_quote_rfq_hk STRING NOT NULL,
 equity_quote_hk STRING NOT NULL,
 rfq_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_equity_quote_rfq PRIMARY KEY (equity_quote_rfq_hk),
 CONSTRAINT fk_link_eqqrfq_quote FOREIGN KEY (equity_quote_hk)
 REFERENCES silver.hub_equity_quote (equity_quote_hk),
 CONSTRAINT fk_link_eqqrfq_rfq FOREIGN KEY (rfq_hk)
 REFERENCES silver.hub_rfq (rfq_hk)
)
USING DELTA
COMMENT 'DV2 Link: An equity quote and the request for quote it responds to. From the RFQID of the quote events that carry one.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_order_event_state (
 equity_order_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 cat_reporter_imid_on_event STRING, -- CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 manual_flag BOOLEAN, -- CAT manualFlag
 electronic_dup_flag BOOLEAN, -- CAT electronicDupFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 manual_order_key_date TIMESTAMP, -- CAT manualOrderKeyDate
 manual_order_id STRING, -- CAT manualOrderID
 dept_type STRING, -- CAT deptType
 solicitation_flag BOOLEAN, -- CAT solicitationFlag
 rfq_id STRING, -- CAT RFQID
 side STRING, -- CAT side
 price DECIMAL(38, 18), -- CAT price
 quantity DECIMAL(38, 18), -- CAT quantity
 min_qty DECIMAL(38, 18), -- CAT minQty
 order_type STRING, -- CAT orderType
 time_in_force STRING, -- CAT timeInForce, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): IOC or DAY=20190528
 trading_session STRING, -- CAT tradingSession
 handling_instructions STRING, -- CAT handlingInstructions, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): AOK|DISP=10.00|DLVT=MM1@MM2
 cust_dsp_intr_flag BOOLEAN, -- CAT custDspIntrFlag
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 affiliate_flag BOOLEAN, -- CAT affiliateFlag
 info_barrier_id STRING, -- CAT infoBarrierID
 negotiated_trade_flag BOOLEAN, -- CAT negotiatedTradeFlag
 representative_ind STRING, -- CAT representativeInd
 seq_num STRING, -- CAT seqNum
 ats_display_ind STRING, -- CAT atsDisplayInd
 display_price DECIMAL(38, 18), -- CAT displayPrice
 working_price DECIMAL(38, 18), -- CAT workingPrice
 display_qty DECIMAL(38, 18), -- CAT displayQty
 ats_order_type STRING, -- CAT atsOrderType, held as the CSV text of the Array (CAT IM 2.5.1): PEG|midPEG
 nbb_price DECIMAL(38, 18), -- CAT nbbPrice
 nbb_qty DECIMAL(38, 18), -- CAT nbbQty
 nbo_price DECIMAL(38, 18), -- CAT nboPrice
 nbo_qty DECIMAL(38, 18), -- CAT nboQty
 nbbo_source STRING, -- CAT nbboSource
 nbbo_timestamp TIMESTAMP, -- CAT nbboTimestamp
 net_price DECIMAL(38, 18), -- CAT netPrice
 bfmm_flag BOOLEAN, -- CAT BFMMFlag
 originating_imid STRING, -- CAT originatingIMID
 sender_imid STRING, -- CAT senderIMID
 destination STRING, -- CAT destination
 destination_type STRING, -- CAT destinationType
 routed_order_id STRING, -- CAT routedOrderID
 session STRING, -- CAT session
 iso_ind STRING, -- CAT isoInd
 route_rejected_flag BOOLEAN, -- CAT routeRejectedFlag
 dup_roid_cond BOOLEAN, -- CAT dupROIDCond
 multi_leg_ind BOOLEAN, -- CAT multiLegInd
 paired_order_id STRING, -- CAT pairedOrderID
 quote_key_date TIMESTAMP, -- CAT quoteKeyDate
 quote_id STRING, -- CAT quoteID
 prior_routed_order_id STRING, -- CAT priorRoutedOrderID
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
 instrument_hk STRING, -- The instrument in hub_instrument that the symbol names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_equity_order_event PRIMARY KEY (equity_order_event_hk, load_dts),
 CONSTRAINT fk_sat_eqoe_event FOREIGN KEY (equity_order_event_hk)
 REFERENCES silver.link_equity_order_event (equity_order_event_hk),
 CONSTRAINT fk_sat_eqoe_instr FOREIGN KEY (instrument_hk)
 REFERENCES silver.hub_instrument (instrument_hk),
 CONSTRAINT fk_sat_eqoe_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_eqoe_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_eqoe_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_eqoe_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity order event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_quote_event_state (
 equity_quote_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 cat_reporter_imid_on_event STRING, -- CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 seq_num STRING, -- CAT seqNum
 only_one_quote_flag BOOLEAN, -- CAT onlyOneQuoteFlag
 bid_price DECIMAL(38, 18), -- CAT bidPrice
 bid_qty DECIMAL(38, 18), -- CAT bidQty
 ask_price DECIMAL(38, 18), -- CAT askPrice
 ask_qty DECIMAL(38, 18), -- CAT askQty
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 unsolicited_ind STRING, -- CAT unsolicitedInd
 unpriced_ind BOOLEAN, -- CAT unpricedInd
 manual_flag BOOLEAN, -- CAT manualFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 representative_quote_ind STRING, -- CAT representativeQuoteInd
 rfq_id STRING, -- CAT RFQID
 rfq_flag BOOLEAN, -- CAT RFQFlag
 bid_relative_price STRING, -- CAT bidRelativePrice
 ask_relative_price STRING, -- CAT askRelativePrice
 valid_until_duration DECIMAL(38, 18), -- CAT validUntilDuration
 sender_imid STRING, -- CAT senderIMID
 destination STRING, -- CAT destination
 routed_quote_id STRING, -- CAT routedQuoteID
 quote_rejected_flag BOOLEAN, -- CAT quoteRejectedFlag
 dup_roid_cond BOOLEAN, -- CAT dupROIDCond
 destination_type STRING, -- CAT destinationType
 session STRING, -- CAT session
 received_quote_id STRING, -- CAT receivedQuoteID
 receiver_imid STRING, -- CAT receiverIMID
 quote_wanted_ind STRING, -- CAT quoteWantedInd
 sender_type STRING, -- CAT senderType
 originating_imid STRING, -- CAT originatingIMID
 initiator STRING, -- CAT initiator
 prior_quote_key_date TIMESTAMP, -- CAT priorQuoteKeyDate
 prior_quote_id STRING, -- CAT priorQuoteID
 mp_status_code STRING, -- CAT mpStatusCode
 ask_aggregated_orders_json STRING, -- CAT askAggregatedOrders, as reported
 bid_aggregated_orders_json STRING, -- CAT bidAggregatedOrders, as reported
 instrument_hk STRING, -- The instrument in hub_instrument that the symbol names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_equity_quote_event PRIMARY KEY (equity_quote_event_hk, load_dts),
 CONSTRAINT fk_sat_eqqe_event FOREIGN KEY (equity_quote_event_hk)
 REFERENCES silver.link_equity_quote_event (equity_quote_event_hk),
 CONSTRAINT fk_sat_eqqe_instr FOREIGN KEY (instrument_hk)
 REFERENCES silver.hub_instrument (instrument_hk),
 CONSTRAINT fk_sat_eqqe_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_eqqe_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_eqqe_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_eqqe_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity quote event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_trade_event_state (
 equity_trade_event_hk STRING NOT NULL,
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
 market_center_id STRING, -- CAT marketCenterID
 side_details_ind STRING, -- CAT sideDetailsInd
 reporting_exception_code STRING, -- CAT reportingExceptionCode
 seq_num STRING, -- CAT seqNum
 nbb_price DECIMAL(38, 18), -- CAT nbbPrice
 nbb_qty DECIMAL(38, 18), -- CAT nbbQty
 nbo_price DECIMAL(38, 18), -- CAT nboPrice
 nbo_qty DECIMAL(38, 18), -- CAT nboQty
 nbbo_source STRING, -- CAT nbboSource
 nbbo_timestamp TIMESTAMP, -- CAT nbboTimestamp
 clearing_firm BIGINT, -- CAT clearingFirm
 counterparty STRING, -- CAT counterparty
 multi_leg_ind BOOLEAN, -- CAT multiLegInd
 info_barrier_id STRING, -- CAT infoBarrierID
 instrument_hk STRING, -- The instrument in hub_instrument that the symbol names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_equity_trade_event PRIMARY KEY (equity_trade_event_hk, load_dts),
 CONSTRAINT fk_sat_eqte_event FOREIGN KEY (equity_trade_event_hk)
 REFERENCES silver.link_equity_trade_event (equity_trade_event_hk),
 CONSTRAINT fk_sat_eqte_instr FOREIGN KEY (instrument_hk)
 REFERENCES silver.hub_instrument (instrument_hk),
 CONSTRAINT fk_sat_eqte_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_eqte_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_eqte_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_eqte_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity trade event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_fulfillment_event_state (
 equity_fulfillment_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 cat_reporter_imid_on_event STRING, -- CAT CATReporterIMID as given on the event. Optional: the file name carries it otherwise
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 manual_flag BOOLEAN, -- CAT manualFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 fulfillment_link_type STRING, -- CAT fulfillmentLinkType
 cancel_flag BOOLEAN, -- CAT cancelFlag
 cancel_timestamp TIMESTAMP, -- CAT cancelTimestamp
 quantity DECIMAL(38, 18), -- CAT quantity
 price DECIMAL(38, 18), -- CAT price
 capacity STRING, -- CAT capacity
 info_barrier_id STRING, -- CAT infoBarrierID
 prior_fill_key_date TIMESTAMP, -- CAT priorFillKeyDate
 prior_fulfillment_id STRING, -- CAT priorFulfillmentID
 originating_imid STRING, -- CAT originatingIMID
 instrument_hk STRING, -- The instrument in hub_instrument that the symbol names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_equity_fulfillment_event PRIMARY KEY (equity_fulfillment_event_hk, load_dts),
 CONSTRAINT fk_sat_eqfe_event FOREIGN KEY (equity_fulfillment_event_hk)
 REFERENCES silver.link_equity_fulfillment_event (equity_fulfillment_event_hk),
 CONSTRAINT fk_sat_eqfe_instr FOREIGN KEY (instrument_hk)
 REFERENCES silver.hub_instrument (instrument_hk),
 CONSTRAINT fk_sat_eqfe_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_eqfe_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_eqfe_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_eqfe_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity fulfillment event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_allocation_event_state (
 equity_allocation_event_hk STRING NOT NULL,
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
 dvp_custodian_id STRING, -- CAT DVPCustodianID
 correspondent_crd BIGINT, -- CAT correspondentCRD
 new_order_fdid STRING, -- CAT newOrderFDID
 allocation_instruction_time TIMESTAMP, -- CAT allocationInstructionTime
 account_holder_type STRING, -- CAT accountHolderType
 prior_allocation_key_date TIMESTAMP, -- CAT priorAllocationKeyDate
 prior_allocation_id STRING, -- CAT priorAllocationID
 instrument_hk STRING, -- The instrument in hub_instrument that the symbol names. Resolved by the Silver loader
 venue_hk STRING, -- The venue in hub_venue, where this version of the event names one. Resolved by the Silver loader
 account_hk STRING, -- The account in hub_account, where this version of the event names one by its firmDesignatedID. Resolved by the Silver loader
 desk_hk STRING, -- The desk in hub_desk the firm attributes the event to. Not a CAT field - the equity events carry no desk identifier
 trader_hk STRING, -- The trader in hub_trader the firm attributes the event to. Not a CAT field - the equity events carry no trader identifier
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_equity_allocation_event PRIMARY KEY (equity_allocation_event_hk, load_dts),
 CONSTRAINT fk_sat_eqae_event FOREIGN KEY (equity_allocation_event_hk)
 REFERENCES silver.link_equity_allocation_event (equity_allocation_event_hk),
 CONSTRAINT fk_sat_eqae_instr FOREIGN KEY (instrument_hk)
 REFERENCES silver.hub_instrument (instrument_hk),
 CONSTRAINT fk_sat_eqae_venue FOREIGN KEY (venue_hk)
 REFERENCES silver.hub_venue (venue_hk),
 CONSTRAINT fk_sat_eqae_account FOREIGN KEY (account_hk)
 REFERENCES silver.hub_account (account_hk),
 CONSTRAINT fk_sat_eqae_desk FOREIGN KEY (desk_hk)
 REFERENCES silver.hub_desk (desk_hk),
 CONSTRAINT fk_sat_eqae_trader FOREIGN KEY (trader_hk)
 REFERENCES silver.hub_trader (trader_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity allocation event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_trade_side (
 equity_trade_event_hk STRING NOT NULL,
 detail_field STRING NOT NULL, -- the CAT field the details were given in: buyDetails or sellDetails
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING, -- CAT side
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 originating_imid STRING, -- CAT originatingIMID
 bfmm_flag BOOLEAN, -- CAT BFMMFlag
 quantity DECIMAL(38, 18), -- CAT quantity
 equity_order_hk STRING, -- the order of this side in hub_equity_order, when the details name one
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_equity_trade_side PRIMARY KEY (equity_trade_event_hk, detail_field, load_dts),
 CONSTRAINT fk_sat_eqts_event FOREIGN KEY (equity_trade_event_hk)
 REFERENCES silver.link_equity_trade_event (equity_trade_event_hk),
 CONSTRAINT fk_sat_eqts_order FOREIGN KEY (equity_order_hk)
 REFERENCES silver.hub_equity_order (equity_order_hk)
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Trade Side Details of an equity trade event, one row per side given.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_fulfillment_side (
 equity_fulfillment_event_hk STRING NOT NULL,
 detail_field STRING NOT NULL, -- the CAT field the details were given in: clientDetails or firmDetails
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING, -- CAT side
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 originating_imid STRING, -- CAT originatingIMID
 quantity DECIMAL(38, 18), -- CAT quantity
 equity_order_hk STRING, -- the order of this side in hub_equity_order, when the details name one
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_equity_fulfillment_side PRIMARY KEY (equity_fulfillment_event_hk, detail_field, load_dts),
 CONSTRAINT fk_sat_eqfs_event FOREIGN KEY (equity_fulfillment_event_hk)
 REFERENCES silver.link_equity_fulfillment_event (equity_fulfillment_event_hk),
 CONSTRAINT fk_sat_eqfs_order FOREIGN KEY (equity_order_hk)
 REFERENCES silver.hub_equity_order (equity_order_hk)
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Fulfillment Side Details of an equity fulfillment event, one row per side given.';
