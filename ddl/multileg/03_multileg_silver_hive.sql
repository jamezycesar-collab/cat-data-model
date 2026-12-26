-- Multi-leg option Silver-layer DDL (Apache Hive).
-- Hive mirror of 01_multileg_silver_delta.sql.
-- Notes: Hive does not support PRIMARY KEY / FOREIGN KEY enforcement; constraints
-- are documented as comments only. No CHECK constraints either; enum values are
-- enforced upstream (DLT pipeline expectations).

CREATE TABLE IF NOT EXISTS silver.hub_multileg_order (
 multileg_order_hk STRING COMMENT 'PK SHA-256(orderKeyDate||orderID||CATReporterIMID)',
 multileg_order_bk_orderID STRING,
 multileg_order_bk_imid STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (multileg_order_bk_keyDate DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Multi-leg / complex option orders.');


CREATE TABLE IF NOT EXISTS silver.hub_multileg_leg (
 multileg_leg_hk STRING,
 multileg_order_hk STRING,
 leg_seq INT,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET;


CREATE TABLE IF NOT EXISTS silver.hub_multileg_quote (
 multileg_quote_hk STRING COMMENT 'SHA-256(quoteKeyDate || quoteID || CATReporterIMID || RFQID)',
 multileg_quote_bk_quoteID STRING,
 multileg_quote_bk_imid STRING,
 multileg_quote_bk_rfqID STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (multileg_quote_bk_keyDate DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Multi-leg quotes. Business key is (quoteID, quoteKeyDate, CATReporterIMID, RFQID), the Quote Key of CAT IM Section 5.2.8.');


CREATE TABLE IF NOT EXISTS silver.hub_rfq (
 rfq_hk STRING COMMENT 'SHA-256(RFQID)',
 rfq_bk STRING COMMENT 'CAT RFQID, as reported',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Requests for quote and other solicitations. Business key is (rfq_bk), the RFQID as reported on CAT order and quote events. The specification does not state how widely an RFQID is unique.');


CREATE TABLE IF NOT EXISTS silver.link_multileg_order_leg (
 multileg_order_leg_hk STRING,
 multileg_order_hk STRING,
 multileg_leg_hk STRING,
 instrument_hk STRING,
 leg_side STRING,
 leg_open_close_indicator STRING,
 leg_ratio DECIMAL(10, 4),
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET;


CREATE TABLE IF NOT EXISTS silver.link_multileg_event (
 multileg_event_hk STRING,
 multileg_order_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record',
 event_code STRING COMMENT 'CHECK in MLNO,MLOR,MLMR,MLCR,MLOA,MLIR,MLIM,MLIC,MLIMR,MLICR,MLCO,MLCOM,MLCOC,MLOM,MLOMR,MLOC,MLOCR,MLOS,MLOE',
 event_timestamp TIMESTAMP,
 event_type_hk STRING,
 venue_hk STRING,
 sender_party_hk STRING,
 receiver_party_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET;


CREATE TABLE IF NOT EXISTS silver.link_multileg_quote_event (
 multileg_quote_event_hk STRING,
 multileg_quote_hk STRING,
 firm_roe_id STRING COMMENT 'CAT firmROEID of the record',
 event_code STRING COMMENT 'CHECK in MLNQ,MLRQ,MLQS,MLQR,MLQC,MLQM',
 event_timestamp TIMESTAMP,
 venue_hk STRING,
 sender_party_hk STRING,
 receiver_party_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: First-class event for each of the six multi-leg quote events (CAT IM Section 5.2.8). A quote event belongs to a quote, not to an order.');


CREATE TABLE IF NOT EXISTS silver.link_multileg_order_rfq (
 multileg_order_rfq_hk STRING,
 multileg_order_hk STRING,
 rfq_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: A multi-leg order that responds to, or results from, a request for quote. From the RFQID of the Multi-Leg New Order event.');


CREATE TABLE IF NOT EXISTS silver.link_multileg_quote_rfq (
 multileg_quote_rfq_hk STRING,
 multileg_quote_hk STRING,
 rfq_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Link: A multi-leg quote and the request for quote it responds to. From the RFQID every multi-leg quote event carries.');


CREATE TABLE IF NOT EXISTS silver.link_multileg_child_order (
 multileg_child_order_hk STRING,
 parent_multileg_order_hk STRING,
 child_multileg_order_hk STRING,
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_order_state (
 multileg_order_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 order_status STRING,
 order_quantity DECIMAL(38, 18),
 limit_price DECIMAL(38, 18),
 net_price DECIMAL(38, 18),
 time_in_force STRING,
 handling_instructions STRING,
 representative_ind BOOLEAN,
 aggregated_orders_json STRING,
 record_source STRING
)
STORED AS PARQUET;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_leg_state (
 multileg_leg_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 leg_quantity DECIMAL(38, 18),
 leg_price DECIMAL(38, 18),
 leg_open_close STRING,
 leg_ratio DECIMAL(10, 4),
 leg_status STRING,
 leg_ref_id STRING COMMENT 'CAT legRefID',
 leg_symbol STRING COMMENT 'CAT symbol of an equity leg',
 leg_option_id STRING COMMENT 'CAT optionID of an option leg',
 record_source STRING
)
STORED AS PARQUET;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_event_state (
 multileg_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 event_qty DECIMAL(38, 18),
 event_price DECIMAL(38, 18),
 route_dest_imid STRING,
 rejected_flag BOOLEAN,
 cancel_reason STRING,
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 underlying STRING COMMENT 'CAT underlying',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag',
 manual_order_key_date TIMESTAMP COMMENT 'CAT manualOrderKeyDate',
 manual_order_id STRING COMMENT 'CAT manualOrderID',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp',
 dept_type STRING COMMENT 'CAT deptType',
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
 representative_ind STRING COMMENT 'CAT representativeInd',
 solicitation_flag BOOLEAN COMMENT 'CAT solicitationFlag',
 rfq_id STRING COMMENT 'CAT RFQID',
 number_of_legs INT COMMENT 'CAT numberOfLegs',
 price_type STRING COMMENT 'CAT priceType',
 sender_imid STRING COMMENT 'CAT senderIMID',
 destination STRING COMMENT 'CAT destination',
 destination_type STRING COMMENT 'CAT destinationType',
 routed_order_id STRING COMMENT 'CAT routedOrderID',
 session STRING COMMENT 'CAT session',
 route_rejected_flag BOOLEAN COMMENT 'CAT routeRejectedFlag',
 exch_origin_code STRING COMMENT 'CAT exchOriginCode',
 paired_order_id STRING COMMENT 'CAT pairedOrderID',
 originating_imid STRING COMMENT 'CAT originatingIMID',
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
 leaves_qty DECIMAL(38, 18) COMMENT 'CAT leavesQty',
 request_timestamp TIMESTAMP COMMENT 'CAT requestTimestamp',
 prior_desk_order_id STRING COMMENT 'CAT priorDeskOrderID',
 trigger_price DECIMAL(38, 18) COMMENT 'CAT triggerPrice',
 aggregated_orders_json STRING COMMENT 'CAT aggregatedOrders, held as the JSON text of the array of orders, as reported',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_quote_event_state (
 multileg_quote_event_hk STRING,
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 action_type STRING COMMENT 'CAT actionType',
 error_roe_id STRING COMMENT 'CAT errorROEID',
 underlying STRING COMMENT 'CAT underlying',
 only_one_quote_flag BOOLEAN COMMENT 'CAT onlyOneQuoteFlag',
 bid_price DECIMAL(38, 18) COMMENT 'CAT bidPrice',
 bid_qty DECIMAL(38, 18) COMMENT 'CAT bidQty',
 ask_price DECIMAL(38, 18) COMMENT 'CAT askPrice',
 ask_qty DECIMAL(38, 18) COMMENT 'CAT askQty',
 firm_designated_id STRING COMMENT 'CAT firmDesignatedID',
 account_holder_type STRING COMMENT 'CAT accountHolderType',
 number_of_legs INT COMMENT 'CAT numberOfLegs',
 rfq_id STRING COMMENT 'CAT RFQID',
 rfq_flag BOOLEAN COMMENT 'CAT RFQFlag',
 quote_price_type STRING COMMENT 'CAT quotePriceType',
 valid_until_duration DECIMAL(38, 18) COMMENT 'CAT validUntilDuration',
 sender_imid STRING COMMENT 'CAT senderIMID',
 destination STRING COMMENT 'CAT destination',
 routed_quote_id STRING COMMENT 'CAT routedQuoteID',
 dup_roid_cond BOOLEAN COMMENT 'CAT dupROIDCond',
 quote_rejected_flag BOOLEAN COMMENT 'CAT quoteRejectedFlag',
 destination_type STRING COMMENT 'CAT destinationType',
 received_quote_id STRING COMMENT 'CAT receivedQuoteID',
 receiver_imid STRING COMMENT 'CAT receiverIMID',
 sender_type STRING COMMENT 'CAT senderType',
 prior_quote_key_date TIMESTAMP COMMENT 'CAT priorQuoteKeyDate',
 prior_quote_id STRING COMMENT 'CAT priorQuoteID',
 raw_payload_json STRING,
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite: The CAT fields of each multi-leg quote event, as reported.');


CREATE TABLE IF NOT EXISTS silver.sat_multileg_quote_leg (
 multileg_quote_event_hk STRING,
 leg_seq INT COMMENT 'the leg index n in the CAT legDetails array',
 load_dts TIMESTAMP,
 load_end_dts TIMESTAMP,
 hash_diff STRING,
 leg_ref_id STRING COMMENT 'CAT legRefID',
 leg_symbol STRING COMMENT 'CAT symbol of an equity leg',
 leg_option_id STRING COMMENT 'CAT optionID of an option leg',
 leg_side STRING COMMENT 'CAT side',
 leg_ratio_quantity DECIMAL(38, 18) COMMENT 'CAT legRatioQuantity',
 record_source STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Satellite (multi-active): The legs of a multi-leg quote event, one row per leg.');
