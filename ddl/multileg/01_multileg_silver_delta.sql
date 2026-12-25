-- Multi-leg option order Silver-layer DDL (Delta Lake / Databricks).
--
-- Adds Data Vault 2.0 hubs, links, and satellites to cover Section 5.2 of
-- the FINRA CAT IM Tech Specs (Multi-Leg / Complex Option Order Events).
--
-- The simple-option model already covers Section 5.1. Multi-leg orders
-- differ in three structural ways:
-- (1) A multi-leg order has 2..N legs, each carrying its own optionID,
-- side, and ratio. The leg list is part of the order's identity.
-- (2) Some legs may be equity (covered stock) - so a leg references
-- hub_instrument generically rather than an option-only hub.
-- (3) Quote, route, modify, cancel, and effective events are reported
-- at the multi-leg order level, not per leg.
--
-- Orders and quotes are separate processes with separate keys (CAT IM
-- Section 5.2): the 19 order events carry the Order Key, the 6 quote events
-- the Quote Key. The one field both carry is RFQID, so a request for quote is
-- what links them. Per-event requirements are in
-- primary-sources/cat_im_multileg_field_requirements.csv.
--
-- The DV2 pattern below adds:
-- hub_multileg_order - one hub per multi-leg order (the Order Key)
-- hub_multileg_leg - one hub per leg (composite of order + leg #)
-- hub_multileg_quote - one hub per multi-leg quote (the Quote Key)
-- hub_rfq - one hub per request for quote (RFQID as reported)
-- link_multileg_order_leg - relates multi-leg order to its legs and
-- their underlying instruments
-- link_multileg_event - first-class CAT event link for the 19 order events
-- link_multileg_quote_event - first-class CAT event link for the 6 quote events
-- link_multileg_order_rfq - an order and the RFQ it responds to
-- link_multileg_quote_rfq - a quote and the RFQ it responds to
-- link_multileg_child_order - parent multi-leg order to MLCO child
-- sat_multileg_order_state - SCD2 attributes of the multi-leg order
-- sat_multileg_leg_state - SCD2 attributes per leg
-- sat_multileg_event_state - per-event attributes, with the CAT fields of the order events
-- sat_multileg_quote_event_state - the CAT fields of the quote events
-- sat_multileg_quote_leg - the legs of a quote event (multi-active)


CREATE TABLE IF NOT EXISTS silver.hub_multileg_order (
 multileg_order_hk STRING NOT NULL, -- SHA-256(orderKeyDate || orderID || CATReporterIMID)
 multileg_order_bk_orderID STRING NOT NULL,
 multileg_order_bk_keyDate DATE NOT NULL,
 multileg_order_bk_imid STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_multileg_order PRIMARY KEY (multileg_order_hk)
)
USING DELTA
PARTITIONED BY (multileg_order_bk_keyDate)
COMMENT 'DV2 Hub: Multi-leg / complex option orders. Business key is (orderID, orderKeyDate, CATReporterIMID).';


CREATE TABLE IF NOT EXISTS silver.hub_multileg_leg (
 multileg_leg_hk STRING NOT NULL, -- SHA-256(multileg_order_hk || leg_seq)
 multileg_order_hk STRING NOT NULL,
 leg_seq INT NOT NULL, -- 1..N within the parent order
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_multileg_leg PRIMARY KEY (multileg_leg_hk),
 CONSTRAINT fk_hub_multileg_leg_order FOREIGN KEY (multileg_order_hk)
 REFERENCES silver.hub_multileg_order (multileg_order_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Individual legs of a multi-leg order.';


CREATE TABLE IF NOT EXISTS silver.hub_multileg_quote (
 multileg_quote_hk STRING NOT NULL, -- SHA-256(quoteKeyDate || quoteID || CATReporterIMID || RFQID)
 multileg_quote_bk_quoteID STRING NOT NULL,
 multileg_quote_bk_keyDate DATE NOT NULL,
 multileg_quote_bk_imid STRING NOT NULL,
 multileg_quote_bk_rfqID STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_multileg_quote PRIMARY KEY (multileg_quote_hk)
)
USING DELTA
PARTITIONED BY (multileg_quote_bk_keyDate)
COMMENT 'DV2 Hub: Multi-leg quotes. Business key is (quoteID, quoteKeyDate, CATReporterIMID, RFQID), the Quote Key of CAT IM Section 5.2.8.';


CREATE TABLE IF NOT EXISTS silver.hub_rfq (
 rfq_hk STRING NOT NULL, -- SHA-256(RFQID)
 rfq_bk STRING NOT NULL, -- CAT RFQID, as reported
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_rfq PRIMARY KEY (rfq_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Requests for quote and other solicitations. Business key is (rfq_bk), the RFQID as reported on CAT order and quote events. The specification does not state how widely an RFQID is unique.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_order_leg (
 multileg_order_leg_hk STRING NOT NULL,
 multileg_order_hk STRING NOT NULL,
 multileg_leg_hk STRING NOT NULL,
 instrument_hk STRING NOT NULL, -- the underlying / option for this leg
 leg_side STRING NOT NULL, -- BUY/SELL
 leg_open_close_indicator STRING, -- O / C / null for equity
 leg_ratio DECIMAL(10, 4),
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_multileg_order_leg PRIMARY KEY (multileg_order_leg_hk),
 CONSTRAINT fk_link_mlo_leg_order FOREIGN KEY (multileg_order_hk)
 REFERENCES silver.hub_multileg_order (multileg_order_hk),
 CONSTRAINT fk_link_mlo_leg_leg FOREIGN KEY (multileg_leg_hk)
 REFERENCES silver.hub_multileg_leg (multileg_leg_hk),
 CONSTRAINT fk_link_mlo_leg_instr FOREIGN KEY (instrument_hk)
 REFERENCES silver.hub_instrument (instrument_hk)
)
USING DELTA
COMMENT 'DV2 Link: Connects a multi-leg order to its legs and their underlying instruments.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_event (
 multileg_event_hk STRING NOT NULL,
 multileg_order_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record
 event_code STRING NOT NULL, -- one of the 19 multi-leg order events, MLNO to MLOE
 event_timestamp TIMESTAMP NOT NULL,
 event_type_hk STRING NOT NULL,
 venue_hk STRING,
 sender_party_hk STRING,
 receiver_party_hk STRING,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_multileg_event PRIMARY KEY (multileg_event_hk),
 CONSTRAINT fk_link_mle_order FOREIGN KEY (multileg_order_hk)
 REFERENCES silver.hub_multileg_order (multileg_order_hk),
 CONSTRAINT fk_link_mle_evtype FOREIGN KEY (event_type_hk)
 REFERENCES silver.hub_event_type (event_type_hk),
 CONSTRAINT chk_link_mle_code CHECK (event_code IN (
 'MLNO','MLOR','MLMR','MLCR','MLOA','MLIR','MLIM','MLIC','MLIMR','MLICR',
 'MLCO','MLCOM','MLCOC','MLOM','MLOMR','MLOC','MLOCR',
 'MLOS','MLOE'
 ))
)
USING DELTA
PARTITIONED BY (DATE(event_timestamp))
COMMENT 'DV2 Link: First-class event for each of the 19 multi-leg order events of CAT IM Section 5.2. The six quote events are in link_multileg_quote_event.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_quote_event (
 multileg_quote_event_hk STRING NOT NULL,
 multileg_quote_hk STRING NOT NULL,
 firm_roe_id STRING NOT NULL, -- CAT firmROEID of the record
 event_code STRING NOT NULL, -- one of MLNQ MLRQ MLQS MLQR MLQC MLQM
 event_timestamp TIMESTAMP NOT NULL,
 event_date DATE NOT NULL,
 venue_hk STRING,
 sender_party_hk STRING,
 receiver_party_hk STRING,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_multileg_quote_event PRIMARY KEY (multileg_quote_event_hk),
 CONSTRAINT fk_link_mlqe_quote FOREIGN KEY (multileg_quote_hk)
 REFERENCES silver.hub_multileg_quote (multileg_quote_hk),
 CONSTRAINT chk_link_mlqe_code CHECK (event_code IN (
 'MLNQ','MLRQ','MLQS','MLQR','MLQC','MLQM'
 ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the six multi-leg quote events (CAT IM Section 5.2.8). A quote event belongs to a quote, not to an order.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_order_rfq (
 multileg_order_rfq_hk STRING NOT NULL,
 multileg_order_hk STRING NOT NULL,
 rfq_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_multileg_order_rfq PRIMARY KEY (multileg_order_rfq_hk),
 CONSTRAINT fk_link_mlorfq_order FOREIGN KEY (multileg_order_hk)
 REFERENCES silver.hub_multileg_order (multileg_order_hk),
 CONSTRAINT fk_link_mlorfq_rfq FOREIGN KEY (rfq_hk)
 REFERENCES silver.hub_rfq (rfq_hk)
)
USING DELTA
COMMENT 'DV2 Link: A multi-leg order that responds to, or results from, a request for quote. From the RFQID of the Multi-Leg New Order event.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_quote_rfq (
 multileg_quote_rfq_hk STRING NOT NULL,
 multileg_quote_hk STRING NOT NULL,
 rfq_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_multileg_quote_rfq PRIMARY KEY (multileg_quote_rfq_hk),
 CONSTRAINT fk_link_mlqrfq_quote FOREIGN KEY (multileg_quote_hk)
 REFERENCES silver.hub_multileg_quote (multileg_quote_hk),
 CONSTRAINT fk_link_mlqrfq_rfq FOREIGN KEY (rfq_hk)
 REFERENCES silver.hub_rfq (rfq_hk)
)
USING DELTA
COMMENT 'DV2 Link: A multi-leg quote and the request for quote it responds to. From the RFQID every multi-leg quote event carries.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_child_order (
 multileg_child_order_hk STRING NOT NULL,
 parent_multileg_order_hk STRING NOT NULL,
 child_multileg_order_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_link_multileg_child PRIMARY KEY (multileg_child_order_hk),
 CONSTRAINT fk_link_mlc_parent FOREIGN KEY (parent_multileg_order_hk)
 REFERENCES silver.hub_multileg_order (multileg_order_hk),
 CONSTRAINT fk_link_mlc_child FOREIGN KEY (child_multileg_order_hk)
 REFERENCES silver.hub_multileg_order (multileg_order_hk)
)
USING DELTA
COMMENT 'DV2 Link: Parent / child relationship for multi-leg child orders (MLCO family).';


CREATE TABLE IF NOT EXISTS silver.sat_multileg_order_state (
 multileg_order_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 order_status STRING,
 order_quantity DECIMAL(38, 18),
 limit_price DECIMAL(38, 18),
 net_price DECIMAL(38, 18),
 time_in_force STRING,
 handling_instructions STRING,
 representative_ind BOOLEAN,
 aggregated_orders_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_multileg_order PRIMARY KEY (multileg_order_hk, load_dts),
 CONSTRAINT fk_sat_mlo_order FOREIGN KEY (multileg_order_hk)
 REFERENCES silver.hub_multileg_order (multileg_order_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: SCD2 attributes for the multi-leg order header (price/qty/status).';


CREATE TABLE IF NOT EXISTS silver.sat_multileg_leg_state (
 multileg_leg_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 leg_quantity DECIMAL(38, 18),
 leg_price DECIMAL(38, 18),
 leg_open_close STRING,
 leg_ratio DECIMAL(10, 4),
 leg_status STRING,
 leg_ref_id STRING, -- CAT legRefID
 leg_symbol STRING, -- CAT symbol of an equity leg
 leg_option_id STRING, -- CAT optionID of an option leg
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_multileg_leg PRIMARY KEY (multileg_leg_hk, load_dts),
 CONSTRAINT fk_sat_mll_leg FOREIGN KEY (multileg_leg_hk)
 REFERENCES silver.hub_multileg_leg (multileg_leg_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: SCD2 attributes per leg.';


CREATE TABLE IF NOT EXISTS silver.sat_multileg_event_state (
 multileg_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 event_qty DECIMAL(38, 18),
 event_price DECIMAL(38, 18),
 route_dest_imid STRING,
 rejected_flag BOOLEAN,
 cancel_reason STRING,
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 underlying STRING, -- CAT underlying
 manual_flag BOOLEAN, -- CAT manualFlag
 manual_order_key_date TIMESTAMP, -- CAT manualOrderKeyDate
 manual_order_id STRING, -- CAT manualOrderID
 electronic_dup_flag BOOLEAN, -- CAT electronicDupFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 dept_type STRING, -- CAT deptType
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
 representative_ind STRING, -- CAT representativeInd
 solicitation_flag BOOLEAN, -- CAT solicitationFlag
 rfq_id STRING, -- CAT RFQID
 number_of_legs INT, -- CAT numberOfLegs
 price_type STRING, -- CAT priceType
 sender_imid STRING, -- CAT senderIMID
 destination STRING, -- CAT destination
 destination_type STRING, -- CAT destinationType
 routed_order_id STRING, -- CAT routedOrderID
 session STRING, -- CAT session
 route_rejected_flag BOOLEAN, -- CAT routeRejectedFlag
 exch_origin_code STRING, -- CAT exchOriginCode
 paired_order_id STRING, -- CAT pairedOrderID
 originating_imid STRING, -- CAT originatingIMID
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
 leaves_qty DECIMAL(38, 18), -- CAT leavesQty
 request_timestamp TIMESTAMP, -- CAT requestTimestamp
 prior_desk_order_id STRING, -- CAT priorDeskOrderID
 trigger_price DECIMAL(38, 18), -- CAT triggerPrice
 aggregated_orders_json STRING, -- CAT aggregatedOrders, held as the JSON text of the array of orders, as reported
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_multileg_event PRIMARY KEY (multileg_event_hk, load_dts),
 CONSTRAINT fk_sat_mle_event FOREIGN KEY (multileg_event_hk)
 REFERENCES silver.link_multileg_event (multileg_event_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: Per-event attributes for multi-leg CAT events.';


CREATE TABLE IF NOT EXISTS silver.sat_multileg_quote_event_state (
 multileg_quote_event_hk STRING NOT NULL,
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 action_type STRING, -- CAT actionType
 error_roe_id STRING, -- CAT errorROEID
 underlying STRING, -- CAT underlying
 only_one_quote_flag BOOLEAN, -- CAT onlyOneQuoteFlag
 bid_price DECIMAL(38, 18), -- CAT bidPrice
 bid_qty DECIMAL(38, 18), -- CAT bidQty
 ask_price DECIMAL(38, 18), -- CAT askPrice
 ask_qty DECIMAL(38, 18), -- CAT askQty
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 number_of_legs INT, -- CAT numberOfLegs
 rfq_id STRING, -- CAT RFQID
 rfq_flag BOOLEAN, -- CAT RFQFlag
 quote_price_type STRING, -- CAT quotePriceType
 valid_until_duration DECIMAL(38, 18), -- CAT validUntilDuration
 sender_imid STRING, -- CAT senderIMID
 destination STRING, -- CAT destination
 routed_quote_id STRING, -- CAT routedQuoteID
 dup_roid_cond BOOLEAN, -- CAT dupROIDCond
 quote_rejected_flag BOOLEAN, -- CAT quoteRejectedFlag
 destination_type STRING, -- CAT destinationType
 received_quote_id STRING, -- CAT receivedQuoteID
 receiver_imid STRING, -- CAT receiverIMID
 sender_type STRING, -- CAT senderType
 prior_quote_key_date TIMESTAMP, -- CAT priorQuoteKeyDate
 prior_quote_id STRING, -- CAT priorQuoteID
 raw_payload_json STRING,
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_multileg_quote_event PRIMARY KEY (multileg_quote_event_hk, load_dts),
 CONSTRAINT fk_sat_mlqe_event FOREIGN KEY (multileg_quote_event_hk)
 REFERENCES silver.link_multileg_quote_event (multileg_quote_event_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each multi-leg quote event, as reported.';


CREATE TABLE IF NOT EXISTS silver.sat_multileg_quote_leg (
 multileg_quote_event_hk STRING NOT NULL,
 leg_seq INT NOT NULL, -- the leg index n in the CAT legDetails array
 load_dts TIMESTAMP NOT NULL,
 load_end_dts TIMESTAMP,
 hash_diff STRING NOT NULL,
 leg_ref_id STRING, -- CAT legRefID
 leg_symbol STRING, -- CAT symbol of an equity leg
 leg_option_id STRING, -- CAT optionID of an option leg
 leg_side STRING, -- CAT side
 leg_ratio_quantity DECIMAL(38, 18), -- CAT legRatioQuantity
 record_source STRING NOT NULL,
 CONSTRAINT pk_sat_multileg_quote_leg PRIMARY KEY (multileg_quote_event_hk, leg_seq, load_dts),
 CONSTRAINT fk_sat_mlql_event FOREIGN KEY (multileg_quote_event_hk)
 REFERENCES silver.link_multileg_quote_event (multileg_quote_event_hk)
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The legs of a multi-leg quote event, one row per leg.';
