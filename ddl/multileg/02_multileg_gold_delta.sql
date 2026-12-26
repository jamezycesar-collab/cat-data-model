-- Multi-leg option Gold-layer DDL (Delta Lake / Databricks).
--
-- Orders and quotes are separate processes with separate keys (CAT IM Tech
-- Specs v4.1.0r15, Section 5.2), so each has its own fact:
-- fact_multileg_order_events - one row per multi-leg order event (19 codes, the Order Key)
-- fact_multileg_order_legs - one row per leg of an order event
-- fact_multileg_quote_events - one row per multi-leg quote event (6 codes, the Quote Key)
-- fact_multileg_quote_legs - one row per leg of a quote event
-- dim_rfq - the request for quote, which is what links the two
-- dim_multileg_strategy - known strategy types (vertical, calendar, butterfly, condor, custom)
--
-- NOT NULL is kept for what every event of the fact carries. A field that only
-- some events must carry has a CHECK naming those events. Both are generated
-- from primary-sources/cat_im_multileg_field_requirements.csv.
--
-- Fills of a multi-leg order are reported at the leg level as simple Order
-- Fulfillment events and are not in these facts.


CREATE TABLE IF NOT EXISTS gold.dim_multileg_strategy (
 multileg_strategy_sk BIGINT GENERATED ALWAYS AS IDENTITY,
 multileg_strategy_bk STRING NOT NULL,
 strategy_name STRING NOT NULL,
 leg_count_min INT NOT NULL,
 leg_count_max INT NOT NULL,
 description STRING,
 effective_dts TIMESTAMP NOT NULL,
 end_dts TIMESTAMP NOT NULL,
 is_current BOOLEAN NOT NULL,
 CONSTRAINT pk_dim_multileg_strategy PRIMARY KEY (multileg_strategy_sk)
)
USING DELTA
COMMENT 'Gold dim: known multi-leg option strategies. SCD2.';


CREATE TABLE IF NOT EXISTS gold.dim_rfq (
 dim_rfq_sk BIGINT NOT NULL, -- Surrogate key: 64-bit hash of rfq_id, set by the pipeline
 rfq_id STRING NOT NULL, -- CAT RFQID, as reported
 dv2_source_hk STRING NOT NULL, -- hash key of silver.hub_rfq
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 CONSTRAINT pk_dim_rfq PRIMARY KEY (dim_rfq_sk)
)
USING DELTA
COMMENT 'Gold dim: requests for quote and other solicitations, one row per RFQID as reported. It is what links multi-leg quotes to multi-leg orders: the specification gives a quote and an order no other field in common.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_order_events (
 multileg_order_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- date of event_timestamp, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 venue_sk BIGINT, -- FK to dim_venue
 event_type_sk INT NOT NULL, -- FK to dim_event_type
 instrument_sk BIGINT, -- FK to dim_instrument, the legs carry the instruments
 trader_sk BIGINT,
 desk_sk BIGINT,
 account_sk BIGINT,
 multileg_strategy_sk BIGINT, -- FK to dim_multileg_strategy
 rfq_sk BIGINT, -- FK to dim_rfq, set where the event carries an RFQID
 firm_roe_id STRING NOT NULL, -- CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)
 action_type STRING NOT NULL, -- CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)
 error_roe_id STRING, -- CAT errorROEID, required when action_type is RPR
 cat_event_code STRING NOT NULL, -- CAT type: the event code
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID, part of the key below
 order_key_date TIMESTAMP NOT NULL, -- CAT orderKeyDate, with cat_reporter_imid and cat_order_id, the Order Key
 cat_order_id STRING NOT NULL, -- CAT orderID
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
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_mloe PRIMARY KEY (multileg_order_event_sk),
 CONSTRAINT fk_fact_mloe_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_mloe_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_mloe_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_mloe_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT fk_fact_mloe_rfq FOREIGN KEY (rfq_sk)
 REFERENCES gold.dim_rfq (dim_rfq_sk),
 CONSTRAINT fk_fact_mloe_strategy FOREIGN KEY (multileg_strategy_sk)
 REFERENCES gold.dim_multileg_strategy (multileg_strategy_sk),
 CONSTRAINT chk_fact_mloe_code CHECK (cat_event_code IN (
 'MLNO','MLOR','MLMR','MLCR','MLOA','MLIR','MLIM','MLIC','MLIMR','MLICR',
 'MLCO','MLCOM','MLCOC','MLOM','MLOMR','MLOC','MLOCR','MLOS','MLOE'
 )),
 CONSTRAINT chk_fact_mloe_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_mloe_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_mloe_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_mloe_req_manual_flag CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLCR', 'MLOA', 'MLIR', 'MLIM', 'MLIC', 'MLIMR', 'MLICR', 'MLOM', 'MLOMR', 'MLOC', 'MLOCR', 'MLOS') OR manual_flag IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_electronic_dup_flag CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLOA', 'MLOM') OR electronic_dup_flag IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_dept_type CHECK (cat_event_code NOT IN ('MLNO', 'MLOA', 'MLIR', 'MLIM', 'MLIMR') OR dept_type IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_quantity CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR quantity IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_order_type CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR order_type IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_time_in_force CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR time_in_force IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_trading_session CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR trading_session IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_firm_designated_id CHECK (cat_event_code NOT IN ('MLNO') OR firm_designated_id IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_account_holder_type CHECK (cat_event_code NOT IN ('MLNO') OR account_holder_type IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_affiliate_flag CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA') OR affiliate_flag IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_representative_ind CHECK (cat_event_code NOT IN ('MLNO', 'MLOM') OR representative_ind IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_solicitation_flag CHECK (cat_event_code NOT IN ('MLNO', 'MLOA') OR solicitation_flag IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_number_of_legs CHECK (cat_event_code NOT IN ('MLNO', 'MLOR', 'MLMR', 'MLOA', 'MLIR', 'MLIM', 'MLIMR', 'MLCO', 'MLCOM', 'MLOM', 'MLOMR', 'MLOE') OR number_of_legs IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_sender_imid CHECK (cat_event_code NOT IN ('MLOA') OR sender_imid IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_destination_type CHECK (cat_event_code NOT IN ('MLOR', 'MLMR', 'MLCR') OR destination_type IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_route_rejected_flag CHECK (cat_event_code NOT IN ('MLOR', 'MLMR', 'MLCR', 'MLOS') OR route_rejected_flag IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_dup_roid_cond CHECK (cat_event_code NOT IN ('MLMR') OR dup_roid_cond IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_cancel_qty CHECK (cat_event_code NOT IN ('MLCR', 'MLIC', 'MLICR', 'MLCOC', 'MLOC', 'MLOCR') OR cancel_qty IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_receiver_imid CHECK (cat_event_code NOT IN ('MLOA') OR receiver_imid IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_sender_type CHECK (cat_event_code NOT IN ('MLOA') OR sender_type IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_parent_order_key_date CHECK (cat_event_code NOT IN ('MLCO') OR parent_order_key_date IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_parent_order_id CHECK (cat_event_code NOT IN ('MLCO') OR parent_order_id IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_receiving_desk_type CHECK (cat_event_code NOT IN ('MLIR', 'MLIM', 'MLIMR') OR receiving_desk_type IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_initiator CHECK (cat_event_code NOT IN ('MLIM', 'MLIC', 'MLOM', 'MLOC') OR initiator IS NOT NULL),
 CONSTRAINT chk_fact_mloe_req_leaves_qty CHECK (cat_event_code NOT IN ('MLIM', 'MLIC', 'MLCOM', 'MLCOC', 'MLOM', 'MLOC') OR leaves_qty IS NOT NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per multi-leg order event, as held after corrections (19 event codes, CAT IM Tech Specs v4.1.0r15, Section 5.2). Keyed in CAT by the Order Key. Which fields an event must carry is in primary-sources/cat_im_multileg_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_order_legs (
 multileg_order_leg_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and leg_seq, set by the pipeline
 multileg_order_event_sk BIGINT NOT NULL, -- FK to fact_multileg_order_events
 leg_seq INT NOT NULL, -- the leg index n in the CAT legDetails array
 instrument_sk BIGINT, -- FK to dim_instrument: the option contract or the stock
 leg_ref_id STRING, -- CAT legRefID
 leg_symbol STRING, -- CAT symbol of an equity leg
 leg_option_id STRING, -- CAT optionID of an option leg
 leg_open_close_indicator STRING, -- CAT openCloseIndicator
 leg_side STRING NOT NULL, -- CAT side, required on every leg
 leg_ratio_quantity DECIMAL(38, 18) NOT NULL, -- CAT legRatioQuantity, required on every leg
 leg_quantity DECIMAL(38, 18),
 leg_price DECIMAL(38, 18),
 leg_status STRING,
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 CONSTRAINT pk_fact_mlol PRIMARY KEY (multileg_order_leg_sk),
 CONSTRAINT fk_fact_mlol_event FOREIGN KEY (multileg_order_event_sk)
 REFERENCES gold.fact_multileg_order_events (multileg_order_event_sk),
 CONSTRAINT fk_fact_mlol_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk)
)
USING DELTA
COMMENT 'Gold fact: the legs of a multi-leg order event, one row per leg. An event in fact_multileg_order_events has N rows here.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_quote_events (
 multileg_quote_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- date of event_timestamp, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 venue_sk BIGINT, -- FK to dim_venue
 event_type_sk INT NOT NULL, -- FK to dim_event_type
 rfq_sk BIGINT NOT NULL, -- FK to dim_rfq, every multi-leg quote event carries an RFQID
 firm_roe_id STRING NOT NULL, -- CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)
 action_type STRING NOT NULL, -- CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)
 error_roe_id STRING, -- CAT errorROEID, required when action_type is RPR
 cat_event_code STRING NOT NULL, -- CAT type: the event code
 cat_reporter_imid STRING NOT NULL, -- CAT Reporter IMID, part of the key below
 quote_key_date TIMESTAMP NOT NULL, -- CAT quoteKeyDate, with cat_reporter_imid, quote_id and rfq_id, the Quote Key
 quote_id STRING NOT NULL, -- CAT quoteID
 underlying STRING, -- CAT underlying
 only_one_quote_flag BOOLEAN, -- CAT onlyOneQuoteFlag
 bid_price DECIMAL(38, 18), -- CAT bidPrice
 bid_qty DECIMAL(38, 18), -- CAT bidQty
 ask_price DECIMAL(38, 18), -- CAT askPrice
 ask_qty DECIMAL(38, 18), -- CAT askQty
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 number_of_legs INT, -- CAT numberOfLegs
 rfq_id STRING NOT NULL, -- CAT RFQID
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
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_mlqe PRIMARY KEY (multileg_quote_event_sk),
 CONSTRAINT fk_fact_mlqe_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_mlqe_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_mlqe_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_mlqe_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT fk_fact_mlqe_rfq FOREIGN KEY (rfq_sk)
 REFERENCES gold.dim_rfq (dim_rfq_sk),
 CONSTRAINT chk_fact_mlqe_code CHECK (cat_event_code IN (
 'MLNQ','MLRQ','MLQS','MLQR','MLQC','MLQM'
 )),
 CONSTRAINT chk_fact_mlqe_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_mlqe_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_mlqe_req_only_one_quote_flag CHECK (cat_event_code NOT IN ('MLNQ', 'MLQR') OR only_one_quote_flag IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_firm_designated_id CHECK (cat_event_code NOT IN ('MLNQ') OR firm_designated_id IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_account_holder_type CHECK (cat_event_code NOT IN ('MLNQ') OR account_holder_type IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_number_of_legs CHECK (cat_event_code NOT IN ('MLNQ', 'MLRQ', 'MLQR', 'MLQM') OR number_of_legs IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_rfq_flag CHECK (cat_event_code NOT IN ('MLNQ', 'MLQR') OR rfq_flag IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_sender_imid CHECK (cat_event_code NOT IN ('MLRQ') OR sender_imid IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_routed_quote_id CHECK (cat_event_code NOT IN ('MLRQ', 'MLQM') OR routed_quote_id IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_dup_roid_cond CHECK (cat_event_code NOT IN ('MLRQ', 'MLQR') OR dup_roid_cond IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_quote_rejected_flag CHECK (cat_event_code NOT IN ('MLRQ', 'MLQS') OR quote_rejected_flag IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_destination_type CHECK (cat_event_code NOT IN ('MLRQ') OR destination_type IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_received_quote_id CHECK (cat_event_code NOT IN ('MLQR') OR received_quote_id IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_receiver_imid CHECK (cat_event_code NOT IN ('MLQR') OR receiver_imid IS NOT NULL),
 CONSTRAINT chk_fact_mlqe_req_sender_type CHECK (cat_event_code NOT IN ('MLQR') OR sender_type IS NOT NULL),
 -- The six multi-leg quote events are retired from this date. Records of an earlier Event Date are history.
 CONSTRAINT chk_fact_mlqe_retired CHECK (event_date < DATE '2026-12-07')
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per multi-leg quote event, as held after corrections (6 event codes, CAT IM Tech Specs v4.1.0r15, Section 5.2.8; all six retired by v4.2.0 from 2026-12-07, and no record of that or a later Event Date is taken). Keyed in CAT by the Quote Key. Which fields an event must carry is in primary-sources/cat_im_multileg_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_quote_legs (
 multileg_quote_leg_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and leg_seq, set by the pipeline
 multileg_quote_event_sk BIGINT NOT NULL, -- FK to fact_multileg_quote_events
 leg_seq INT NOT NULL, -- the leg index n in the CAT legDetails array
 instrument_sk BIGINT, -- FK to dim_instrument: the option contract or the stock
 leg_ref_id STRING, -- CAT legRefID
 leg_symbol STRING, -- CAT symbol of an equity leg
 leg_option_id STRING, -- CAT optionID of an option leg
 leg_side STRING NOT NULL, -- CAT side, required on every leg
 leg_ratio_quantity DECIMAL(38, 18) NOT NULL, -- CAT legRatioQuantity, required on every leg
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 CONSTRAINT pk_fact_mlql PRIMARY KEY (multileg_quote_leg_sk),
 CONSTRAINT fk_fact_mlql_event FOREIGN KEY (multileg_quote_event_sk)
 REFERENCES gold.fact_multileg_quote_events (multileg_quote_event_sk),
 CONSTRAINT fk_fact_mlql_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk)
)
USING DELTA
COMMENT 'Gold fact: the legs of a multi-leg quote event, one row per leg. An event in fact_multileg_quote_events has N rows here.';


-- Multi-leg order events with their legs, for BI.
CREATE OR REPLACE VIEW gold.vw_multileg_order_lifecycle AS
SELECT
 h.multileg_order_event_sk,
 h.event_timestamp,
 h.cat_event_code,
 h.firm_roe_id,
 h.cat_reporter_imid,
 h.order_key_date,
 h.cat_order_id,
 h.number_of_legs,
 h.price,
 h.quantity,
 p.party_id_bk AS party_bk,
 et.event_name,
 l.leg_seq,
 l.leg_ref_id,
 l.leg_symbol,
 l.leg_option_id,
 l.leg_side,
 l.leg_open_close_indicator,
 l.leg_quantity,
 l.leg_price,
 l.leg_ratio_quantity,
 i.instrument_id_bk AS leg_instrument
FROM gold.fact_multileg_order_events h
JOIN gold.fact_multileg_order_legs l ON h.multileg_order_event_sk = l.multileg_order_event_sk
JOIN gold.dim_party p ON h.party_sk = p.dim_party_sk
JOIN gold.dim_event_type et ON h.event_type_sk = et.dim_event_type_sk
LEFT JOIN gold.dim_instrument i ON l.instrument_sk = i.dim_instrument_sk;


-- Everything reported under one request for quote: the quote events that answer it, and every event of each
-- order that carries its RFQID. Later order events do not repeat the RFQID, so an order is taken with all its
-- events through its Order Key. The specification does not say which quote became which order, and neither does this view.
CREATE OR REPLACE VIEW gold.vw_multileg_rfq_activity AS
SELECT
 r.dim_rfq_sk,
 r.rfq_id,
 'QUOTE' AS activity,
 q.cat_event_code,
 q.event_timestamp,
 q.firm_roe_id,
 q.cat_reporter_imid,
 q.quote_key_date AS key_date,
 q.quote_id AS activity_id
FROM gold.fact_multileg_quote_events q
JOIN gold.dim_rfq r ON q.rfq_sk = r.dim_rfq_sk
UNION ALL
SELECT
 r.dim_rfq_sk,
 r.rfq_id,
 'ORDER' AS activity,
 o.cat_event_code,
 o.event_timestamp,
 o.firm_roe_id,
 o.cat_reporter_imid,
 o.order_key_date AS key_date,
 o.cat_order_id AS activity_id
FROM gold.fact_multileg_order_events o
JOIN (
 SELECT DISTINCT cat_reporter_imid, order_key_date, cat_order_id, rfq_sk
 FROM gold.fact_multileg_order_events
 WHERE rfq_sk IS NOT NULL
) n ON o.cat_reporter_imid = n.cat_reporter_imid AND o.order_key_date = n.order_key_date AND o.cat_order_id = n.cat_order_id
JOIN gold.dim_rfq r ON n.rfq_sk = r.dim_rfq_sk;
