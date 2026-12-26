-- Equity Gold-layer DDL (Delta Lake / Databricks).
--
-- The model of record for equity events (decided 2026-12-22). The 39 equity
-- events of CAT IM Tech Specs v4.2.0r4, Section 4, fall into five families by
-- the key their table carries, and each family has its own fact:
-- fact_equity_order_events          - one row per equity order event (24 codes)
-- fact_equity_quote_events          - one row per equity quote event (8 codes)
-- fact_equity_trade_events          - one row per equity trade event (2 codes)
-- fact_equity_trade_sides           - one row per side of a trade event
-- fact_equity_fulfillment_events    - one row per equity fulfillment event (3 codes)
-- fact_equity_fulfillment_sides     - one row per side of a fulfillment event
-- fact_equity_allocation_events     - one row per equity allocation event (2 codes)
--
-- Every fact carries the reporter: cat_reporter_imid, the IMID the event was
-- reported under, and cat_reporter_sk to dim_cat_reporter. The reporting firm,
-- party_sk, is found through the reporter.
--
-- NOT NULL is kept for what every event of the fact carries. A field that only
-- some events must carry has a CHECK naming those events. Both are generated
-- from primary-sources/cat_im_equity_field_requirements.csv.
--
-- Row keys are deterministic hashes set by the pipeline, not identity columns.
-- These tables replace fact_order_events, fact_execution_events,
-- fact_allocations and fact_quotes.


CREATE TABLE IF NOT EXISTS gold.fact_equity_order_events (
 equity_order_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the instrument the symbol names, where Silver has resolved it
 venue_sk BIGINT, -- FK to dim_venue, where the event names a venue and Silver has resolved it
 account_sk BIGINT, -- FK to dim_account, where the event names an account and Silver has resolved it
 desk_sk BIGINT, -- FK to dim_desk: the desk the firm attributes the event to. Not a CAT field
 trader_sk BIGINT, -- FK to dim_trader: the trader the firm attributes the event to. Not a CAT field
 event_type_sk INT NOT NULL, -- FK to dim_event_type
 rfq_sk BIGINT, -- FK to dim_rfq, set where the event carries an RFQID
 firm_roe_id STRING NOT NULL, -- CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)
 action_type STRING NOT NULL, -- CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)
 error_roe_id STRING, -- CAT errorROEID, required when action_type is RPR
 cat_event_code STRING NOT NULL, -- CAT type, the event code
 cat_reporter_imid STRING NOT NULL, -- CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under
 order_key_date TIMESTAMP NOT NULL, -- CAT orderKeyDate, part of the Order Key
 cat_order_id STRING NOT NULL, -- CAT orderID, part of the Order Key
 symbol STRING NOT NULL, -- CAT symbol, part of the Order Key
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
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_eqoe PRIMARY KEY (equity_order_event_sk),
 CONSTRAINT fk_fact_eqoe_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_eqoe_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_eqoe_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_eqoe_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_eqoe_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_eqoe_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_eqoe_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_eqoe_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_eqoe_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT fk_fact_eqoe_rfq FOREIGN KEY (rfq_sk)
 REFERENCES gold.dim_rfq (dim_rfq_sk),
 CONSTRAINT chk_fact_eqoe_code CHECK (cat_event_code IN (
 'MENO','MENOS','MEOR','MEMR','MECR','MEORS','MEMRS','MECRS','MEOA','MEIR',
 'MEIM','MEIC','MEIMR','MEICR','MECO','MECOM','MECOC','MEOM','MEOMS','MEOMR',
 'MEOJ','MEOC','MEOCR','MEOE'
 )),
 CONSTRAINT chk_fact_eqoe_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_eqoe_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_eqoe_req_manual_flag CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MECR', 'MEORS', 'MEMRS', 'MECRS', 'MEOA', 'MEIR', 'MEIM', 'MEIC', 'MEIMR', 'MEICR', 'MEOM', 'MEOMR', 'MEOJ', 'MEOC', 'MEOCR') OR manual_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_electronic_dup_flag CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEOA', 'MEOM') OR electronic_dup_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_dept_type CHECK (cat_event_code NOT IN ('MENO', 'MEOA', 'MEIR', 'MEIM', 'MEIMR') OR dept_type IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_solicitation_flag CHECK (cat_event_code NOT IN ('MENO', 'MEOA') OR solicitation_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_side CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', 'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MECOC', 'MEOM', 'MEOMR') OR side IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_quantity CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', 'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR') OR quantity IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_order_type CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', 'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR', 'MEOE') OR order_type IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_time_in_force CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', 'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR', 'MEOJ', 'MEOE') OR time_in_force IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_trading_session CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', 'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR', 'MEOE') OR trading_session IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_cust_dsp_intr_flag CHECK (cat_event_code NOT IN ('MENO', 'MEOA', 'MEOM', 'MEOMR') OR cust_dsp_intr_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_firm_designated_id CHECK (cat_event_code NOT IN ('MENO') OR firm_designated_id IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_account_holder_type CHECK (cat_event_code NOT IN ('MENO') OR account_holder_type IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_affiliate_flag CHECK (cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA') OR affiliate_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_negotiated_trade_flag CHECK (cat_event_code NOT IN ('MENO') OR negotiated_trade_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_representative_ind CHECK (cat_event_code NOT IN ('MENO', 'MEOM') OR representative_ind IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_sender_imid CHECK (cat_event_code NOT IN ('MEOA') OR sender_imid IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_destination_type CHECK (cat_event_code NOT IN ('MEOR', 'MEMR', 'MECR', 'MEORS', 'MEMRS', 'MECRS') OR destination_type IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_iso_ind CHECK (cat_event_code NOT IN ('MEOR', 'MEMR', 'MEOA', 'MEOM', 'MEOMR') OR iso_ind IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_route_rejected_flag CHECK (cat_event_code NOT IN ('MEOR', 'MEMR', 'MECR', 'MEORS', 'MEMRS', 'MECRS') OR route_rejected_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_dup_roid_cond CHECK (cat_event_code NOT IN ('MEOR', 'MEMR') OR dup_roid_cond IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_multi_leg_ind CHECK (cat_event_code NOT IN ('MEOR', 'MEMR', 'MECR', 'MEMRS', 'MECRS', 'MEIR', 'MECO') OR multi_leg_ind IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_cancel_qty CHECK (cat_event_code NOT IN ('MECR', 'MEIC', 'MEICR', 'MECOC', 'MEOC', 'MEOCR') OR cancel_qty IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_receiver_imid CHECK (cat_event_code NOT IN ('MEOA') OR receiver_imid IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_sender_type CHECK (cat_event_code NOT IN ('MEOA') OR sender_type IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_parent_order_key_date CHECK (cat_event_code NOT IN ('MECO') OR parent_order_key_date IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_parent_order_id CHECK (cat_event_code NOT IN ('MECO') OR parent_order_id IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_receiving_desk_type CHECK (cat_event_code NOT IN ('MEIR', 'MEIM', 'MEIMR') OR receiving_desk_type IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_initiator CHECK (cat_event_code NOT IN ('MEIM', 'MEIC', 'MEOM', 'MEOJ', 'MEOC') OR initiator IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_leaves_quantity CHECK (cat_event_code NOT IN ('MEIM', 'MEIC', 'MECOM', 'MECOC', 'MEOM', 'MEOC') OR leaves_quantity IS NOT NULL),
 CONSTRAINT chk_fact_eqoe_req_aggregated_orders_json CHECK (cat_event_code NOT IN ('MEOMS') OR aggregated_orders_json IS NOT NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per equity order event, as held after corrections (24 event codes, CAT IM Tech Specs v4.2.0r4, Section 4). Keyed in CAT by the Order Key. Which fields an event must carry is in primary-sources/cat_im_equity_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_equity_quote_events (
 equity_quote_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the instrument the symbol names, where Silver has resolved it
 venue_sk BIGINT, -- FK to dim_venue, where the event names a venue and Silver has resolved it
 account_sk BIGINT, -- FK to dim_account, where the event names an account and Silver has resolved it
 desk_sk BIGINT, -- FK to dim_desk: the desk the firm attributes the event to. Not a CAT field
 trader_sk BIGINT, -- FK to dim_trader: the trader the firm attributes the event to. Not a CAT field
 event_type_sk INT NOT NULL, -- FK to dim_event_type
 rfq_sk BIGINT, -- FK to dim_rfq, set where the event carries an RFQID
 firm_roe_id STRING NOT NULL, -- CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)
 action_type STRING NOT NULL, -- CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)
 error_roe_id STRING, -- CAT errorROEID, required when action_type is RPR
 cat_event_code STRING NOT NULL, -- CAT type, the event code
 cat_reporter_imid STRING NOT NULL, -- CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under
 quote_key_date TIMESTAMP NOT NULL, -- CAT quoteKeyDate, part of the Quote Key
 quote_id STRING NOT NULL, -- CAT quoteID, part of the Quote Key
 symbol STRING NOT NULL, -- CAT symbol, part of the Quote Key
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
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_eqqe PRIMARY KEY (equity_quote_event_sk),
 CONSTRAINT fk_fact_eqqe_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_eqqe_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_eqqe_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_eqqe_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_eqqe_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_eqqe_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_eqqe_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_eqqe_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_eqqe_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT fk_fact_eqqe_rfq FOREIGN KEY (rfq_sk)
 REFERENCES gold.dim_rfq (dim_rfq_sk),
 CONSTRAINT chk_fact_eqqe_code CHECK (cat_event_code IN (
 'MENQ','MENQS','MERQ','MERQS','MEQR','MEQC','MEQM','MEQS'
 )),
 CONSTRAINT chk_fact_eqqe_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_eqqe_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_eqqe_req_seq_num CHECK (cat_event_code NOT IN ('MEQR') OR seq_num IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_only_one_quote_flag CHECK (cat_event_code NOT IN ('MENQ', 'MEQR') OR only_one_quote_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_unsolicited_ind CHECK (cat_event_code NOT IN ('MEQR', 'MEQM') OR unsolicited_ind IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_unpriced_ind CHECK (cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR unpriced_ind IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_manual_flag CHECK (cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQC', 'MEQM', 'MEQS') OR manual_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_representative_quote_ind CHECK (cat_event_code NOT IN ('MENQS') OR representative_quote_ind IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_sender_imid CHECK (cat_event_code NOT IN ('MERQ', 'MERQS') OR sender_imid IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_destination CHECK (cat_event_code NOT IN ('MERQS') OR destination IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_routed_quote_id CHECK (cat_event_code NOT IN ('MERQS') OR routed_quote_id IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_quote_rejected_flag CHECK (cat_event_code NOT IN ('MERQ', 'MERQS') OR quote_rejected_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_dup_roid_cond CHECK (cat_event_code NOT IN ('MERQ', 'MEQR') OR dup_roid_cond IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_destination_type CHECK (cat_event_code NOT IN ('MERQS') OR destination_type IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_receiver_imid CHECK (cat_event_code NOT IN ('MEQR') OR receiver_imid IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_initiator CHECK (cat_event_code NOT IN ('MEQC') OR initiator IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_req_mp_status_code CHECK (cat_event_code NOT IN ('MEQS') OR mp_status_code IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_ret_rfq_id CHECK (cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQC', 'MEQM') OR event_date < DATE '2026-12-07' OR rfq_id IS NULL),
 CONSTRAINT chk_fact_eqqe_ret_rfq_flag CHECK (cat_event_code NOT IN ('MENQ', 'MEQR') OR event_date < DATE '2026-12-07' OR rfq_flag IS NULL),
 CONSTRAINT chk_fact_eqqe_ret_bid_relative_price CHECK (cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR event_date < DATE '2026-12-07' OR bid_relative_price IS NULL),
 CONSTRAINT chk_fact_eqqe_ret_ask_relative_price CHECK (cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR event_date < DATE '2026-12-07' OR ask_relative_price IS NULL),
 CONSTRAINT chk_fact_eqqe_ret_valid_until_duration CHECK (cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR event_date < DATE '2026-12-07' OR valid_until_duration IS NULL),
 CONSTRAINT chk_fact_eqqe_reqfrom_sender_imid CHECK (cat_event_code NOT IN ('MEQR') OR event_date < DATE '2026-12-07' OR sender_imid IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_reqfrom_destination CHECK (cat_event_code NOT IN ('MERQ') OR event_date < DATE '2026-12-07' OR destination IS NOT NULL),
 CONSTRAINT chk_fact_eqqe_ret_sender_type CHECK (cat_event_code NOT IN ('MEQR') OR event_date < DATE '2026-12-07' OR sender_type IS NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per equity quote event, as held after corrections (8 event codes, CAT IM Tech Specs v4.2.0r4, Section 4). Keyed in CAT by the Quote Key. Which fields an event must carry is in primary-sources/cat_im_equity_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_equity_trade_events (
 equity_trade_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the instrument the symbol names, where Silver has resolved it
 venue_sk BIGINT, -- FK to dim_venue, where the event names a venue and Silver has resolved it
 account_sk BIGINT, -- FK to dim_account, where the event names an account and Silver has resolved it
 desk_sk BIGINT, -- FK to dim_desk: the desk the firm attributes the event to. Not a CAT field
 trader_sk BIGINT, -- FK to dim_trader: the trader the firm attributes the event to. Not a CAT field
 event_type_sk INT NOT NULL, -- FK to dim_event_type
 firm_roe_id STRING NOT NULL, -- CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)
 action_type STRING NOT NULL, -- CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)
 error_roe_id STRING, -- CAT errorROEID, required when action_type is RPR
 cat_event_code STRING NOT NULL, -- CAT type, the event code
 cat_reporter_imid STRING NOT NULL, -- CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under
 trade_key_date TIMESTAMP NOT NULL, -- CAT tradeKeyDate, part of the Trade Key
 trade_id STRING NOT NULL, -- CAT tradeID, part of the Trade Key
 symbol STRING NOT NULL, -- CAT symbol, part of the Trade Key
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
 multi_leg_ind BOOLEAN NOT NULL, -- CAT multiLegInd
 info_barrier_id STRING, -- CAT infoBarrierID
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_eqte PRIMARY KEY (equity_trade_event_sk),
 CONSTRAINT fk_fact_eqte_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_eqte_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_eqte_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_eqte_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_eqte_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_eqte_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_eqte_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_eqte_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_eqte_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT chk_fact_eqte_code CHECK (cat_event_code IN (
 'MEOT','MEOTS'
 )),
 CONSTRAINT chk_fact_eqte_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_eqte_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_eqte_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_eqte_req_manual_flag CHECK (cat_event_code NOT IN ('MEOT') OR manual_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqte_req_cancel_flag CHECK (cat_event_code NOT IN ('MEOT') OR cancel_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqte_req_quantity CHECK (cat_event_code NOT IN ('MEOT') OR quantity IS NOT NULL),
 CONSTRAINT chk_fact_eqte_req_price CHECK (cat_event_code NOT IN ('MEOT') OR price IS NOT NULL),
 CONSTRAINT chk_fact_eqte_req_capacity CHECK (cat_event_code NOT IN ('MEOT') OR capacity IS NOT NULL),
 CONSTRAINT chk_fact_eqte_req_side_details_ind CHECK (cat_event_code NOT IN ('MEOT') OR side_details_ind IS NOT NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per equity trade event, as held after corrections (2 event codes, CAT IM Tech Specs v4.2.0r4, Section 4). Keyed in CAT by the Trade Key. Which fields an event must carry is in primary-sources/cat_im_equity_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_equity_trade_sides (
 equity_trade_side_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and detail_field, set by the pipeline
 equity_trade_event_sk BIGINT NOT NULL, -- FK to fact_equity_trade_events
 cat_event_code STRING NOT NULL, -- the event code of the event, repeated here for the rules below
 detail_field STRING NOT NULL, -- the CAT field the details were given in: buyDetails or sellDetails
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING NOT NULL, -- CAT side
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 originating_imid STRING, -- CAT originatingIMID
 bfmm_flag BOOLEAN, -- CAT BFMMFlag
 quantity DECIMAL(38, 18), -- CAT quantity
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 CONSTRAINT pk_fact_eqts PRIMARY KEY (equity_trade_side_sk),
 CONSTRAINT fk_fact_eqts_event FOREIGN KEY (equity_trade_event_sk)
 REFERENCES gold.fact_equity_trade_events (equity_trade_event_sk),
 CONSTRAINT chk_fact_eqts_code CHECK (cat_event_code IN ('MEOT','MEOTS')),
 CONSTRAINT chk_fact_eqts_req_quantity CHECK (cat_event_code NOT IN ('MEOTS') OR quantity IS NOT NULL)
)
USING DELTA
COMMENT 'Gold fact: the Trade Side Details of an equity trade event, one row per side given (buyDetails or sellDetails).';


CREATE TABLE IF NOT EXISTS gold.fact_equity_fulfillment_events (
 equity_fulfillment_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the instrument the symbol names, where Silver has resolved it
 venue_sk BIGINT, -- FK to dim_venue, where the event names a venue and Silver has resolved it
 account_sk BIGINT, -- FK to dim_account, where the event names an account and Silver has resolved it
 desk_sk BIGINT, -- FK to dim_desk: the desk the firm attributes the event to. Not a CAT field
 trader_sk BIGINT, -- FK to dim_trader: the trader the firm attributes the event to. Not a CAT field
 event_type_sk INT NOT NULL, -- FK to dim_event_type
 firm_roe_id STRING NOT NULL, -- CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)
 action_type STRING NOT NULL, -- CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)
 error_roe_id STRING, -- CAT errorROEID, required when action_type is RPR
 cat_event_code STRING NOT NULL, -- CAT type, the event code
 cat_reporter_imid STRING NOT NULL, -- CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under
 fill_key_date TIMESTAMP NOT NULL, -- CAT fillKeyDate, part of the Fulfillment Key
 fulfillment_id STRING NOT NULL, -- CAT fulfillmentID, part of the Fulfillment Key
 symbol STRING NOT NULL, -- CAT symbol, part of the Fulfillment Key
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
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_eqfe PRIMARY KEY (equity_fulfillment_event_sk),
 CONSTRAINT fk_fact_eqfe_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_eqfe_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_eqfe_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_eqfe_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_eqfe_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_eqfe_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_eqfe_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_eqfe_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_eqfe_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT chk_fact_eqfe_code CHECK (cat_event_code IN (
 'MEOF','MEOFS','MEFA'
 )),
 CONSTRAINT chk_fact_eqfe_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_eqfe_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_eqfe_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_eqfe_req_manual_flag CHECK (cat_event_code NOT IN ('MEOF', 'MEFA') OR manual_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqfe_req_fulfillment_link_type CHECK (cat_event_code NOT IN ('MEOF', 'MEFA') OR fulfillment_link_type IS NOT NULL),
 CONSTRAINT chk_fact_eqfe_req_cancel_flag CHECK (cat_event_code NOT IN ('MEOF') OR cancel_flag IS NOT NULL),
 CONSTRAINT chk_fact_eqfe_req_quantity CHECK (cat_event_code NOT IN ('MEOF', 'MEFA') OR quantity IS NOT NULL),
 CONSTRAINT chk_fact_eqfe_req_price CHECK (cat_event_code NOT IN ('MEOF', 'MEFA') OR price IS NOT NULL),
 CONSTRAINT chk_fact_eqfe_req_capacity CHECK (cat_event_code NOT IN ('MEOF', 'MEFA') OR capacity IS NOT NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per equity fulfillment event, as held after corrections (3 event codes, CAT IM Tech Specs v4.2.0r4, Section 4). Keyed in CAT by the Fulfillment Key. Which fields an event must carry is in primary-sources/cat_im_equity_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_equity_fulfillment_sides (
 equity_fulfillment_side_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and detail_field, set by the pipeline
 equity_fulfillment_event_sk BIGINT NOT NULL, -- FK to fact_equity_fulfillment_events
 cat_event_code STRING NOT NULL, -- the event code of the event, repeated here for the rules below
 detail_field STRING NOT NULL, -- the CAT field the details were given in: clientDetails or firmDetails
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING NOT NULL, -- CAT side
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 originating_imid STRING, -- CAT originatingIMID
 quantity DECIMAL(38, 18), -- CAT quantity
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 CONSTRAINT pk_fact_eqfs PRIMARY KEY (equity_fulfillment_side_sk),
 CONSTRAINT fk_fact_eqfs_event FOREIGN KEY (equity_fulfillment_event_sk)
 REFERENCES gold.fact_equity_fulfillment_events (equity_fulfillment_event_sk),
 CONSTRAINT chk_fact_eqfs_code CHECK (cat_event_code IN ('MEOF','MEOFS','MEFA')),
 CONSTRAINT chk_fact_eqfs_req_order_key_date CHECK (cat_event_code NOT IN ('MEOFS') OR order_key_date IS NOT NULL),
 CONSTRAINT chk_fact_eqfs_req_order_id CHECK (cat_event_code NOT IN ('MEOFS') OR order_id IS NOT NULL),
 CONSTRAINT chk_fact_eqfs_req_quantity CHECK (cat_event_code NOT IN ('MEOFS') OR quantity IS NOT NULL)
)
USING DELTA
COMMENT 'Gold fact: the Fulfillment Side Details of an equity fulfillment event, one row per side given (clientDetails or firmDetails).';


CREATE TABLE IF NOT EXISTS gold.fact_equity_allocation_events (
 equity_allocation_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the instrument the symbol names, where Silver has resolved it
 venue_sk BIGINT, -- FK to dim_venue, where the event names a venue and Silver has resolved it
 account_sk BIGINT, -- FK to dim_account, where the event names an account and Silver has resolved it
 desk_sk BIGINT, -- FK to dim_desk: the desk the firm attributes the event to. Not a CAT field
 trader_sk BIGINT, -- FK to dim_trader: the trader the firm attributes the event to. Not a CAT field
 event_type_sk INT NOT NULL, -- FK to dim_event_type
 firm_roe_id STRING NOT NULL, -- CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)
 action_type STRING NOT NULL, -- CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)
 error_roe_id STRING, -- CAT errorROEID, required when action_type is RPR
 cat_event_code STRING NOT NULL, -- CAT type, the event code
 cat_reporter_imid STRING NOT NULL, -- CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under
 allocation_key_date TIMESTAMP NOT NULL, -- CAT allocationKeyDate, part of the Allocation Key
 allocation_id STRING NOT NULL, -- CAT allocationID, part of the Allocation Key
 symbol STRING NOT NULL, -- CAT symbol, part of the Allocation Key
 cancel_flag BOOLEAN NOT NULL, -- CAT cancelFlag
 cancel_timestamp TIMESTAMP, -- CAT cancelTimestamp
 quantity DECIMAL(38, 18) NOT NULL, -- CAT quantity
 price DECIMAL(38, 18) NOT NULL, -- CAT price
 side STRING NOT NULL, -- CAT side
 firm_designated_id STRING NOT NULL, -- CAT firmDesignatedID
 institution_flag BOOLEAN NOT NULL, -- CAT institutionFlag
 trade_date DATE NOT NULL, -- CAT tradeDate
 settlement_date DATE, -- CAT settlementDate
 allocation_type STRING NOT NULL, -- CAT allocationType
 dvp_custodian_id STRING, -- CAT DVPCustodianID
 correspondent_crd BIGINT, -- CAT correspondentCRD
 new_order_fdid STRING, -- CAT newOrderFDID
 allocation_instruction_time TIMESTAMP, -- CAT allocationInstructionTime
 account_holder_type STRING NOT NULL, -- CAT accountHolderType
 prior_allocation_key_date TIMESTAMP, -- CAT priorAllocationKeyDate
 prior_allocation_id STRING, -- CAT priorAllocationID
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_eqae PRIMARY KEY (equity_allocation_event_sk),
 CONSTRAINT fk_fact_eqae_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_eqae_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_eqae_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_eqae_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_eqae_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_eqae_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_eqae_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_eqae_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_eqae_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT chk_fact_eqae_code CHECK (cat_event_code IN (
 'MEPA','MEAA'
 )),
 CONSTRAINT chk_fact_eqae_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_eqae_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_eqae_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per equity allocation event, as held after corrections (2 event codes, CAT IM Tech Specs v4.2.0r4, Section 4). Keyed in CAT by the Allocation Key. Which fields an event must carry is in primary-sources/cat_im_equity_field_requirements.csv.';
