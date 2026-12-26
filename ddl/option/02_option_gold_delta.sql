-- Simple-option Gold-layer DDL (Delta Lake / Databricks).
--
-- THE OPTION GOLD EVENT FACTS (2026-12-26). The 30 simple option events of CAT IM Tech Specs v4.2.0r4,
-- Section 5.1, fall into four families by the key their table carries, and each family has its own fact:
--   fact_option_order_events        one row per option order event (24 codes), key: orderKeyDate, CATReporterIMID, optionID, orderID
--   fact_option_trade_events        one row per option trade event (MOOT)
--   fact_option_trade_sides         one row per side of a trade event (buyDetails, sellDetails)
--   fact_option_fulfillment_events  one row per option fulfillment event (MOOF, MOOFS, MOFA)
--   fact_option_fulfillment_sides   one row per side of a fulfillment event (clientDetails, firmDetails)
--   fact_option_allocation_events   one row per option allocation event (MOPA, MOAA)
-- Every fact carries the reporter (cat_reporter_imid, cat_reporter_sk) and the optionID of its key. NOT NULL is
-- kept for what every event of the fact carries; a field only some events must carry has a CHECK naming those
-- events. Both are generated from primary-sources/cat_im_option_field_requirements.csv. Row keys are
-- deterministic hashes set by the pipeline, not identity columns.
--
-- fact_option_order_events REPLACES the table of that name. The table before it held 29 codes (the five
-- option quote events CAT IM v4.2.0 retired among them) under NOT NULL columns that no option event carries
-- in full, so no event could be loaded into it as the specification defines it. The retired quote events
-- are not admitted here: their tables are not in the pinned version.
-- MIGRATION NEEDED: these statements create tables, they do not change one. A fact_option_order_events that
-- is already deployed keeps its old columns. It needs a migration, which is not written here.
--
-- fact_option_executions and fact_option_allocations are the older facts. They are superseded and marked so
-- below, and kept until the notebooks that load them are moved.


CREATE TABLE IF NOT EXISTS gold.fact_option_order_events (
 option_order_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the option the optionID names, where Silver has resolved it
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
 option_id STRING NOT NULL, -- CAT optionID, part of the Order Key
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
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_opoe PRIMARY KEY (option_order_event_sk),
 CONSTRAINT fk_fact_opoe_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_opoe_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_opoe_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_opoe_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_opoe_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_opoe_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_opoe_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_opoe_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_opoe_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT fk_fact_opoe_rfq FOREIGN KEY (rfq_sk)
 REFERENCES gold.dim_rfq (dim_rfq_sk),
 CONSTRAINT chk_fact_opoe_code CHECK (cat_event_code IN (
 'MONO','MONOS','MOOR','MOMR','MOCR','MOORS','MOMRS','MOCRS','MOOA','MOIR',
 'MOIM','MOIC','MOIMR','MOICR','MOCO','MOCOM','MOCOC','MOOM','MOOMS','MOOMR',
 'MOOJ','MOOC','MOOCR','MOOE'
 )),
 CONSTRAINT chk_fact_opoe_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_opoe_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_opoe_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_opoe_req_manual_flag CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOMR', 'MOCR', 'MOORS', 'MOMRS', 'MOCRS', 'MOOA', 'MOIR', 'MOIM', 'MOIC', 'MOIMR', 'MOICR', 'MOOM', 'MOOMR', 'MOOJ', 'MOOC', 'MOOCR') OR manual_flag IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_electronic_dup_flag CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOOA', 'MOOM') OR electronic_dup_flag IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_dept_type CHECK (cat_event_code NOT IN ('MONO', 'MOOA', 'MOIR', 'MOIM', 'MOIMR') OR dept_type IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_side CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOMR', 'MOOA', 'MOIR', 'MOIM', 'MOIMR', 'MOCO', 'MOCOM', 'MOCOC', 'MOOM', 'MOOMR') OR side IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_quantity CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOMR', 'MOOA', 'MOIR', 'MOIM', 'MOIMR', 'MOCO', 'MOCOM', 'MOOM', 'MOOMR') OR quantity IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_order_type CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOMR', 'MOOA', 'MOIR', 'MOIM', 'MOIMR', 'MOCO', 'MOCOM', 'MOOM', 'MOOMR', 'MOOE') OR order_type IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_time_in_force CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOMR', 'MOOA', 'MOIR', 'MOIM', 'MOIMR', 'MOCO', 'MOCOM', 'MOOM', 'MOOMR', 'MOOJ', 'MOOE') OR time_in_force IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_trading_session CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOMR', 'MOOA', 'MOIR', 'MOIM', 'MOIMR', 'MOCO', 'MOCOM', 'MOOM', 'MOOMR', 'MOOE') OR trading_session IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_firm_designated_id CHECK (cat_event_code NOT IN ('MONO') OR firm_designated_id IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_account_holder_type CHECK (cat_event_code NOT IN ('MONO') OR account_holder_type IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_affiliate_flag CHECK (cat_event_code NOT IN ('MONO', 'MOOR', 'MOMR', 'MOOA') OR affiliate_flag IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_solicitation_flag CHECK (cat_event_code NOT IN ('MONO', 'MOOA') OR solicitation_flag IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_open_close_indicator CHECK (cat_event_code NOT IN ('MOCO') OR open_close_indicator IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_representative_ind CHECK (cat_event_code NOT IN ('MONO', 'MOOM') OR representative_ind IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_sender_imid CHECK (cat_event_code NOT IN ('MOOA') OR sender_imid IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_destination_type CHECK (cat_event_code NOT IN ('MOOR', 'MOMR', 'MOCR', 'MOORS', 'MOMRS', 'MOCRS') OR destination_type IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_route_rejected_flag CHECK (cat_event_code NOT IN ('MOOR', 'MOMR', 'MOCR', 'MOORS', 'MOMRS', 'MOCRS') OR route_rejected_flag IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_multi_leg_ind CHECK (cat_event_code NOT IN ('MOOR', 'MOMR', 'MOCR', 'MOMRS', 'MOCRS', 'MOIR', 'MOCO') OR multi_leg_ind IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_dup_roid_cond CHECK (cat_event_code NOT IN ('MOMR') OR dup_roid_cond IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_cancel_qty CHECK (cat_event_code NOT IN ('MOCR', 'MOIC', 'MOICR', 'MOCOC', 'MOOC', 'MOOCR') OR cancel_qty IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_receiver_imid CHECK (cat_event_code NOT IN ('MOOA') OR receiver_imid IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_sender_type CHECK (cat_event_code NOT IN ('MOOA') OR sender_type IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_parent_order_key_date CHECK (cat_event_code NOT IN ('MOCO') OR parent_order_key_date IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_parent_order_id CHECK (cat_event_code NOT IN ('MOCO') OR parent_order_id IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_receiving_desk_type CHECK (cat_event_code NOT IN ('MOIR', 'MOIM', 'MOIMR') OR receiving_desk_type IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_initiator CHECK (cat_event_code NOT IN ('MOIM', 'MOIC', 'MOOM', 'MOOJ', 'MOOC') OR initiator IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_leaves_quantity CHECK (cat_event_code NOT IN ('MOIM', 'MOIC', 'MOCOM', 'MOCOC', 'MOOM', 'MOOC') OR leaves_quantity IS NOT NULL),
 CONSTRAINT chk_fact_opoe_req_aggregated_orders_json CHECK (cat_event_code NOT IN ('MOOMS') OR aggregated_orders_json IS NOT NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per simple option order event, as held after corrections (24 event codes, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Order Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_option_trade_events (
 option_trade_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the option the optionID names, where Silver has resolved it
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
 option_id STRING NOT NULL, -- CAT optionID, part of the Trade Key
 manual_flag BOOLEAN NOT NULL, -- CAT manualFlag
 electronic_timestamp TIMESTAMP, -- CAT electronicTimestamp
 cancel_flag BOOLEAN NOT NULL, -- CAT cancelFlag
 cancel_timestamp TIMESTAMP, -- CAT cancelTimestamp
 quantity DECIMAL(38, 18) NOT NULL, -- CAT quantity
 price DECIMAL(38, 18) NOT NULL, -- CAT price
 capacity STRING NOT NULL, -- CAT capacity
 tape_trade_id STRING NOT NULL, -- CAT tapeTradeID
 side_details_ind STRING NOT NULL, -- CAT sideDetailsInd
 market_center_id STRING NOT NULL, -- CAT marketCenterID
 multi_leg_ind BOOLEAN NOT NULL, -- CAT multiLegInd
 clearing_firm BIGINT NOT NULL, -- CAT clearingFirm
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_opte PRIMARY KEY (option_trade_event_sk),
 CONSTRAINT fk_fact_opte_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_opte_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_opte_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_opte_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_opte_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_opte_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_opte_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_opte_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_opte_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT chk_fact_opte_code CHECK (cat_event_code IN (
 'MOOT'
 )),
 CONSTRAINT chk_fact_opte_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_opte_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_opte_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per simple option trade event, as held after corrections (1 event code, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Trade Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_option_trade_sides (
 option_trade_side_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and detail_field, set by the pipeline
 option_trade_event_sk BIGINT NOT NULL, -- FK to fact_option_trade_events
 cat_event_code STRING NOT NULL, -- the event code of the event, repeated here for the rules below
 detail_field STRING NOT NULL, -- the CAT field the details were given in: buyDetails or sellDetails
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING NOT NULL, -- CAT side
 originating_imid STRING, -- CAT originatingIMID
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 CONSTRAINT pk_fact_opts PRIMARY KEY (option_trade_side_sk),
 CONSTRAINT fk_fact_opts_event FOREIGN KEY (option_trade_event_sk)
 REFERENCES gold.fact_option_trade_events (option_trade_event_sk),
 CONSTRAINT chk_fact_opts_code CHECK (cat_event_code IN ('MOOT'))
)
USING DELTA
COMMENT 'Gold fact: the Trade Side Details of a simple option trade event, one row per side given (buyDetails or sellDetails).';


CREATE TABLE IF NOT EXISTS gold.fact_option_fulfillment_events (
 option_fulfillment_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the option the optionID names, where Silver has resolved it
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
 option_id STRING NOT NULL, -- CAT optionID, part of the Fulfillment Key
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
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_opfe PRIMARY KEY (option_fulfillment_event_sk),
 CONSTRAINT fk_fact_opfe_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_opfe_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_opfe_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_opfe_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_opfe_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_opfe_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_opfe_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_opfe_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_opfe_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT chk_fact_opfe_code CHECK (cat_event_code IN (
 'MOOF','MOOFS','MOFA'
 )),
 CONSTRAINT chk_fact_opfe_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_opfe_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_opfe_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL),
 CONSTRAINT chk_fact_opfe_req_manual_flag CHECK (cat_event_code NOT IN ('MOOF', 'MOFA') OR manual_flag IS NOT NULL),
 CONSTRAINT chk_fact_opfe_req_quantity CHECK (cat_event_code NOT IN ('MOOF', 'MOFA') OR quantity IS NOT NULL),
 CONSTRAINT chk_fact_opfe_req_price CHECK (cat_event_code NOT IN ('MOOF', 'MOFA') OR price IS NOT NULL),
 CONSTRAINT chk_fact_opfe_req_fulfillment_link_type CHECK (cat_event_code NOT IN ('MOOF', 'MOFA') OR fulfillment_link_type IS NOT NULL),
 CONSTRAINT chk_fact_opfe_req_cancel_flag CHECK (cat_event_code NOT IN ('MOOF') OR cancel_flag IS NOT NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per simple option fulfillment event, as held after corrections (3 event codes, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Fulfillment Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_option_fulfillment_sides (
 option_fulfillment_side_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and detail_field, set by the pipeline
 option_fulfillment_event_sk BIGINT NOT NULL, -- FK to fact_option_fulfillment_events
 cat_event_code STRING NOT NULL, -- the event code of the event, repeated here for the rules below
 detail_field STRING NOT NULL, -- the CAT field the details were given in: clientDetails or firmDetails
 order_key_date TIMESTAMP, -- CAT orderKeyDate
 order_id STRING, -- CAT orderID
 side STRING NOT NULL, -- CAT side
 originating_imid STRING, -- CAT originatingIMID
 firm_designated_id STRING, -- CAT firmDesignatedID
 account_holder_type STRING, -- CAT accountHolderType
 quantity DECIMAL(38, 18), -- CAT quantity
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 CONSTRAINT pk_fact_opfs PRIMARY KEY (option_fulfillment_side_sk),
 CONSTRAINT fk_fact_opfs_event FOREIGN KEY (option_fulfillment_event_sk)
 REFERENCES gold.fact_option_fulfillment_events (option_fulfillment_event_sk),
 CONSTRAINT chk_fact_opfs_code CHECK (cat_event_code IN ('MOOF','MOOFS','MOFA')),
 CONSTRAINT chk_fact_opfs_req_order_key_date CHECK (cat_event_code NOT IN ('MOOFS') OR order_key_date IS NOT NULL),
 CONSTRAINT chk_fact_opfs_req_order_id CHECK (cat_event_code NOT IN ('MOOFS') OR order_id IS NOT NULL),
 CONSTRAINT chk_fact_opfs_req_quantity CHECK (cat_event_code NOT IN ('MOOFS') OR quantity IS NOT NULL)
)
USING DELTA
COMMENT 'Gold fact: the Options Fulfillment Side Details of a simple option fulfillment event, one row per side given (clientDetails or firmDetails).';


CREATE TABLE IF NOT EXISTS gold.fact_option_allocation_events (
 option_allocation_event_sk BIGINT NOT NULL, -- Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline
 event_date DATE NOT NULL, -- the CAT Event Date, the partition
 event_timestamp TIMESTAMP NOT NULL, -- CAT eventTimestamp
 date_sk INT NOT NULL, -- FK to dim_date
 cat_reporter_sk BIGINT NOT NULL, -- FK to dim_cat_reporter: the IMID the event was reported under
 party_sk BIGINT NOT NULL, -- FK to dim_party: the reporting firm, found through the reporter
 instrument_sk BIGINT, -- FK to dim_instrument: the option the optionID names, where Silver has resolved it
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
 option_id STRING NOT NULL, -- CAT optionID, part of the Allocation Key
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
 correspondent_crd BIGINT, -- CAT correspondentCRD
 new_order_fdid STRING, -- CAT newOrderFDID
 allocation_instruction_time TIMESTAMP, -- CAT allocationInstructionTime
 occ_clearing_member_id STRING, -- CAT occClearingMemberID
 account_holder_type STRING NOT NULL, -- CAT accountHolderType
 prior_allocation_key_date TIMESTAMP, -- CAT priorAllocationKeyDate
 prior_allocation_id STRING, -- CAT priorAllocationID
 source_file STRING NOT NULL,
 source_batch_id STRING NOT NULL,
 dv2_source_hk STRING NOT NULL, -- hash key of the Silver event link
 quality_outcome STRING, -- PASS / QUARANTINE
 CONSTRAINT pk_fact_opae PRIMARY KEY (option_allocation_event_sk),
 CONSTRAINT fk_fact_opae_date FOREIGN KEY (date_sk)
 REFERENCES gold.dim_date (date_sk),
 CONSTRAINT fk_fact_opae_reporter FOREIGN KEY (cat_reporter_sk)
 REFERENCES gold.dim_cat_reporter (dim_cat_reporter_sk),
 CONSTRAINT fk_fact_opae_party FOREIGN KEY (party_sk)
 REFERENCES gold.dim_party (dim_party_sk),
 CONSTRAINT fk_fact_opae_instr FOREIGN KEY (instrument_sk)
 REFERENCES gold.dim_instrument (dim_instrument_sk),
 CONSTRAINT fk_fact_opae_venue FOREIGN KEY (venue_sk)
 REFERENCES gold.dim_venue (dim_venue_sk),
 CONSTRAINT fk_fact_opae_account FOREIGN KEY (account_sk)
 REFERENCES gold.dim_account (dim_account_sk),
 CONSTRAINT fk_fact_opae_desk FOREIGN KEY (desk_sk)
 REFERENCES gold.dim_desk (dim_desk_sk),
 CONSTRAINT fk_fact_opae_trader FOREIGN KEY (trader_sk)
 REFERENCES gold.dim_trader (dim_trader_sk),
 CONSTRAINT fk_fact_opae_evtype FOREIGN KEY (event_type_sk)
 REFERENCES gold.dim_event_type (dim_event_type_sk),
 CONSTRAINT chk_fact_opae_code CHECK (cat_event_code IN (
 'MOPA','MOAA'
 )),
 CONSTRAINT chk_fact_opae_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_opae_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_opae_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per simple option allocation event, as held after corrections (2 event codes, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Allocation Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.';


-- SUPERSEDED 2026-12-26 by fact_option_trade_events, fact_option_fulfillment_events and their side tables.
-- Kept, unchanged, until the notebook that loads it is moved. Do not build on it.
CREATE TABLE IF NOT EXISTS gold.fact_option_executions (
    option_execution_sk         BIGINT GENERATED ALWAYS AS IDENTITY,
    event_dts                   TIMESTAMP NOT NULL,
    event_date                  DATE      NOT NULL,
    date_sk                     BIGINT NOT NULL,
    instrument_sk               BIGINT NOT NULL,
    party_sk                    BIGINT NOT NULL,
    venue_sk                    BIGINT,
    event_type_sk               BIGINT NOT NULL,
    -- execution specifics
    option_id                   STRING NOT NULL,
    cat_event_code              STRING NOT NULL,        -- MOOT / MOOF / MOOFS / MOFA
    trade_id                    STRING,
    trade_key_date              TIMESTAMP,              -- CAT IM v4.1.0r15 §5.1.11 row 6 (MOOT)
    fulfillment_id              STRING,
    fill_key_date               TIMESTAMP,              -- CAT IM v4.1.0r15 §5.1.12.1 row 6 (MOOF/MOOFS)
    prior_fulfillment_id        STRING,
    prior_fill_key_date         TIMESTAMP,              -- CAT IM v4.1.0r15 §5.1.12.3 row 9 (MOFA)
    quantity                    DECIMAL(38, 18) NOT NULL,
    price                       DECIMAL(38, 18) NOT NULL,
    capacity                    STRING,
    tape_trade_id               STRING,
    market_center_id            STRING,
    side_details_ind            STRING,
    clearing_firm               BIGINT,
    fulfillment_link_type       STRING,
    cancel_flag                 BOOLEAN,
    cancel_timestamp            TIMESTAMP,
    multi_leg_ind               BOOLEAN,
    -- lineage
    source_file                 STRING NOT NULL,
    source_batch_id             STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    quality_outcome             STRING,
    CONSTRAINT pk_fact_option_execution PRIMARY KEY (option_execution_sk),
    CONSTRAINT chk_fact_option_exec_code CHECK (cat_event_code IN (
        'MOOT','MOOF','MOOFS','MOFA'
    )),
    CONSTRAINT fk_fact_oex_date  FOREIGN KEY (date_sk)
        REFERENCES gold.dim_date (date_sk),
    CONSTRAINT fk_fact_oex_instr FOREIGN KEY (instrument_sk)
        REFERENCES gold.dim_instrument (dim_instrument_sk),
    CONSTRAINT fk_fact_oex_party FOREIGN KEY (party_sk)
        REFERENCES gold.dim_party (dim_party_sk),
    CONSTRAINT fk_fact_oex_evtype FOREIGN KEY (event_type_sk)
        REFERENCES gold.dim_event_type (dim_event_type_sk)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: simple-option trades and fulfillments (MOOT / MOOF / MOOFS / MOFA).';


-- SUPERSEDED 2026-12-26 by fact_option_allocation_events.
-- Kept, unchanged, until the notebook that loads it is moved. Do not build on it.
CREATE TABLE IF NOT EXISTS gold.fact_option_allocations (
    option_allocation_sk        BIGINT GENERATED ALWAYS AS IDENTITY,
    event_dts                   TIMESTAMP NOT NULL,
    event_date                  DATE      NOT NULL,
    date_sk                     BIGINT NOT NULL,
    instrument_sk               BIGINT NOT NULL,
    party_sk                    BIGINT NOT NULL,
    account_sk                  BIGINT,
    event_type_sk               BIGINT NOT NULL,
    -- allocation specifics
    option_id                   STRING NOT NULL,
    cat_event_code              STRING NOT NULL,        -- MOPA / MOAA
    allocation_id               STRING NOT NULL,
    allocation_key_date         TIMESTAMP NOT NULL,     -- CAT IM v4.1.0r15 §5.1.13.1 row 6 (MOPA/MOAA)
    prior_allocation_id         STRING,
    prior_allocation_key_date   TIMESTAMP,              -- CAT IM v4.1.0r15 §5.1.13.2 row 8 (MOAA)
    side                        STRING,
    quantity                    DECIMAL(38, 18) NOT NULL,
    price                       DECIMAL(38, 18),
    firm_designated_id          STRING NOT NULL,
    new_order_fdid              STRING,
    correspondent_crd           BIGINT,
    occ_clearing_member_id      STRING,
    trade_date                  DATE,
    settlement_date             DATE,
    allocation_type             STRING,
    institution_flag            BOOLEAN,
    account_holder_type         STRING,
    allocation_instruction_time TIMESTAMP,              -- CAT IM v4.1.0r15 §5.1.13.1 row 24 (MOPA/MOAA)
    cancel_flag                 BOOLEAN,
    cancel_timestamp            TIMESTAMP,
    -- lineage
    source_file                 STRING NOT NULL,
    source_batch_id             STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    quality_outcome             STRING,
    CONSTRAINT pk_fact_option_allocation PRIMARY KEY (option_allocation_sk),
    CONSTRAINT chk_fact_option_alloc_code CHECK (cat_event_code IN (
        'MOPA','MOAA'
    )),
    CONSTRAINT fk_fact_oal_date  FOREIGN KEY (date_sk)
        REFERENCES gold.dim_date (date_sk),
    CONSTRAINT fk_fact_oal_instr FOREIGN KEY (instrument_sk)
        REFERENCES gold.dim_instrument (dim_instrument_sk),
    CONSTRAINT fk_fact_oal_party FOREIGN KEY (party_sk)
        REFERENCES gold.dim_party (dim_party_sk),
    CONSTRAINT fk_fact_oal_evtype FOREIGN KEY (event_type_sk)
        REFERENCES gold.dim_event_type (dim_event_type_sk)
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: simple-option post-trade allocations (MOPA / MOAA).';


-- The option events of the four facts in one list: what happened to an option, in the order it happened.
-- Rebuilt 2026-12-26 on the event facts. Its columns are the ones it had. event_family is now
-- order, trade, fulfillment or allocation: trades and fulfillments were one family, execution, before.
-- The side of a trade or a fulfillment is in its side table, one row per side, so it is NULL here.
CREATE OR REPLACE VIEW gold.vw_option_lifecycle AS
SELECT
    'order' AS event_family,
    e.option_order_event_sk AS sk,
    e.event_timestamp AS event_dts,
    e.cat_event_code,
    e.option_id,
    e.cat_order_id AS related_id,
    e.side,
    e.quantity,
    e.price
FROM gold.fact_option_order_events e
UNION ALL
SELECT
    'trade',
    t.option_trade_event_sk,
    t.event_timestamp,
    t.cat_event_code,
    t.option_id,
    t.trade_id,
    CAST(NULL AS STRING),
    t.quantity,
    t.price
FROM gold.fact_option_trade_events t
UNION ALL
SELECT
    'fulfillment',
    f.option_fulfillment_event_sk,
    f.event_timestamp,
    f.cat_event_code,
    f.option_id,
    f.fulfillment_id,
    CAST(NULL AS STRING),
    f.quantity,
    f.price
FROM gold.fact_option_fulfillment_events f
UNION ALL
SELECT
    'allocation',
    a.option_allocation_event_sk,
    a.event_timestamp,
    a.cat_event_code,
    a.option_id,
    a.allocation_id,
    a.side,
    a.quantity,
    a.price
FROM gold.fact_option_allocation_events a;
