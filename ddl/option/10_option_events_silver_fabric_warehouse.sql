-- Simple-option event Silver-layer DDL (Microsoft Fabric Warehouse, T-SQL).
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
-- 06_option_fabric_warehouse.sql, where it has always been. Its key was changed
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
-- Primary keys are NOT ENFORCED. Foreign keys are not declared. They are in the Delta file.


CREATE TABLE silver.hub_option_trade (
 option_trade_hk VARCHAR(64) NOT NULL,
 option_trade_bk_tradeID VARCHAR(64) NOT NULL,
 option_trade_bk_keyDate DATETIME2(7) NOT NULL,
 option_trade_bk_optionID VARCHAR(22) NOT NULL,
 option_trade_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_option_trade PRIMARY KEY NONCLUSTERED (option_trade_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_option_fulfillment (
 option_fulfillment_hk VARCHAR(64) NOT NULL,
 option_fulfillment_bk_fulfillmentID VARCHAR(64) NOT NULL,
 option_fulfillment_bk_keyDate DATETIME2(7) NOT NULL,
 option_fulfillment_bk_optionID VARCHAR(22) NOT NULL,
 option_fulfillment_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_option_fulfillment PRIMARY KEY NONCLUSTERED (option_fulfillment_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_option_allocation (
 option_allocation_hk VARCHAR(64) NOT NULL,
 option_allocation_bk_allocationID VARCHAR(64) NOT NULL,
 option_allocation_bk_keyDate DATETIME2(7) NOT NULL,
 option_allocation_bk_optionID VARCHAR(22) NOT NULL,
 option_allocation_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_option_allocation PRIMARY KEY NONCLUSTERED (option_allocation_hk) NOT ENFORCED
);

CREATE TABLE silver.link_option_order_event (
 option_order_event_hk VARCHAR(64) NOT NULL,
 option_order_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_option_order_event PRIMARY KEY NONCLUSTERED (option_order_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_opoe_code CHECK (event_code IN (
 'MONO','MONOS','MOOR','MOMR','MOCR','MOORS','MOMRS','MOCRS','MOOA','MOIR',
 'MOIM','MOIC','MOIMR','MOICR','MOCO','MOCOM','MOCOC','MOOM','MOOMS','MOOMR',
 'MOOJ','MOOC','MOOCR','MOOE'))
);

CREATE TABLE silver.link_option_trade_event (
 option_trade_event_hk VARCHAR(64) NOT NULL,
 option_trade_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_option_trade_event PRIMARY KEY NONCLUSTERED (option_trade_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_opte_code CHECK (event_code IN (
 'MOOT'))
);

CREATE TABLE silver.link_option_fulfillment_event (
 option_fulfillment_event_hk VARCHAR(64) NOT NULL,
 option_fulfillment_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_option_fulfillment_event PRIMARY KEY NONCLUSTERED (option_fulfillment_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_opfe_code CHECK (event_code IN (
 'MOOF','MOOFS','MOFA'))
);

CREATE TABLE silver.link_option_allocation_event (
 option_allocation_event_hk VARCHAR(64) NOT NULL,
 option_allocation_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_option_allocation_event PRIMARY KEY NONCLUSTERED (option_allocation_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_opae_code CHECK (event_code IN (
 'MOPA','MOAA'))
);

CREATE TABLE silver.link_option_order_rfq (
 option_order_rfq_hk VARCHAR(64) NOT NULL,
 option_order_hk VARCHAR(64) NOT NULL,
 rfq_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_option_order_rfq PRIMARY KEY NONCLUSTERED (option_order_rfq_hk) NOT ENFORCED
);

CREATE TABLE silver.sat_option_order_event_state (
 option_order_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 cat_reporter_imid_on_event VARCHAR(8),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 manual_flag BIT,
 manual_order_key_date DATETIME2(7),
 manual_order_id VARCHAR(64),
 electronic_dup_flag BIT,
 electronic_timestamp DATETIME2(7),
 dept_type VARCHAR(16),
 side VARCHAR(16),
 price DECIMAL(38, 18),
 quantity DECIMAL(38, 18),
 min_qty DECIMAL(38, 18),
 order_type VARCHAR(16),
 time_in_force VARCHAR(256),
 trading_session VARCHAR(16),
 handling_instructions VARCHAR(256),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 affiliate_flag BIT,
 solicitation_flag BIT,
 open_close_indicator VARCHAR(16),
 representative_ind VARCHAR(16),
 rfq_id VARCHAR(64),
 net_price DECIMAL(38, 18),
 originating_imid VARCHAR(8),
 sender_imid VARCHAR(8),
 destination VARCHAR(8),
 destination_type VARCHAR(16),
 routed_order_id VARCHAR(64),
 session VARCHAR(40),
 route_rejected_flag BIT,
 exch_origin_code VARCHAR(4),
 multi_leg_ind BIT,
 paired_order_id VARCHAR(64),
 prior_routed_order_id VARCHAR(64),
 dup_roid_cond BIT,
 cancel_qty DECIMAL(38, 18),
 receiver_imid VARCHAR(8),
 sender_type VARCHAR(16),
 parent_order_key_date DATETIME2(7),
 parent_order_id VARCHAR(64),
 receiving_desk_type VARCHAR(16),
 desk_order_id VARCHAR(64),
 prior_order_key_date DATETIME2(7),
 prior_order_id VARCHAR(64),
 initiator VARCHAR(16),
 leaves_quantity DECIMAL(38, 18),
 request_timestamp DATETIME2(7),
 prior_desk_order_id VARCHAR(64),
 trigger_price DECIMAL(38, 18),
 aggregated_orders_json VARCHAR(MAX),
 option_instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_option_order_event PRIMARY KEY NONCLUSTERED (option_order_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_option_trade_event_state (
 option_trade_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 cat_reporter_imid_on_event VARCHAR(8),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 manual_flag BIT,
 electronic_timestamp DATETIME2(7),
 cancel_flag BIT,
 cancel_timestamp DATETIME2(7),
 quantity DECIMAL(38, 18),
 price DECIMAL(38, 18),
 capacity VARCHAR(16),
 tape_trade_id VARCHAR(40),
 side_details_ind VARCHAR(16),
 market_center_id VARCHAR(16),
 multi_leg_ind BIT,
 clearing_firm BIGINT,
 option_instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_option_trade_event PRIMARY KEY NONCLUSTERED (option_trade_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_option_fulfillment_event_state (
 option_fulfillment_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 cat_reporter_imid_on_event VARCHAR(8),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 manual_flag BIT,
 electronic_timestamp DATETIME2(7),
 quantity DECIMAL(38, 18),
 price DECIMAL(38, 18),
 fulfillment_link_type VARCHAR(16),
 cancel_flag BIT,
 cancel_timestamp DATETIME2(7),
 prior_fill_key_date DATETIME2(7),
 prior_fulfillment_id VARCHAR(64),
 originating_imid VARCHAR(8),
 option_instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_option_fulfillment_event PRIMARY KEY NONCLUSTERED (option_fulfillment_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_option_allocation_event_state (
 option_allocation_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 cat_reporter_imid_on_event VARCHAR(8),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 cancel_flag BIT,
 cancel_timestamp DATETIME2(7),
 quantity DECIMAL(38, 18),
 price DECIMAL(38, 18),
 side VARCHAR(16),
 firm_designated_id VARCHAR(40),
 institution_flag BIT,
 trade_date DATE,
 settlement_date DATE,
 allocation_type VARCHAR(16),
 correspondent_crd BIGINT,
 new_order_fdid VARCHAR(40),
 allocation_instruction_time DATETIME2(7),
 occ_clearing_member_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 prior_allocation_key_date DATETIME2(7),
 prior_allocation_id VARCHAR(64),
 option_instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_option_allocation_event PRIMARY KEY NONCLUSTERED (option_allocation_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_option_trade_side (
 option_trade_event_hk VARCHAR(64) NOT NULL,
 detail_field VARCHAR(16) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 order_key_date DATETIME2(7),
 order_id VARCHAR(64),
 side VARCHAR(16),
 originating_imid VARCHAR(8),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 option_order_hk VARCHAR(64),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_option_trade_side PRIMARY KEY NONCLUSTERED (option_trade_event_hk, detail_field, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_option_fulfillment_side (
 option_fulfillment_event_hk VARCHAR(64) NOT NULL,
 detail_field VARCHAR(16) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 order_key_date DATETIME2(7),
 order_id VARCHAR(64),
 side VARCHAR(16),
 originating_imid VARCHAR(8),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 quantity DECIMAL(38, 18),
 option_order_hk VARCHAR(64),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_option_fulfillment_side PRIMARY KEY NONCLUSTERED (option_fulfillment_event_hk, detail_field, load_dts) NOT ENFORCED
);
