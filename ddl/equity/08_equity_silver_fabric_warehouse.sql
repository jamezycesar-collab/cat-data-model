-- Equity Silver-layer DDL (Microsoft Fabric Warehouse, T-SQL).
--
-- Data Vault 2.0 hubs, links and satellites for Section 4 of the FINRA CAT IM
-- Technical Specifications v4.1.0r15 (equity events). Decided 2026-12-22: the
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
-- Primary keys are NOT ENFORCED. Foreign keys are not declared. They are in the Delta file.


CREATE TABLE silver.hub_equity_order (
 equity_order_hk VARCHAR(64) NOT NULL,
 equity_order_bk_orderID VARCHAR(64) NOT NULL,
 equity_order_bk_keyDate DATETIME2(7) NOT NULL,
 equity_order_bk_symbol VARCHAR(22) NOT NULL,
 equity_order_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_equity_order PRIMARY KEY NONCLUSTERED (equity_order_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_equity_quote (
 equity_quote_hk VARCHAR(64) NOT NULL,
 equity_quote_bk_quoteID VARCHAR(64) NOT NULL,
 equity_quote_bk_keyDate DATETIME2(7) NOT NULL,
 equity_quote_bk_symbol VARCHAR(22) NOT NULL,
 equity_quote_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_equity_quote PRIMARY KEY NONCLUSTERED (equity_quote_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_equity_trade (
 equity_trade_hk VARCHAR(64) NOT NULL,
 equity_trade_bk_tradeID VARCHAR(64) NOT NULL,
 equity_trade_bk_keyDate DATETIME2(7) NOT NULL,
 equity_trade_bk_symbol VARCHAR(22) NOT NULL,
 equity_trade_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_equity_trade PRIMARY KEY NONCLUSTERED (equity_trade_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_equity_fulfillment (
 equity_fulfillment_hk VARCHAR(64) NOT NULL,
 equity_fulfillment_bk_fulfillmentID VARCHAR(64) NOT NULL,
 equity_fulfillment_bk_keyDate DATETIME2(7) NOT NULL,
 equity_fulfillment_bk_symbol VARCHAR(22) NOT NULL,
 equity_fulfillment_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_equity_fulfillment PRIMARY KEY NONCLUSTERED (equity_fulfillment_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_equity_allocation (
 equity_allocation_hk VARCHAR(64) NOT NULL,
 equity_allocation_bk_allocationID VARCHAR(64) NOT NULL,
 equity_allocation_bk_keyDate DATETIME2(7) NOT NULL,
 equity_allocation_bk_symbol VARCHAR(22) NOT NULL,
 equity_allocation_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_equity_allocation PRIMARY KEY NONCLUSTERED (equity_allocation_hk) NOT ENFORCED
);

CREATE TABLE silver.link_equity_order_event (
 equity_order_event_hk VARCHAR(64) NOT NULL,
 equity_order_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_equity_order_event PRIMARY KEY NONCLUSTERED (equity_order_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_eqoe_code CHECK (event_code IN (
 'MENO','MENOS','MEOR','MEMR','MECR','MEORS','MEMRS','MECRS','MEOA','MEIR',
 'MEIM','MEIC','MEIMR','MEICR','MECO','MECOM','MECOC','MEOM','MEOMS','MEOMR',
 'MEOJ','MEOC','MEOCR','MEOE'))
);

CREATE TABLE silver.link_equity_quote_event (
 equity_quote_event_hk VARCHAR(64) NOT NULL,
 equity_quote_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_equity_quote_event PRIMARY KEY NONCLUSTERED (equity_quote_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_eqqe_code CHECK (event_code IN (
 'MENQ','MENQS','MERQ','MERQS','MEQR','MEQC','MEQM','MEQS'))
);

CREATE TABLE silver.link_equity_trade_event (
 equity_trade_event_hk VARCHAR(64) NOT NULL,
 equity_trade_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_equity_trade_event PRIMARY KEY NONCLUSTERED (equity_trade_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_eqte_code CHECK (event_code IN (
 'MEOT','MEOTS'))
);

CREATE TABLE silver.link_equity_fulfillment_event (
 equity_fulfillment_event_hk VARCHAR(64) NOT NULL,
 equity_fulfillment_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_equity_fulfillment_event PRIMARY KEY NONCLUSTERED (equity_fulfillment_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_eqfe_code CHECK (event_code IN (
 'MEOF','MEOFS','MEFA'))
);

CREATE TABLE silver.link_equity_allocation_event (
 equity_allocation_event_hk VARCHAR(64) NOT NULL,
 equity_allocation_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 cat_reporter_hk VARCHAR(64) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_equity_allocation_event PRIMARY KEY NONCLUSTERED (equity_allocation_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_eqae_code CHECK (event_code IN (
 'MEPA','MEAA'))
);

CREATE TABLE silver.link_equity_order_rfq (
 equity_order_rfq_hk VARCHAR(64) NOT NULL,
 equity_order_hk VARCHAR(64) NOT NULL,
 rfq_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_equity_order_rfq PRIMARY KEY NONCLUSTERED (equity_order_rfq_hk) NOT ENFORCED
);

CREATE TABLE silver.link_equity_quote_rfq (
 equity_quote_rfq_hk VARCHAR(64) NOT NULL,
 equity_quote_hk VARCHAR(64) NOT NULL,
 rfq_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_equity_quote_rfq PRIMARY KEY NONCLUSTERED (equity_quote_rfq_hk) NOT ENFORCED
);

CREATE TABLE silver.sat_equity_order_event_state (
 equity_order_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 cat_reporter_imid_on_event VARCHAR(8),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 manual_flag BIT,
 electronic_dup_flag BIT,
 electronic_timestamp DATETIME2(7),
 manual_order_key_date DATETIME2(7),
 manual_order_id VARCHAR(64),
 dept_type VARCHAR(16),
 solicitation_flag BIT,
 rfq_id VARCHAR(64),
 side VARCHAR(16),
 price DECIMAL(38, 18),
 quantity DECIMAL(38, 18),
 min_qty DECIMAL(38, 18),
 order_type VARCHAR(16),
 time_in_force VARCHAR(256),
 trading_session VARCHAR(16),
 handling_instructions VARCHAR(256),
 cust_dsp_intr_flag BIT,
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 affiliate_flag BIT,
 info_barrier_id VARCHAR(20),
 negotiated_trade_flag BIT,
 representative_ind VARCHAR(16),
 seq_num VARCHAR(40),
 ats_display_ind VARCHAR(16),
 display_price DECIMAL(38, 18),
 working_price DECIMAL(38, 18),
 display_qty DECIMAL(38, 18),
 ats_order_type VARCHAR(256),
 nbb_price DECIMAL(38, 18),
 nbb_qty DECIMAL(38, 18),
 nbo_price DECIMAL(38, 18),
 nbo_qty DECIMAL(38, 18),
 nbbo_source VARCHAR(16),
 nbbo_timestamp DATETIME2(7),
 net_price DECIMAL(38, 18),
 bfmm_flag BIT,
 originating_imid VARCHAR(8),
 sender_imid VARCHAR(8),
 destination VARCHAR(8),
 destination_type VARCHAR(16),
 routed_order_id VARCHAR(64),
 session VARCHAR(40),
 iso_ind VARCHAR(16),
 route_rejected_flag BIT,
 dup_roid_cond BIT,
 multi_leg_ind BIT,
 paired_order_id VARCHAR(64),
 quote_key_date DATETIME2(7),
 quote_id VARCHAR(64),
 prior_routed_order_id VARCHAR(64),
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
 instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_equity_order_event PRIMARY KEY NONCLUSTERED (equity_order_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_equity_quote_event_state (
 equity_quote_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 cat_reporter_imid_on_event VARCHAR(8),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 seq_num VARCHAR(40),
 only_one_quote_flag BIT,
 bid_price DECIMAL(38, 18),
 bid_qty DECIMAL(38, 18),
 ask_price DECIMAL(38, 18),
 ask_qty DECIMAL(38, 18),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 unsolicited_ind VARCHAR(16),
 unpriced_ind BIT,
 manual_flag BIT,
 electronic_timestamp DATETIME2(7),
 representative_quote_ind VARCHAR(16),
 rfq_id VARCHAR(64),
 rfq_flag BIT,
 bid_relative_price VARCHAR(256),
 ask_relative_price VARCHAR(256),
 valid_until_duration DECIMAL(38, 18),
 sender_imid VARCHAR(8),
 destination VARCHAR(8),
 routed_quote_id VARCHAR(64),
 quote_rejected_flag BIT,
 dup_roid_cond BIT,
 destination_type VARCHAR(16),
 session VARCHAR(40),
 received_quote_id VARCHAR(64),
 receiver_imid VARCHAR(8),
 quote_wanted_ind VARCHAR(16),
 sender_type VARCHAR(16),
 originating_imid VARCHAR(8),
 initiator VARCHAR(16),
 prior_quote_key_date DATETIME2(7),
 prior_quote_id VARCHAR(64),
 mp_status_code VARCHAR(16),
 ask_aggregated_orders_json VARCHAR(MAX),
 bid_aggregated_orders_json VARCHAR(MAX),
 instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_equity_quote_event PRIMARY KEY NONCLUSTERED (equity_quote_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_equity_trade_event_state (
 equity_trade_event_hk VARCHAR(64) NOT NULL,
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
 market_center_id VARCHAR(16),
 side_details_ind VARCHAR(16),
 reporting_exception_code VARCHAR(16),
 seq_num VARCHAR(40),
 nbb_price DECIMAL(38, 18),
 nbb_qty DECIMAL(38, 18),
 nbo_price DECIMAL(38, 18),
 nbo_qty DECIMAL(38, 18),
 nbbo_source VARCHAR(16),
 nbbo_timestamp DATETIME2(7),
 clearing_firm BIGINT,
 counterparty VARCHAR(8),
 multi_leg_ind BIT,
 info_barrier_id VARCHAR(20),
 instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_equity_trade_event PRIMARY KEY NONCLUSTERED (equity_trade_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_equity_fulfillment_event_state (
 equity_fulfillment_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 cat_reporter_imid_on_event VARCHAR(8),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 manual_flag BIT,
 electronic_timestamp DATETIME2(7),
 fulfillment_link_type VARCHAR(16),
 cancel_flag BIT,
 cancel_timestamp DATETIME2(7),
 quantity DECIMAL(38, 18),
 price DECIMAL(38, 18),
 capacity VARCHAR(16),
 info_barrier_id VARCHAR(20),
 prior_fill_key_date DATETIME2(7),
 prior_fulfillment_id VARCHAR(64),
 originating_imid VARCHAR(8),
 instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_equity_fulfillment_event PRIMARY KEY NONCLUSTERED (equity_fulfillment_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_equity_allocation_event_state (
 equity_allocation_event_hk VARCHAR(64) NOT NULL,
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
 dvp_custodian_id VARCHAR(40),
 correspondent_crd BIGINT,
 new_order_fdid VARCHAR(40),
 allocation_instruction_time DATETIME2(7),
 account_holder_type VARCHAR(16),
 prior_allocation_key_date DATETIME2(7),
 prior_allocation_id VARCHAR(64),
 instrument_hk VARCHAR(64),
 venue_hk VARCHAR(64),
 account_hk VARCHAR(64),
 desk_hk VARCHAR(64),
 trader_hk VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_equity_allocation_event PRIMARY KEY NONCLUSTERED (equity_allocation_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_equity_trade_side (
 equity_trade_event_hk VARCHAR(64) NOT NULL,
 detail_field VARCHAR(16) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 order_key_date DATETIME2(7),
 order_id VARCHAR(64),
 side VARCHAR(16),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 originating_imid VARCHAR(8),
 bfmm_flag BIT,
 quantity DECIMAL(38, 18),
 equity_order_hk VARCHAR(64),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_equity_trade_side PRIMARY KEY NONCLUSTERED (equity_trade_event_hk, detail_field, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_equity_fulfillment_side (
 equity_fulfillment_event_hk VARCHAR(64) NOT NULL,
 detail_field VARCHAR(16) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 order_key_date DATETIME2(7),
 order_id VARCHAR(64),
 side VARCHAR(16),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 originating_imid VARCHAR(8),
 quantity DECIMAL(38, 18),
 equity_order_hk VARCHAR(64),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_equity_fulfillment_side PRIMARY KEY NONCLUSTERED (equity_fulfillment_event_hk, detail_field, load_dts) NOT ENFORCED
);
