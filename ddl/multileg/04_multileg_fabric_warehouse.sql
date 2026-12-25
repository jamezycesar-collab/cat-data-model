-- Multi-leg option Silver + Gold DDL (Microsoft Fabric Warehouse / T-SQL).
-- Adjustments from the Delta variant:
-- * STRING -> VARCHAR(N) sized to spec maxima
-- * TIMESTAMP -> DATETIME2(7)
-- * BIGINT GENERATED ALWAYS -> IDENTITY(1,1)
-- * No PARTITIONED BY (Fabric Warehouse handles partitioning automatically)
-- * Clustered columnstore is the default; no explicit clustered key is set
-- * BOOLEAN -> BIT

CREATE TABLE silver.hub_multileg_order (
 multileg_order_hk VARCHAR(64) NOT NULL,
 multileg_order_bk_orderID VARCHAR(64) NOT NULL,
 multileg_order_bk_keyDate DATE NOT NULL,
 multileg_order_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_multileg_order PRIMARY KEY NONCLUSTERED (multileg_order_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_multileg_leg (
 multileg_leg_hk VARCHAR(64) NOT NULL,
 multileg_order_hk VARCHAR(64) NOT NULL,
 leg_seq INT NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_multileg_leg PRIMARY KEY NONCLUSTERED (multileg_leg_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_multileg_quote (
 multileg_quote_hk VARCHAR(64) NOT NULL,
 multileg_quote_bk_quoteID VARCHAR(64) NOT NULL,
 multileg_quote_bk_keyDate DATE NOT NULL,
 multileg_quote_bk_imid VARCHAR(8) NOT NULL,
 multileg_quote_bk_rfqID VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_multileg_quote PRIMARY KEY NONCLUSTERED (multileg_quote_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_rfq (
 rfq_hk VARCHAR(64) NOT NULL,
 rfq_bk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_rfq PRIMARY KEY NONCLUSTERED (rfq_hk) NOT ENFORCED
);

CREATE TABLE silver.link_multileg_order_leg (
 multileg_order_leg_hk VARCHAR(64) NOT NULL,
 multileg_order_hk VARCHAR(64) NOT NULL,
 multileg_leg_hk VARCHAR(64) NOT NULL,
 instrument_hk VARCHAR(64) NOT NULL,
 leg_side VARCHAR(8) NOT NULL,
 leg_open_close_indicator VARCHAR(2),
 leg_ratio DECIMAL(10, 4),
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_mlol PRIMARY KEY NONCLUSTERED (multileg_order_leg_hk) NOT ENFORCED
);

CREATE TABLE silver.link_multileg_event (
 multileg_event_hk VARCHAR(64) NOT NULL,
 multileg_order_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 event_type_hk VARCHAR(64) NOT NULL,
 venue_hk VARCHAR(64),
 sender_party_hk VARCHAR(64),
 receiver_party_hk VARCHAR(64),
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_mle PRIMARY KEY NONCLUSTERED (multileg_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_mle_code CHECK (event_code IN (
 'MLNO','MLOR','MLMR','MLCR','MLOA','MLIR','MLIM','MLIC','MLIMR','MLICR',
 'MLCO','MLCOM','MLCOC','MLOM','MLOMR','MLOC','MLOCR',
 'MLOS','MLOE'))
);

CREATE TABLE silver.link_multileg_quote_event (
 multileg_quote_event_hk VARCHAR(64) NOT NULL,
 multileg_quote_hk VARCHAR(64) NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 event_code VARCHAR(8) NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 event_date DATE NOT NULL,
 venue_hk VARCHAR(64),
 sender_party_hk VARCHAR(64),
 receiver_party_hk VARCHAR(64),
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_multileg_quote_event PRIMARY KEY NONCLUSTERED (multileg_quote_event_hk) NOT ENFORCED,
 CONSTRAINT chk_link_mlqe_code CHECK (event_code IN (
 'MLNQ','MLRQ','MLQS','MLQR','MLQC','MLQM'))
);

CREATE TABLE silver.link_multileg_order_rfq (
 multileg_order_rfq_hk VARCHAR(64) NOT NULL,
 multileg_order_hk VARCHAR(64) NOT NULL,
 rfq_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_multileg_order_rfq PRIMARY KEY NONCLUSTERED (multileg_order_rfq_hk) NOT ENFORCED
);

CREATE TABLE silver.link_multileg_quote_rfq (
 multileg_quote_rfq_hk VARCHAR(64) NOT NULL,
 multileg_quote_hk VARCHAR(64) NOT NULL,
 rfq_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_multileg_quote_rfq PRIMARY KEY NONCLUSTERED (multileg_quote_rfq_hk) NOT ENFORCED
);

CREATE TABLE silver.link_multileg_child_order (
 multileg_child_order_hk VARCHAR(64) NOT NULL,
 parent_multileg_order_hk VARCHAR(64) NOT NULL,
 child_multileg_order_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_link_mlc PRIMARY KEY NONCLUSTERED (multileg_child_order_hk) NOT ENFORCED
);

CREATE TABLE silver.sat_multileg_order_state (
 multileg_order_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 order_status VARCHAR(32),
 order_quantity DECIMAL(38, 18),
 limit_price DECIMAL(38, 18),
 net_price DECIMAL(38, 18),
 time_in_force VARCHAR(8),
 handling_instructions VARCHAR(32),
 representative_ind BIT,
 aggregated_orders_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_mlo PRIMARY KEY NONCLUSTERED (multileg_order_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_multileg_leg_state (
 multileg_leg_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 leg_quantity DECIMAL(38, 18),
 leg_price DECIMAL(38, 18),
 leg_open_close VARCHAR(2),
 leg_ratio DECIMAL(10, 4),
 leg_status VARCHAR(32),
 leg_ref_id VARCHAR(64),
 leg_symbol VARCHAR(22),
 leg_option_id VARCHAR(22),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_mll PRIMARY KEY NONCLUSTERED (multileg_leg_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_multileg_event_state (
 multileg_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 event_qty DECIMAL(38, 18),
 event_price DECIMAL(38, 18),
 route_dest_imid VARCHAR(8),
 rejected_flag BIT,
 cancel_reason VARCHAR(64),
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 underlying VARCHAR(22),
 manual_flag BIT,
 manual_order_key_date DATETIME2(7),
 manual_order_id VARCHAR(64),
 electronic_dup_flag BIT,
 electronic_timestamp DATETIME2(7),
 dept_type VARCHAR(16),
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
 representative_ind VARCHAR(16),
 solicitation_flag BIT,
 rfq_id VARCHAR(64),
 number_of_legs INT,
 price_type VARCHAR(16),
 sender_imid VARCHAR(8),
 destination VARCHAR(8),
 destination_type VARCHAR(16),
 routed_order_id VARCHAR(64),
 session VARCHAR(40),
 route_rejected_flag BIT,
 exch_origin_code VARCHAR(4),
 paired_order_id VARCHAR(64),
 originating_imid VARCHAR(8),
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
 leaves_qty DECIMAL(38, 18),
 request_timestamp DATETIME2(7),
 prior_desk_order_id VARCHAR(64),
 trigger_price DECIMAL(38, 18),
 aggregated_orders_json VARCHAR(MAX),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_mle PRIMARY KEY NONCLUSTERED (multileg_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_multileg_quote_event_state (
 multileg_quote_event_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 action_type VARCHAR(16),
 error_roe_id VARCHAR(40),
 underlying VARCHAR(22),
 only_one_quote_flag BIT,
 bid_price DECIMAL(38, 18),
 bid_qty DECIMAL(38, 18),
 ask_price DECIMAL(38, 18),
 ask_qty DECIMAL(38, 18),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 number_of_legs INT,
 rfq_id VARCHAR(64),
 rfq_flag BIT,
 quote_price_type VARCHAR(16),
 valid_until_duration DECIMAL(38, 18),
 sender_imid VARCHAR(8),
 destination VARCHAR(8),
 routed_quote_id VARCHAR(64),
 dup_roid_cond BIT,
 quote_rejected_flag BIT,
 destination_type VARCHAR(16),
 received_quote_id VARCHAR(64),
 receiver_imid VARCHAR(8),
 sender_type VARCHAR(16),
 prior_quote_key_date DATETIME2(7),
 prior_quote_id VARCHAR(64),
 raw_payload_json VARCHAR(MAX),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_multileg_quote_event PRIMARY KEY NONCLUSTERED (multileg_quote_event_hk, load_dts) NOT ENFORCED
);

CREATE TABLE silver.sat_multileg_quote_leg (
 multileg_quote_event_hk VARCHAR(64) NOT NULL,
 leg_seq INT NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 load_end_dts DATETIME2(7),
 hash_diff VARCHAR(64) NOT NULL,
 leg_ref_id VARCHAR(64),
 leg_symbol VARCHAR(22),
 leg_option_id VARCHAR(22),
 leg_side VARCHAR(16),
 leg_ratio_quantity DECIMAL(38, 18),
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_sat_multileg_quote_leg PRIMARY KEY NONCLUSTERED (multileg_quote_event_hk, leg_seq, load_dts) NOT ENFORCED
);

-- ===== Gold layer =====

CREATE TABLE gold.dim_multileg_strategy (
 multileg_strategy_sk BIGINT IDENTITY(1,1) NOT NULL,
 multileg_strategy_bk VARCHAR(64) NOT NULL,
 strategy_name VARCHAR(128) NOT NULL,
 leg_count_min INT NOT NULL,
 leg_count_max INT NOT NULL,
 description VARCHAR(MAX),
 effective_dts DATETIME2(7) NOT NULL,
 end_dts DATETIME2(7) NOT NULL,
 is_current BIT NOT NULL,
 CONSTRAINT pk_dim_mls PRIMARY KEY NONCLUSTERED (multileg_strategy_sk) NOT ENFORCED
);

CREATE TABLE gold.dim_rfq (
 dim_rfq_sk BIGINT NOT NULL,
 rfq_id VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 CONSTRAINT pk_dim_rfq PRIMARY KEY NONCLUSTERED (dim_rfq_sk) NOT ENFORCED
);

CREATE TABLE gold.fact_multileg_order_events (
 multileg_order_event_sk BIGINT NOT NULL,
 event_date DATE NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 date_sk INT NOT NULL,
 party_sk BIGINT NOT NULL,
 cat_reporter_sk BIGINT NOT NULL,
 venue_sk BIGINT,
 event_type_sk INT NOT NULL,
 instrument_sk BIGINT,
 trader_sk BIGINT,
 desk_sk BIGINT,
 account_sk BIGINT,
 multileg_strategy_sk BIGINT,
 rfq_sk BIGINT,
 firm_roe_id VARCHAR(64) NOT NULL,
 action_type VARCHAR(16) NOT NULL,
 error_roe_id VARCHAR(40),
 cat_event_code VARCHAR(8) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 order_key_date DATETIME2(7) NOT NULL,
 cat_order_id VARCHAR(64) NOT NULL,
 underlying VARCHAR(22),
 manual_flag BIT,
 manual_order_key_date DATETIME2(7),
 manual_order_id VARCHAR(64),
 electronic_dup_flag BIT,
 electronic_timestamp DATETIME2(7),
 dept_type VARCHAR(16),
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
 representative_ind VARCHAR(16),
 solicitation_flag BIT,
 rfq_id VARCHAR(64),
 number_of_legs INT,
 price_type VARCHAR(16),
 sender_imid VARCHAR(8),
 destination VARCHAR(8),
 destination_type VARCHAR(16),
 routed_order_id VARCHAR(64),
 session VARCHAR(40),
 route_rejected_flag BIT,
 exch_origin_code VARCHAR(4),
 paired_order_id VARCHAR(64),
 originating_imid VARCHAR(8),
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
 leaves_qty DECIMAL(38, 18),
 request_timestamp DATETIME2(7),
 prior_desk_order_id VARCHAR(64),
 trigger_price DECIMAL(38, 18),
 aggregated_orders_json VARCHAR(MAX),
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 quality_outcome VARCHAR(16),
 CONSTRAINT pk_fact_mloe PRIMARY KEY NONCLUSTERED (multileg_order_event_sk) NOT ENFORCED,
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
);

CREATE TABLE gold.fact_multileg_order_legs (
 multileg_order_leg_sk BIGINT NOT NULL,
 multileg_order_event_sk BIGINT NOT NULL,
 leg_seq INT NOT NULL,
 instrument_sk BIGINT,
 leg_ref_id VARCHAR(64),
 leg_symbol VARCHAR(22),
 leg_option_id VARCHAR(22),
 leg_open_close_indicator VARCHAR(16),
 leg_side VARCHAR(16) NOT NULL,
 leg_ratio_quantity DECIMAL(38, 18) NOT NULL,
 leg_quantity DECIMAL(38, 18),
 leg_price DECIMAL(38, 18),
 leg_status VARCHAR(16),
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 CONSTRAINT pk_fact_mlol PRIMARY KEY NONCLUSTERED (multileg_order_leg_sk) NOT ENFORCED
);

CREATE TABLE gold.fact_multileg_quote_events (
 multileg_quote_event_sk BIGINT NOT NULL,
 event_date DATE NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 date_sk INT NOT NULL,
 party_sk BIGINT NOT NULL,
 cat_reporter_sk BIGINT NOT NULL,
 venue_sk BIGINT,
 event_type_sk INT NOT NULL,
 rfq_sk BIGINT NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 action_type VARCHAR(16) NOT NULL,
 error_roe_id VARCHAR(40),
 cat_event_code VARCHAR(8) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 quote_key_date DATETIME2(7) NOT NULL,
 quote_id VARCHAR(64) NOT NULL,
 underlying VARCHAR(22),
 only_one_quote_flag BIT,
 bid_price DECIMAL(38, 18),
 bid_qty DECIMAL(38, 18),
 ask_price DECIMAL(38, 18),
 ask_qty DECIMAL(38, 18),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 number_of_legs INT,
 rfq_id VARCHAR(64) NOT NULL,
 rfq_flag BIT,
 quote_price_type VARCHAR(16),
 valid_until_duration DECIMAL(38, 18),
 sender_imid VARCHAR(8),
 destination VARCHAR(8),
 routed_quote_id VARCHAR(64),
 dup_roid_cond BIT,
 quote_rejected_flag BIT,
 destination_type VARCHAR(16),
 received_quote_id VARCHAR(64),
 receiver_imid VARCHAR(8),
 sender_type VARCHAR(16),
 prior_quote_key_date DATETIME2(7),
 prior_quote_id VARCHAR(64),
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 quality_outcome VARCHAR(16),
 CONSTRAINT pk_fact_mlqe PRIMARY KEY NONCLUSTERED (multileg_quote_event_sk) NOT ENFORCED,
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
 CONSTRAINT chk_fact_mlqe_retired CHECK (event_date < CAST('2026-12-07' AS DATE))
);

CREATE TABLE gold.fact_multileg_quote_legs (
 multileg_quote_leg_sk BIGINT NOT NULL,
 multileg_quote_event_sk BIGINT NOT NULL,
 leg_seq INT NOT NULL,
 instrument_sk BIGINT,
 leg_ref_id VARCHAR(64),
 leg_symbol VARCHAR(22),
 leg_option_id VARCHAR(22),
 leg_side VARCHAR(16) NOT NULL,
 leg_ratio_quantity DECIMAL(38, 18) NOT NULL,
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 CONSTRAINT pk_fact_mlql PRIMARY KEY NONCLUSTERED (multileg_quote_leg_sk) NOT ENFORCED
);

-- Multi-leg order events with their legs, for BI.
CREATE OR ALTER VIEW gold.vw_multileg_order_lifecycle AS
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
CREATE OR ALTER VIEW gold.vw_multileg_rfq_activity AS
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
