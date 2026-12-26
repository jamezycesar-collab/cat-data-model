-- Simple-option Silver + Gold DDL (Microsoft Fabric Warehouse / T-SQL).
--
-- THE OPTION EVENT MODEL IS IN 10_option_events_silver_fabric_warehouse.sql (2026-12-26). Of the Silver tables here, hub_option_order and
-- hub_option_instrument are part of it; the other four are superseded by it and are marked so below.

-- ===== Silver =====

-- hub_option_order: the hub of the option order family of the event model in 10_option_events_silver_fabric_warehouse.sql.
-- Changed 2026-12-26: its business key is the Order Key of CAT IM Tech Specs v4.2.0r4, Section 5.1
-- (orderKeyDate, CATReporterIMID, optionID, orderID). Until then it had no optionID, and held the key date
-- as a DATE; orderKeyDate is a Timestamp. It is no longer partitioned by the key date.
-- MIGRATION NEEDED: this statement creates the table, it does not change one. A hub_option_order that is
-- already deployed keeps its old columns and its old hash keys. It needs a migration, which is not
-- written here: the new column, the new type, and new keys in the hub and in every table that holds
-- option_order_hk.
CREATE TABLE silver.hub_option_order (
 option_order_hk VARCHAR(64) NOT NULL,
 option_order_bk_orderID VARCHAR(64) NOT NULL,
 option_order_bk_keyDate DATETIME2(7) NOT NULL,
 option_order_bk_optionID VARCHAR(22) NOT NULL,
 option_order_bk_imid VARCHAR(8) NOT NULL,
 load_dts DATETIME2(7) NOT NULL,
 record_source VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 CONSTRAINT pk_hub_option_order PRIMARY KEY NONCLUSTERED (option_order_hk) NOT ENFORCED
);

CREATE TABLE silver.hub_option_instrument (
    option_instrument_hk        VARCHAR(64) NOT NULL,
    option_id_bk                VARCHAR(22) NOT NULL,
    is_flex                     BIT NOT NULL,
    load_dts                    DATETIME2(7) NOT NULL,
    record_source               VARCHAR(64) NOT NULL,
    dv2_source_hk               VARCHAR(64) NOT NULL,
    CONSTRAINT pk_hub_option_instrument PRIMARY KEY NONCLUSTERED (option_instrument_hk) NOT ENFORCED
);

-- SUPERSEDED 2026-12-26 by link_option_order_event, link_option_trade_event, link_option_fulfillment_event and link_option_allocation_event in 10_option_events_silver_fabric_warehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE silver.link_option_event (
    option_event_hk             VARCHAR(64) NOT NULL,
    option_order_hk             VARCHAR(64) NOT NULL,
    option_instrument_hk        VARCHAR(64) NOT NULL,
    event_code                  VARCHAR(8)  NOT NULL,
    event_timestamp             DATETIME2(7) NOT NULL,
    event_date                  DATE NOT NULL,
    event_type_hk               VARCHAR(64) NOT NULL,
    venue_hk                    VARCHAR(64),
    sender_party_hk             VARCHAR(64),
    receiver_party_hk           VARCHAR(64),
    load_dts                    DATETIME2(7) NOT NULL,
    record_source               VARCHAR(64) NOT NULL,
    dv2_source_hk               VARCHAR(64) NOT NULL,
    CONSTRAINT pk_link_oe PRIMARY KEY NONCLUSTERED (option_event_hk) NOT ENFORCED,
    CONSTRAINT chk_link_oe_code CHECK (event_code IN (
        'MONO','MONOS','MOOR','MOMR','MOCR','MOORS','MOMRS','MOCRS','MOOA',
        'MOIR','MOIM','MOIC','MOIMR','MOICR',
        'MOCO','MOCOM','MOCOC',
        'MOOM','MOOMS','MOOMR','MOOJ','MOOC','MOOCR',
        'MONQ','MORQ','MOQR','MOQC','MOQM',
        'MOOT','MOOF','MOOFS','MOFA','MOPA','MOAA','MOOE'))
);

-- SUPERSEDED 2026-12-26 by the parent order key columns of sat_option_order_event_state in 10_option_events_silver_fabric_warehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE silver.link_option_child_order (
    option_child_order_hk       VARCHAR(64) NOT NULL,
    parent_option_order_hk      VARCHAR(64) NOT NULL,
    child_option_order_hk       VARCHAR(64) NOT NULL,
    load_dts                    DATETIME2(7) NOT NULL,
    record_source               VARCHAR(64) NOT NULL,
    dv2_source_hk               VARCHAR(64) NOT NULL,
    CONSTRAINT pk_link_oco PRIMARY KEY NONCLUSTERED (option_child_order_hk) NOT ENFORCED
);

-- SUPERSEDED 2026-12-26 by sat_option_order_event_state in 10_option_events_silver_fabric_warehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE silver.sat_option_order_state (
    option_order_hk             VARCHAR(64) NOT NULL,
    load_dts                    DATETIME2(7) NOT NULL,
    load_end_dts                DATETIME2(7),
    hash_diff                   VARCHAR(64) NOT NULL,
    side                        VARCHAR(8),
    order_status                VARCHAR(32),
    order_quantity              DECIMAL(38, 18),
    leaves_quantity             DECIMAL(38, 18),
    limit_price                 DECIMAL(38, 18),
    net_price                   DECIMAL(38, 18),
    time_in_force               VARCHAR(8),
    trading_session             VARCHAR(16),
    handling_instructions       VARCHAR(32),
    open_close_indicator        VARCHAR(2),
    representative_ind          VARCHAR(2),
    solicitation_flag           BIT,
    affiliate_flag              BIT,
    rfq_id                      VARCHAR(64),
    record_source               VARCHAR(64) NOT NULL,
    CONSTRAINT pk_sat_oo PRIMARY KEY NONCLUSTERED (option_order_hk, load_dts) NOT ENFORCED
);

-- SUPERSEDED 2026-12-26 by the four sat_option_<family>_event_state tables and the two sat_option_<family>_side tables in 10_option_events_silver_fabric_warehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE silver.sat_option_event_state (
    option_event_hk             VARCHAR(64) NOT NULL,
    load_dts                    DATETIME2(7) NOT NULL,
    load_end_dts                DATETIME2(7),
    hash_diff                   VARCHAR(64) NOT NULL,
    event_qty                   DECIMAL(38, 18),
    event_price                 DECIMAL(38, 18),
    cancel_qty                  DECIMAL(38, 18),
    cancel_flag                 BIT,
    cancel_timestamp            DATETIME2(7),
    rejected_flag               BIT,
    initiator                   VARCHAR(8),
    capacity                    VARCHAR(8),
    market_center_id            VARCHAR(8),
    side_details_ind            VARCHAR(4),
    clearing_firm               BIGINT,
    fulfillment_id              VARCHAR(64),
    fulfillment_link_type       VARCHAR(8),
    occ_clearing_member_id      VARCHAR(40),
    raw_payload_json            VARCHAR(MAX),
    record_source               VARCHAR(64) NOT NULL,
    CONSTRAINT pk_sat_oe PRIMARY KEY NONCLUSTERED (option_event_hk, load_dts) NOT ENFORCED
);

-- ===== Gold =====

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

CREATE TABLE gold.fact_option_order_events (
 option_order_event_sk BIGINT NOT NULL,
 event_date DATE NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 date_sk INT NOT NULL,
 cat_reporter_sk BIGINT NOT NULL,
 party_sk BIGINT NOT NULL,
 instrument_sk BIGINT,
 venue_sk BIGINT,
 account_sk BIGINT,
 desk_sk BIGINT,
 trader_sk BIGINT,
 event_type_sk INT NOT NULL,
 rfq_sk BIGINT,
 firm_roe_id VARCHAR(64) NOT NULL,
 action_type VARCHAR(16) NOT NULL,
 error_roe_id VARCHAR(40),
 cat_event_code VARCHAR(8) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 order_key_date DATETIME2(7) NOT NULL,
 cat_order_id VARCHAR(64) NOT NULL,
 option_id VARCHAR(22) NOT NULL,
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
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 quality_outcome VARCHAR(16),
 CONSTRAINT pk_fact_opoe PRIMARY KEY NONCLUSTERED (option_order_event_sk) NOT ENFORCED,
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
);

CREATE TABLE gold.fact_option_trade_events (
 option_trade_event_sk BIGINT NOT NULL,
 event_date DATE NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 date_sk INT NOT NULL,
 cat_reporter_sk BIGINT NOT NULL,
 party_sk BIGINT NOT NULL,
 instrument_sk BIGINT,
 venue_sk BIGINT,
 account_sk BIGINT,
 desk_sk BIGINT,
 trader_sk BIGINT,
 event_type_sk INT NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 action_type VARCHAR(16) NOT NULL,
 error_roe_id VARCHAR(40),
 cat_event_code VARCHAR(8) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 trade_key_date DATETIME2(7) NOT NULL,
 trade_id VARCHAR(64) NOT NULL,
 option_id VARCHAR(22) NOT NULL,
 manual_flag BIT NOT NULL,
 electronic_timestamp DATETIME2(7),
 cancel_flag BIT NOT NULL,
 cancel_timestamp DATETIME2(7),
 quantity DECIMAL(38, 18) NOT NULL,
 price DECIMAL(38, 18) NOT NULL,
 capacity VARCHAR(16) NOT NULL,
 tape_trade_id VARCHAR(40) NOT NULL,
 side_details_ind VARCHAR(16) NOT NULL,
 market_center_id VARCHAR(16) NOT NULL,
 multi_leg_ind BIT NOT NULL,
 clearing_firm BIGINT NOT NULL,
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 quality_outcome VARCHAR(16),
 CONSTRAINT pk_fact_opte PRIMARY KEY NONCLUSTERED (option_trade_event_sk) NOT ENFORCED,
 CONSTRAINT chk_fact_opte_code CHECK (cat_event_code IN (
 'MOOT'
 )),
 CONSTRAINT chk_fact_opte_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_opte_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_opte_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL)
);

CREATE TABLE gold.fact_option_trade_sides (
 option_trade_side_sk BIGINT NOT NULL,
 option_trade_event_sk BIGINT NOT NULL,
 cat_event_code VARCHAR(8) NOT NULL,
 detail_field VARCHAR(16) NOT NULL,
 order_key_date DATETIME2(7),
 order_id VARCHAR(64),
 side VARCHAR(16) NOT NULL,
 originating_imid VARCHAR(8),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 CONSTRAINT pk_fact_opts PRIMARY KEY NONCLUSTERED (option_trade_side_sk) NOT ENFORCED,
 CONSTRAINT chk_fact_opts_code CHECK (cat_event_code IN ('MOOT'))
);

CREATE TABLE gold.fact_option_fulfillment_events (
 option_fulfillment_event_sk BIGINT NOT NULL,
 event_date DATE NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 date_sk INT NOT NULL,
 cat_reporter_sk BIGINT NOT NULL,
 party_sk BIGINT NOT NULL,
 instrument_sk BIGINT,
 venue_sk BIGINT,
 account_sk BIGINT,
 desk_sk BIGINT,
 trader_sk BIGINT,
 event_type_sk INT NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 action_type VARCHAR(16) NOT NULL,
 error_roe_id VARCHAR(40),
 cat_event_code VARCHAR(8) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 fill_key_date DATETIME2(7) NOT NULL,
 fulfillment_id VARCHAR(64) NOT NULL,
 option_id VARCHAR(22) NOT NULL,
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
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 quality_outcome VARCHAR(16),
 CONSTRAINT pk_fact_opfe PRIMARY KEY NONCLUSTERED (option_fulfillment_event_sk) NOT ENFORCED,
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
);

CREATE TABLE gold.fact_option_fulfillment_sides (
 option_fulfillment_side_sk BIGINT NOT NULL,
 option_fulfillment_event_sk BIGINT NOT NULL,
 cat_event_code VARCHAR(8) NOT NULL,
 detail_field VARCHAR(16) NOT NULL,
 order_key_date DATETIME2(7),
 order_id VARCHAR(64),
 side VARCHAR(16) NOT NULL,
 originating_imid VARCHAR(8),
 firm_designated_id VARCHAR(40),
 account_holder_type VARCHAR(16),
 quantity DECIMAL(38, 18),
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 CONSTRAINT pk_fact_opfs PRIMARY KEY NONCLUSTERED (option_fulfillment_side_sk) NOT ENFORCED,
 CONSTRAINT chk_fact_opfs_code CHECK (cat_event_code IN ('MOOF','MOOFS','MOFA')),
 CONSTRAINT chk_fact_opfs_req_order_key_date CHECK (cat_event_code NOT IN ('MOOFS') OR order_key_date IS NOT NULL),
 CONSTRAINT chk_fact_opfs_req_order_id CHECK (cat_event_code NOT IN ('MOOFS') OR order_id IS NOT NULL),
 CONSTRAINT chk_fact_opfs_req_quantity CHECK (cat_event_code NOT IN ('MOOFS') OR quantity IS NOT NULL)
);

CREATE TABLE gold.fact_option_allocation_events (
 option_allocation_event_sk BIGINT NOT NULL,
 event_date DATE NOT NULL,
 event_timestamp DATETIME2(7) NOT NULL,
 date_sk INT NOT NULL,
 cat_reporter_sk BIGINT NOT NULL,
 party_sk BIGINT NOT NULL,
 instrument_sk BIGINT,
 venue_sk BIGINT,
 account_sk BIGINT,
 desk_sk BIGINT,
 trader_sk BIGINT,
 event_type_sk INT NOT NULL,
 firm_roe_id VARCHAR(64) NOT NULL,
 action_type VARCHAR(16) NOT NULL,
 error_roe_id VARCHAR(40),
 cat_event_code VARCHAR(8) NOT NULL,
 cat_reporter_imid VARCHAR(8) NOT NULL,
 allocation_key_date DATETIME2(7) NOT NULL,
 allocation_id VARCHAR(64) NOT NULL,
 option_id VARCHAR(22) NOT NULL,
 cancel_flag BIT NOT NULL,
 cancel_timestamp DATETIME2(7),
 quantity DECIMAL(38, 18) NOT NULL,
 price DECIMAL(38, 18) NOT NULL,
 side VARCHAR(16) NOT NULL,
 firm_designated_id VARCHAR(40) NOT NULL,
 institution_flag BIT NOT NULL,
 trade_date DATE NOT NULL,
 settlement_date DATE,
 allocation_type VARCHAR(16) NOT NULL,
 correspondent_crd BIGINT,
 new_order_fdid VARCHAR(40),
 allocation_instruction_time DATETIME2(7),
 occ_clearing_member_id VARCHAR(40),
 account_holder_type VARCHAR(16) NOT NULL,
 prior_allocation_key_date DATETIME2(7),
 prior_allocation_id VARCHAR(64),
 source_file VARCHAR(256) NOT NULL,
 source_batch_id VARCHAR(64) NOT NULL,
 dv2_source_hk VARCHAR(64) NOT NULL,
 quality_outcome VARCHAR(16),
 CONSTRAINT pk_fact_opae PRIMARY KEY NONCLUSTERED (option_allocation_event_sk) NOT ENFORCED,
 CONSTRAINT chk_fact_opae_code CHECK (cat_event_code IN (
 'MOPA','MOAA'
 )),
 CONSTRAINT chk_fact_opae_action_type CHECK (action_type IN ('NEW','COR','RPR')),
 CONSTRAINT chk_fact_opae_rpr_error_roe_id CHECK (action_type <> 'RPR' OR error_roe_id IS NOT NULL),
 CONSTRAINT chk_fact_opae_new_error_roe_id CHECK (action_type <> 'NEW' OR error_roe_id IS NULL)
);

-- SUPERSEDED 2026-12-26 by fact_option_trade_events, fact_option_fulfillment_events and their side tables.
-- Kept, unchanged, until the notebook that loads it is moved. Do not build on it.
CREATE TABLE gold.fact_option_executions (
    option_execution_sk         BIGINT IDENTITY(1,1) NOT NULL,
    event_dts                   DATETIME2(7) NOT NULL,
    event_date                  DATE NOT NULL,
    date_sk                     BIGINT NOT NULL,
    instrument_sk               BIGINT NOT NULL,
    party_sk                    BIGINT NOT NULL,
    venue_sk                    BIGINT,
    event_type_sk               BIGINT NOT NULL,
    option_id                   VARCHAR(22) NOT NULL,
    cat_event_code              VARCHAR(8)  NOT NULL,
    trade_id                    VARCHAR(64),
    trade_key_date              DATETIME2(7),           -- CAT IM v4.1.0r15 section 5.1.11 row 6 (MOOT)
    fulfillment_id              VARCHAR(64),
    fill_key_date               DATETIME2(7),           -- CAT IM v4.1.0r15 section 5.1.12.1 row 6 (MOOF/MOOFS)
    prior_fulfillment_id        VARCHAR(64),
    prior_fill_key_date         DATETIME2(7),           -- CAT IM v4.1.0r15 section 5.1.12.3 row 9 (MOFA)
    quantity                    DECIMAL(38, 18) NOT NULL,
    price                       DECIMAL(38, 18) NOT NULL,
    capacity                    VARCHAR(12),
    tape_trade_id               VARCHAR(40),
    market_center_id            VARCHAR(8),
    side_details_ind            VARCHAR(4),
    clearing_firm               BIGINT,
    fulfillment_link_type       VARCHAR(8),
    cancel_flag                 BIT,
    cancel_timestamp            DATETIME2(7),
    multi_leg_ind               BIT,
    source_file                 VARCHAR(256) NOT NULL,
    source_batch_id             VARCHAR(64)  NOT NULL,
    dv2_source_hk               VARCHAR(64)  NOT NULL,
    quality_outcome             VARCHAR(16),
    CONSTRAINT pk_fact_option_execution PRIMARY KEY NONCLUSTERED (option_execution_sk) NOT ENFORCED,
    CONSTRAINT chk_fact_oex_code CHECK (cat_event_code IN ('MOOT','MOOF','MOOFS','MOFA'))
);

-- SUPERSEDED 2026-12-26 by fact_option_allocation_events.
-- Kept, unchanged, until the notebook that loads it is moved. Do not build on it.
CREATE TABLE gold.fact_option_allocations (
    option_allocation_sk        BIGINT IDENTITY(1,1) NOT NULL,
    event_dts                   DATETIME2(7) NOT NULL,
    event_date                  DATE NOT NULL,
    date_sk                     BIGINT NOT NULL,
    instrument_sk               BIGINT NOT NULL,
    party_sk                    BIGINT NOT NULL,
    account_sk                  BIGINT,
    event_type_sk               BIGINT NOT NULL,
    option_id                   VARCHAR(22) NOT NULL,
    cat_event_code              VARCHAR(8) NOT NULL,
    allocation_id               VARCHAR(64) NOT NULL,
    allocation_key_date         DATETIME2(7) NOT NULL,  -- CAT IM v4.1.0r15 section 5.1.13.1 row 6 (MOPA/MOAA)
    prior_allocation_id         VARCHAR(64),
    prior_allocation_key_date   DATETIME2(7),           -- CAT IM v4.1.0r15 section 5.1.13.2 row 8 (MOAA)
    side                        VARCHAR(8),
    quantity                    DECIMAL(38, 18) NOT NULL,
    price                       DECIMAL(38, 18),
    firm_designated_id          VARCHAR(40) NOT NULL,
    new_order_fdid              VARCHAR(40),
    correspondent_crd           BIGINT,
    occ_clearing_member_id      VARCHAR(40),
    trade_date                  DATE,
    settlement_date             DATE,
    allocation_type             VARCHAR(8),
    institution_flag            BIT,
    account_holder_type         VARCHAR(2),
    allocation_instruction_time DATETIME2(7),           -- CAT IM v4.1.0r15 section 5.1.13.1 row 24 (MOPA/MOAA)
    cancel_flag                 BIT,
    cancel_timestamp            DATETIME2(7),
    source_file                 VARCHAR(256) NOT NULL,
    source_batch_id             VARCHAR(64)  NOT NULL,
    dv2_source_hk               VARCHAR(64)  NOT NULL,
    quality_outcome             VARCHAR(16),
    CONSTRAINT pk_fact_option_allocation PRIMARY KEY NONCLUSTERED (option_allocation_sk) NOT ENFORCED,
    CONSTRAINT chk_fact_oal_code CHECK (cat_event_code IN ('MOPA','MOAA'))
);
