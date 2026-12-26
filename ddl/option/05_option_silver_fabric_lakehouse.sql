-- Simple-option Silver-layer DDL (Microsoft Fabric Lakehouse).
--
-- THE OPTION EVENT MODEL IS IN 09_option_events_silver_fabric_lakehouse.sql (2026-12-26). Of the Silver tables here, hub_option_order and
-- hub_option_instrument are part of it; the other four are superseded by it and are marked so below.
-- Same Spark-SQL-on-Delta as the Databricks variant.

-- hub_option_order: the hub of the option order family of the event model in 09_option_events_silver_fabric_lakehouse.sql.
-- Changed 2026-12-26: its business key is the Order Key of CAT IM Tech Specs v4.2.0r4, Section 5.1
-- (orderKeyDate, CATReporterIMID, optionID, orderID). Until then it had no optionID, and held the key date
-- as a DATE; orderKeyDate is a Timestamp. It is no longer partitioned by the key date.
-- MIGRATION NEEDED: this statement creates the table, it does not change one. A hub_option_order that is
-- already deployed keeps its old columns and its old hash keys. It needs a migration, which is not
-- written here: the new column, the new type, and new keys in the hub and in every table that holds
-- option_order_hk.
CREATE TABLE IF NOT EXISTS silver.hub_option_order (
    option_order_hk            STRING NOT NULL,
    option_order_bk_orderID    STRING NOT NULL,
    option_order_bk_keyDate    TIMESTAMP NOT NULL,
    option_order_bk_optionID   STRING NOT NULL,
    option_order_bk_imid       STRING NOT NULL,
    load_dts                   TIMESTAMP NOT NULL,
    record_source              STRING NOT NULL,
    dv2_source_hk              STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Simple option orders. Business key is (orderKeyDate, CATReporterIMID, optionID, orderID), the Order Key of CAT IM Section 5.1.';

CREATE TABLE IF NOT EXISTS silver.hub_option_instrument (
    option_instrument_hk        STRING NOT NULL,
    option_id_bk                STRING NOT NULL,
    is_flex                     BOOLEAN NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL
)
USING DELTA;

-- SUPERSEDED 2026-12-26 by link_option_order_event, link_option_trade_event, link_option_fulfillment_event and link_option_allocation_event in 09_option_events_silver_fabric_lakehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.link_option_event (
    option_event_hk             STRING NOT NULL,
    option_order_hk             STRING NOT NULL,
    option_instrument_hk        STRING NOT NULL,
    event_code                  STRING NOT NULL,
    event_timestamp             TIMESTAMP NOT NULL,
    event_date                  DATE NOT NULL,
    event_type_hk               STRING NOT NULL,
    venue_hk                    STRING,
    sender_party_hk             STRING,
    receiver_party_hk           STRING,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    CONSTRAINT chk_link_oe_code CHECK (event_code IN (
        'MONO','MONOS','MOOR','MOMR','MOCR','MOORS','MOMRS','MOCRS','MOOA',
        'MOIR','MOIM','MOIC','MOIMR','MOICR',
        'MOCO','MOCOM','MOCOC',
        'MOOM','MOOMS','MOOMR','MOOJ','MOOC','MOOCR',
        'MONQ','MORQ','MOQR','MOQC','MOQM',
        'MOOT','MOOF','MOOFS','MOFA','MOPA','MOAA','MOOE'
    ))
)
USING DELTA
PARTITIONED BY (event_date);

-- SUPERSEDED 2026-12-26 by the parent order key columns of sat_option_order_event_state in 09_option_events_silver_fabric_lakehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.link_option_child_order (
    option_child_order_hk       STRING NOT NULL,
    parent_option_order_hk      STRING NOT NULL,
    child_option_order_hk       STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL
)
USING DELTA;

-- SUPERSEDED 2026-12-26 by sat_option_order_event_state in 09_option_events_silver_fabric_lakehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.sat_option_order_state (
    option_order_hk             STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    load_end_dts                TIMESTAMP,
    hash_diff                   STRING NOT NULL,
    side                        STRING,
    order_status                STRING,
    order_quantity              DECIMAL(38, 18),
    leaves_quantity             DECIMAL(38, 18),
    limit_price                 DECIMAL(38, 18),
    net_price                   DECIMAL(38, 18),
    time_in_force               STRING,
    trading_session             STRING,
    handling_instructions       STRING,
    open_close_indicator        STRING,
    representative_ind          STRING,
    solicitation_flag           BOOLEAN,
    affiliate_flag              BOOLEAN,
    rfq_id                      STRING,
    record_source               STRING NOT NULL
)
USING DELTA;

-- SUPERSEDED 2026-12-26 by the four sat_option_<family>_event_state tables and the two sat_option_<family>_side tables in 09_option_events_silver_fabric_lakehouse.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.sat_option_event_state (
    option_event_hk             STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    load_end_dts                TIMESTAMP,
    hash_diff                   STRING NOT NULL,
    event_qty                   DECIMAL(38, 18),
    event_price                 DECIMAL(38, 18),
    cancel_qty                  DECIMAL(38, 18),
    cancel_flag                 BOOLEAN,
    cancel_timestamp            TIMESTAMP,
    rejected_flag               BOOLEAN,
    initiator                   STRING,
    capacity                    STRING,
    market_center_id            STRING,
    side_details_ind            STRING,
    clearing_firm               BIGINT,
    fulfillment_id              STRING,
    fulfillment_link_type       STRING,
    occ_clearing_member_id      STRING,
    raw_payload_json            STRING,
    record_source               STRING NOT NULL
)
USING DELTA;

-- Gold facts (same Spark-SQL-on-Delta as Databricks)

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

CREATE TABLE IF NOT EXISTS gold.fact_option_order_events (
    option_order_event_sk    BIGINT NOT NULL,
    event_date               DATE NOT NULL,
    event_timestamp          TIMESTAMP NOT NULL,
    date_sk                  INT NOT NULL,
    cat_reporter_sk          BIGINT NOT NULL,
    party_sk                 BIGINT NOT NULL,
    instrument_sk            BIGINT,
    venue_sk                 BIGINT,
    account_sk               BIGINT,
    desk_sk                  BIGINT,
    trader_sk                BIGINT,
    event_type_sk            INT NOT NULL,
    rfq_sk                   BIGINT,
    firm_roe_id              STRING NOT NULL,
    action_type              STRING NOT NULL,
    error_roe_id             STRING,
    cat_event_code           STRING NOT NULL,
    cat_reporter_imid        STRING NOT NULL,
    order_key_date           TIMESTAMP NOT NULL,
    cat_order_id             STRING NOT NULL,
    option_id                STRING NOT NULL,
    manual_flag              BOOLEAN,
    manual_order_key_date    TIMESTAMP,
    manual_order_id          STRING,
    electronic_dup_flag      BOOLEAN,
    electronic_timestamp     TIMESTAMP,
    dept_type                STRING,
    side                     STRING,
    price                    DECIMAL(38, 18),
    quantity                 DECIMAL(38, 18),
    min_qty                  DECIMAL(38, 18),
    order_type               STRING,
    time_in_force            STRING,
    trading_session          STRING,
    handling_instructions    STRING,
    firm_designated_id       STRING,
    account_holder_type      STRING,
    affiliate_flag           BOOLEAN,
    solicitation_flag        BOOLEAN,
    open_close_indicator     STRING,
    representative_ind       STRING,
    rfq_id                   STRING,
    net_price                DECIMAL(38, 18),
    originating_imid         STRING,
    sender_imid              STRING,
    destination              STRING,
    destination_type         STRING,
    routed_order_id          STRING,
    session                  STRING,
    route_rejected_flag      BOOLEAN,
    exch_origin_code         STRING,
    multi_leg_ind            BOOLEAN,
    paired_order_id          STRING,
    prior_routed_order_id    STRING,
    dup_roid_cond            BOOLEAN,
    cancel_qty               DECIMAL(38, 18),
    receiver_imid            STRING,
    sender_type              STRING,
    parent_order_key_date    TIMESTAMP,
    parent_order_id          STRING,
    receiving_desk_type      STRING,
    desk_order_id            STRING,
    prior_order_key_date     TIMESTAMP,
    prior_order_id           STRING,
    initiator                STRING,
    leaves_quantity          DECIMAL(38, 18),
    request_timestamp        TIMESTAMP,
    prior_desk_order_id      STRING,
    trigger_price            DECIMAL(38, 18),
    aggregated_orders_json   STRING,
    source_file              STRING NOT NULL,
    source_batch_id          STRING NOT NULL,
    dv2_source_hk            STRING NOT NULL,
    quality_outcome          STRING,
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
    option_trade_event_sk   BIGINT NOT NULL,
    event_date              DATE NOT NULL,
    event_timestamp         TIMESTAMP NOT NULL,
    date_sk                 INT NOT NULL,
    cat_reporter_sk         BIGINT NOT NULL,
    party_sk                BIGINT NOT NULL,
    instrument_sk           BIGINT,
    venue_sk                BIGINT,
    account_sk              BIGINT,
    desk_sk                 BIGINT,
    trader_sk               BIGINT,
    event_type_sk           INT NOT NULL,
    firm_roe_id             STRING NOT NULL,
    action_type             STRING NOT NULL,
    error_roe_id            STRING,
    cat_event_code          STRING NOT NULL,
    cat_reporter_imid       STRING NOT NULL,
    trade_key_date          TIMESTAMP NOT NULL,
    trade_id                STRING NOT NULL,
    option_id               STRING NOT NULL,
    manual_flag             BOOLEAN NOT NULL,
    electronic_timestamp    TIMESTAMP,
    cancel_flag             BOOLEAN NOT NULL,
    cancel_timestamp        TIMESTAMP,
    quantity                DECIMAL(38, 18) NOT NULL,
    price                   DECIMAL(38, 18) NOT NULL,
    capacity                STRING NOT NULL,
    tape_trade_id           STRING NOT NULL,
    side_details_ind        STRING NOT NULL,
    market_center_id        STRING NOT NULL,
    multi_leg_ind           BOOLEAN NOT NULL,
    clearing_firm           BIGINT NOT NULL,
    source_file             STRING NOT NULL,
    source_batch_id         STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL,
    quality_outcome         STRING,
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
    option_trade_side_sk    BIGINT NOT NULL,
    option_trade_event_sk   BIGINT NOT NULL,
    cat_event_code          STRING NOT NULL,
    detail_field            STRING NOT NULL,
    order_key_date          TIMESTAMP,
    order_id                STRING,
    side                    STRING NOT NULL,
    originating_imid        STRING,
    firm_designated_id      STRING,
    account_holder_type     STRING,
    source_file             STRING NOT NULL,
    source_batch_id         STRING NOT NULL,
    CONSTRAINT chk_fact_opts_code CHECK (cat_event_code IN ('MOOT'))
)
USING DELTA
COMMENT 'Gold fact: the Trade Side Details of a simple option trade event, one row per side given (buyDetails or sellDetails).';


CREATE TABLE IF NOT EXISTS gold.fact_option_fulfillment_events (
    option_fulfillment_event_sk   BIGINT NOT NULL,
    event_date                    DATE NOT NULL,
    event_timestamp               TIMESTAMP NOT NULL,
    date_sk                       INT NOT NULL,
    cat_reporter_sk               BIGINT NOT NULL,
    party_sk                      BIGINT NOT NULL,
    instrument_sk                 BIGINT,
    venue_sk                      BIGINT,
    account_sk                    BIGINT,
    desk_sk                       BIGINT,
    trader_sk                     BIGINT,
    event_type_sk                 INT NOT NULL,
    firm_roe_id                   STRING NOT NULL,
    action_type                   STRING NOT NULL,
    error_roe_id                  STRING,
    cat_event_code                STRING NOT NULL,
    cat_reporter_imid             STRING NOT NULL,
    fill_key_date                 TIMESTAMP NOT NULL,
    fulfillment_id                STRING NOT NULL,
    option_id                     STRING NOT NULL,
    manual_flag                   BOOLEAN,
    electronic_timestamp          TIMESTAMP,
    quantity                      DECIMAL(38, 18),
    price                         DECIMAL(38, 18),
    fulfillment_link_type         STRING,
    cancel_flag                   BOOLEAN,
    cancel_timestamp              TIMESTAMP,
    prior_fill_key_date           TIMESTAMP,
    prior_fulfillment_id          STRING,
    originating_imid              STRING,
    source_file                   STRING NOT NULL,
    source_batch_id               STRING NOT NULL,
    dv2_source_hk                 STRING NOT NULL,
    quality_outcome               STRING,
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
    option_fulfillment_side_sk    BIGINT NOT NULL,
    option_fulfillment_event_sk   BIGINT NOT NULL,
    cat_event_code                STRING NOT NULL,
    detail_field                  STRING NOT NULL,
    order_key_date                TIMESTAMP,
    order_id                      STRING,
    side                          STRING NOT NULL,
    originating_imid              STRING,
    firm_designated_id            STRING,
    account_holder_type           STRING,
    quantity                      DECIMAL(38, 18),
    source_file                   STRING NOT NULL,
    source_batch_id               STRING NOT NULL,
    CONSTRAINT chk_fact_opfs_code CHECK (cat_event_code IN ('MOOF','MOOFS','MOFA')),
    CONSTRAINT chk_fact_opfs_req_order_key_date CHECK (cat_event_code NOT IN ('MOOFS') OR order_key_date IS NOT NULL),
    CONSTRAINT chk_fact_opfs_req_order_id CHECK (cat_event_code NOT IN ('MOOFS') OR order_id IS NOT NULL),
    CONSTRAINT chk_fact_opfs_req_quantity CHECK (cat_event_code NOT IN ('MOOFS') OR quantity IS NOT NULL)
)
USING DELTA
COMMENT 'Gold fact: the Options Fulfillment Side Details of a simple option fulfillment event, one row per side given (clientDetails or firmDetails).';


CREATE TABLE IF NOT EXISTS gold.fact_option_allocation_events (
    option_allocation_event_sk    BIGINT NOT NULL,
    event_date                    DATE NOT NULL,
    event_timestamp               TIMESTAMP NOT NULL,
    date_sk                       INT NOT NULL,
    cat_reporter_sk               BIGINT NOT NULL,
    party_sk                      BIGINT NOT NULL,
    instrument_sk                 BIGINT,
    venue_sk                      BIGINT,
    account_sk                    BIGINT,
    desk_sk                       BIGINT,
    trader_sk                     BIGINT,
    event_type_sk                 INT NOT NULL,
    firm_roe_id                   STRING NOT NULL,
    action_type                   STRING NOT NULL,
    error_roe_id                  STRING,
    cat_event_code                STRING NOT NULL,
    cat_reporter_imid             STRING NOT NULL,
    allocation_key_date           TIMESTAMP NOT NULL,
    allocation_id                 STRING NOT NULL,
    option_id                     STRING NOT NULL,
    cancel_flag                   BOOLEAN NOT NULL,
    cancel_timestamp              TIMESTAMP,
    quantity                      DECIMAL(38, 18) NOT NULL,
    price                         DECIMAL(38, 18) NOT NULL,
    side                          STRING NOT NULL,
    firm_designated_id            STRING NOT NULL,
    institution_flag              BOOLEAN NOT NULL,
    trade_date                    DATE NOT NULL,
    settlement_date               DATE,
    allocation_type               STRING NOT NULL,
    correspondent_crd             BIGINT,
    new_order_fdid                STRING,
    allocation_instruction_time   TIMESTAMP,
    occ_clearing_member_id        STRING,
    account_holder_type           STRING NOT NULL,
    prior_allocation_key_date     TIMESTAMP,
    prior_allocation_id           STRING,
    source_file                   STRING NOT NULL,
    source_batch_id               STRING NOT NULL,
    dv2_source_hk                 STRING NOT NULL,
    quality_outcome               STRING,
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
    event_date                  DATE NOT NULL,
    date_sk                     BIGINT NOT NULL,
    instrument_sk               BIGINT NOT NULL,
    party_sk                    BIGINT NOT NULL,
    venue_sk                    BIGINT,
    event_type_sk               BIGINT NOT NULL,
    option_id                   STRING NOT NULL,
    cat_event_code              STRING NOT NULL,
    trade_id                    STRING,
    trade_key_date              TIMESTAMP,              -- CAT IM v4.1.0r15 section 5.1.11 row 6 (MOOT)
    fulfillment_id              STRING,
    fill_key_date               TIMESTAMP,              -- CAT IM v4.1.0r15 section 5.1.12.1 row 6 (MOOF/MOOFS)
    prior_fulfillment_id        STRING,
    prior_fill_key_date         TIMESTAMP,              -- CAT IM v4.1.0r15 section 5.1.12.3 row 9 (MOFA)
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
    source_file                 STRING NOT NULL,
    source_batch_id             STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    quality_outcome             STRING
)
USING DELTA
PARTITIONED BY (event_date);

-- SUPERSEDED 2026-12-26 by fact_option_allocation_events.
-- Kept, unchanged, until the notebook that loads it is moved. Do not build on it.
CREATE TABLE IF NOT EXISTS gold.fact_option_allocations (
    option_allocation_sk        BIGINT GENERATED ALWAYS AS IDENTITY,
    event_dts                   TIMESTAMP NOT NULL,
    event_date                  DATE NOT NULL,
    date_sk                     BIGINT NOT NULL,
    instrument_sk               BIGINT NOT NULL,
    party_sk                    BIGINT NOT NULL,
    account_sk                  BIGINT,
    event_type_sk               BIGINT NOT NULL,
    option_id                   STRING NOT NULL,
    cat_event_code              STRING NOT NULL,
    allocation_id               STRING NOT NULL,
    allocation_key_date         TIMESTAMP NOT NULL,     -- CAT IM v4.1.0r15 section 5.1.13.1 row 6 (MOPA/MOAA)
    prior_allocation_id         STRING,
    prior_allocation_key_date   TIMESTAMP,              -- CAT IM v4.1.0r15 section 5.1.13.2 row 8 (MOAA)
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
    allocation_instruction_time TIMESTAMP,              -- CAT IM v4.1.0r15 section 5.1.13.1 row 24 (MOPA/MOAA)
    cancel_flag                 BOOLEAN,
    cancel_timestamp            TIMESTAMP,
    source_file                 STRING NOT NULL,
    source_batch_id             STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    quality_outcome             STRING
)
USING DELTA
PARTITIONED BY (event_date);
