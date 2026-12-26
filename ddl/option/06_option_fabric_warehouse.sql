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

CREATE TABLE gold.fact_option_order_events (
    option_event_sk             BIGINT IDENTITY(1,1) NOT NULL,
    event_dts                   DATETIME2(7) NOT NULL,
    event_date                  DATE NOT NULL,
    date_sk                     BIGINT NOT NULL,
    instrument_sk               BIGINT NOT NULL,
    party_sk                    BIGINT NOT NULL,
    trader_sk                   BIGINT,
    desk_sk                     BIGINT,
    account_sk                  BIGINT,
    venue_sk                    BIGINT,
    event_type_sk               BIGINT NOT NULL,
    option_id                   VARCHAR(22) NOT NULL,
    cat_order_id                VARCHAR(64) NOT NULL,
    cat_event_code              VARCHAR(8)  NOT NULL,
    side                        VARCHAR(8),
    price                       DECIMAL(38, 18),
    quantity                    DECIMAL(38, 18),
    leaves_qty                  DECIMAL(38, 18),
    cancel_qty                  DECIMAL(38, 18),
    order_type                  VARCHAR(12),
    time_in_force               VARCHAR(8),
    trading_session             VARCHAR(16),
    open_close_indicator        VARCHAR(2),
    handling_instructions       VARCHAR(32),
    net_price                   DECIMAL(38, 18),
    parent_order_id             VARCHAR(64),
    prior_order_id              VARCHAR(64),
    initiator                   VARCHAR(8),
    trigger_price               DECIMAL(38, 18),
    -- CAT IM v4.1.0r15 spec-mapping columns added in Tier 17.4
    order_key_date              DATETIME2(7) NOT NULL,  -- section 5.1.1 row 6 orderKeyDate
    event_timestamp             DATETIME2(7) NOT NULL,  -- section 5.1.1 row 9 eventTimestamp
    manual_flag                 BIT NOT NULL,           -- section 5.1.1 row 10 manualFlag
    manual_order_key_date       DATETIME2(7),           -- section 5.1.1 row 11 manualOrderKeyDate
    manual_order_id             VARCHAR(64),            -- section 5.1.1 row 12 manualOrderID
    electronic_dup_flag         BIT NOT NULL,           -- section 5.1.1 row 13 electronicDupFlag
    electronic_timestamp        DATETIME2(7),           -- section 5.1.1 row 14 electronicTimestamp
    dept_type                   VARCHAR(16) NOT NULL,   -- section 5.1.1 row 15 deptType
    min_qty                     DECIMAL(38, 18),        -- section 5.1.1 row 19 minQty
    solicitation_flag           BIT NOT NULL,           -- section 5.1.1 row 28 solicitationFlag
    rfq_id                      VARCHAR(64),            -- section 5.1.1 row 32 RFQID
    representative_ind          VARCHAR(4),             -- section 5.1.1 row 30 representativeInd
    exch_origin_code            VARCHAR(8),             -- section 5.1.3 row 28 exchOriginCode
    firm_designated_id          VARCHAR(40),            -- section 5.1.1 row 24 firmDesignatedID
    account_holder_type         VARCHAR(2),             -- section 5.1.1 row 25 accountHolderType
    affiliate_flag              BIT,                    -- section 5.1.1 row 26 affiliateFlag
    sender_imid                 VARCHAR(8),             -- section 5.1.3 row 14 senderIMID
    receiver_imid               VARCHAR(8),             -- section 5.1.4 row 15 receiverIMID
    sender_type                 VARCHAR(8) NOT NULL,    -- section 5.1.4 row 17 senderType
    originating_imid            VARCHAR(8),             -- section 5.1.3 row 9 originatingIMID
    destination                 VARCHAR(8)  NOT NULL,   -- section 5.1.3 row 15 destination
    destination_type            VARCHAR(4)  NOT NULL,   -- section 5.1.3 row 16 destinationType
    routed_order_id             VARCHAR(64),            -- section 5.1.3 row 17 routedOrderID
    session                     VARCHAR(40),            -- section 5.1.3 row 18 session
    route_rejected_flag         BIT,                    -- section 5.1.3 row 27 routeRejectedFlag
    multi_leg_ind               BIT,                    -- section 5.1.3 row 30 multiLegInd
    paired_order_id             VARCHAR(64),            -- section 5.1.3 row 34 pairedOrderID
    prior_order_key_date        DATETIME2(7),           -- section 5.1.7 row 9 priorOrderKeyDate
    parent_order_key_date       DATETIME2(7),           -- section 5.1.6.1 row 9 parentOrderKeyDate
    request_timestamp           DATETIME2(7),           -- section 5.1.7 row 33 requestTimestamp
    source_file                 VARCHAR(256) NOT NULL,
    source_batch_id             VARCHAR(64)  NOT NULL,
    dv2_source_hk               VARCHAR(64)  NOT NULL,
    quality_outcome             VARCHAR(16),
    CONSTRAINT pk_fact_option_event PRIMARY KEY NONCLUSTERED (option_event_sk) NOT ENFORCED,
    CONSTRAINT chk_fact_oe_code CHECK (cat_event_code IN (
        'MONO','MONOS','MOOR','MOMR','MOCR','MOORS','MOMRS','MOCRS','MOOA',
        'MOIR','MOIM','MOIC','MOIMR','MOICR',
        'MOCO','MOCOM','MOCOC',
        'MOOM','MOOMS','MOOMR','MOOJ','MOOC','MOOCR',
        'MONQ','MORQ','MOQR','MOQC','MOQM',
        'MOOE')),
    -- The five option quote events were retired by CAT IM Tech Specs v4.2.0. The release went into
    -- production on 2026-12-07 (CAT newsletter of 2026-12-17, p.4; the revision history of v4.2.0r4,
    -- PDF p.37, had planned December 14). Records of an earlier Event Date are history and still load.
    CONSTRAINT chk_fact_oe_retired CHECK (
        cat_event_code NOT IN ('MONQ','MORQ','MOQR','MOQC','MOQM') OR event_date < CAST('2026-12-07' AS DATE))
);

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
