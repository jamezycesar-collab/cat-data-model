-- Simple-option Silver-layer DDL (Delta Lake / Databricks).
--
-- THE OPTION EVENT MODEL IS IN 07_option_events_silver_delta.sql (2026-12-26). Of the tables here,
-- hub_option_order and hub_option_instrument are part of it; the other four are superseded by it and
-- are marked so below.
--
-- Source of the superseded tables: FINRA CAT IM Tech Specs v4.1.0r15 Section 5.1 (Simple Option Events).
-- They cover the 35 simple-option event codes of that version:
--   MONO MONOS MOOR MOMR MOCR MOORS MOMRS MOCRS MOOA
--   MOIR MOIM MOIC MOIMR MOICR
--   MOCO MOCOM MOCOC
--   MOOM MOOMS MOOMR MOOJ MOOC MOOCR
--   MONQ MORQ MOQR MOQC MOQM
--   MOOT MOOF MOOFS MOFA MOPA MOAA MOOE
--
-- Structurally parallels equity Silver (hub_order / link_order_event / etc)
-- with optionID as the instrument identifier rather than symbol. Multi-leg
-- option events live in ddl/multileg/ and are not covered here.


-- hub_option_order: the hub of the option order family of the event model in 07_option_events_silver_delta.sql.
-- Changed 2026-12-26: its business key is the Order Key of CAT IM Tech Specs v4.2.0r4, Section 5.1
-- (orderKeyDate, CATReporterIMID, optionID, orderID). Until then it had no optionID, and held the key date
-- as a DATE; orderKeyDate is a Timestamp. It is no longer partitioned by the key date.
-- MIGRATION NEEDED: this statement creates the table, it does not change one. A hub_option_order that is
-- already deployed keeps its old columns and its old hash keys. It needs a migration, which is not
-- written here: the new column, the new type, and new keys in the hub and in every table that holds
-- option_order_hk.
CREATE TABLE IF NOT EXISTS silver.hub_option_order (
 option_order_hk STRING NOT NULL, -- SHA-256(orderKeyDate || CATReporterIMID || optionID || orderID)
 option_order_bk_orderID STRING NOT NULL,
 option_order_bk_keyDate TIMESTAMP NOT NULL, -- CAT orderKeyDate, a timestamp
 option_order_bk_optionID STRING NOT NULL, -- CAT optionID, the OSI symbol of the option
 option_order_bk_imid STRING NOT NULL, -- CAT Reporter IMID the record was reported under
 load_dts TIMESTAMP NOT NULL,
 record_source STRING NOT NULL,
 dv2_source_hk STRING NOT NULL,
 CONSTRAINT pk_hub_option_order PRIMARY KEY (option_order_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Simple option orders. Business key is (orderKeyDate, CATReporterIMID, optionID, orderID), the Order Key of CAT IM Section 5.1.';


CREATE TABLE IF NOT EXISTS silver.hub_option_instrument (
    option_instrument_hk        STRING NOT NULL,
    option_id_bk                STRING NOT NULL,        -- 21-char OSI Symbol; 22-char with FLEX prefix
    is_flex                     BOOLEAN NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    CONSTRAINT pk_hub_option_instrument PRIMARY KEY (option_instrument_hk)
)
USING DELTA
COMMENT 'DV2 Hub: Option instruments keyed on the OSI Symbol (Section 2.4.4).';


-- SUPERSEDED 2026-12-26 by link_option_order_event, link_option_trade_event, link_option_fulfillment_event and link_option_allocation_event in 07_option_events_silver_delta.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.link_option_event (
    option_event_hk             STRING NOT NULL,
    option_order_hk             STRING NOT NULL,
    option_instrument_hk        STRING NOT NULL,
    event_code                  STRING NOT NULL,
    event_timestamp             TIMESTAMP NOT NULL,
    event_type_hk               STRING NOT NULL,
    venue_hk                    STRING,
    sender_party_hk             STRING,
    receiver_party_hk           STRING,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    CONSTRAINT pk_link_option_event PRIMARY KEY (option_event_hk),
    CONSTRAINT fk_link_oe_order  FOREIGN KEY (option_order_hk)
        REFERENCES silver.hub_option_order (option_order_hk),
    CONSTRAINT fk_link_oe_instr  FOREIGN KEY (option_instrument_hk)
        REFERENCES silver.hub_option_instrument (option_instrument_hk),
    CONSTRAINT fk_link_oe_evtype FOREIGN KEY (event_type_hk)
        REFERENCES silver.hub_event_type (event_type_hk),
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
PARTITIONED BY (DATE(event_timestamp))
COMMENT 'DV2 Link: First-class event for every Section 5.1 simple-option CAT event.';


-- SUPERSEDED 2026-12-26 by the parent order key columns of sat_option_order_event_state in 07_option_events_silver_delta.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.link_option_child_order (
    option_child_order_hk       STRING NOT NULL,
    parent_option_order_hk      STRING NOT NULL,
    child_option_order_hk       STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL,
    CONSTRAINT pk_link_option_child PRIMARY KEY (option_child_order_hk),
    CONSTRAINT fk_link_ochild_parent FOREIGN KEY (parent_option_order_hk)
        REFERENCES silver.hub_option_order (option_order_hk),
    CONSTRAINT fk_link_ochild_child  FOREIGN KEY (child_option_order_hk)
        REFERENCES silver.hub_option_order (option_order_hk)
)
USING DELTA
COMMENT 'DV2 Link: Parent/child for option Child Order family (MOCO, MOCOM, MOCOC).';


-- SUPERSEDED 2026-12-26 by sat_option_order_event_state in 07_option_events_silver_delta.sql.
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
    record_source               STRING NOT NULL,
    CONSTRAINT pk_sat_option_order PRIMARY KEY (option_order_hk, load_dts),
    CONSTRAINT fk_sat_option_order FOREIGN KEY (option_order_hk)
        REFERENCES silver.hub_option_order (option_order_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: SCD2 attributes of the option order header.';


-- SUPERSEDED 2026-12-26 by the four sat_option_<family>_event_state tables and the two sat_option_<family>_side tables in 07_option_events_silver_delta.sql.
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
    record_source               STRING NOT NULL,
    CONSTRAINT pk_sat_option_event PRIMARY KEY (option_event_hk, load_dts),
    CONSTRAINT fk_sat_option_event FOREIGN KEY (option_event_hk)
        REFERENCES silver.link_option_event (option_event_hk)
)
USING DELTA
COMMENT 'DV2 Satellite: Per-event attributes for simple-option CAT events.';
