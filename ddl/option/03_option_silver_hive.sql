-- Simple-option Silver-layer DDL (Apache Hive).
--
-- THE OPTION EVENT MODEL IS IN 08_option_events_silver_hive.sql (2026-12-26). Of the Silver tables here, hub_option_order and
-- hub_option_instrument are part of it; the other four are superseded by it and are marked so below.
-- Hive does not enforce PRIMARY KEY / FOREIGN KEY / CHECK; documented as comments.

-- hub_option_order: the hub of the option order family of the event model in 08_option_events_silver_hive.sql.
-- Changed 2026-12-26: its business key is the Order Key of CAT IM Tech Specs v4.2.0r4, Section 5.1
-- (orderKeyDate, CATReporterIMID, optionID, orderID). Until then it had no optionID, and held the key date
-- as a DATE; orderKeyDate is a Timestamp. It is no longer partitioned by the key date.
-- MIGRATION NEEDED: this statement creates the table, it does not change one. A hub_option_order that is
-- already deployed keeps its old columns and its old hash keys. It needs a migration, which is not
-- written here: the new column, the new type, and new keys in the hub and in every table that holds
-- option_order_hk.
CREATE TABLE IF NOT EXISTS silver.hub_option_order (
 option_order_hk STRING COMMENT 'SHA-256(orderKeyDate || CATReporterIMID || optionID || orderID)',
 option_order_bk_orderID STRING,
 option_order_bk_keyDate TIMESTAMP COMMENT 'CAT orderKeyDate, a timestamp',
 option_order_bk_optionID STRING COMMENT 'CAT optionID, the OSI symbol of the option',
 option_order_bk_imid STRING COMMENT 'CAT Reporter IMID the record was reported under',
 load_dts TIMESTAMP,
 record_source STRING,
 dv2_source_hk STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'DV2 Hub: Simple option orders. Business key is (orderKeyDate, CATReporterIMID, optionID, orderID), the Order Key of CAT IM Section 5.1.');

CREATE TABLE IF NOT EXISTS silver.hub_option_instrument (
    option_instrument_hk        STRING,
    option_id_bk                STRING,
    is_flex                     BOOLEAN,
    load_dts                    TIMESTAMP,
    record_source               STRING,
    dv2_source_hk               STRING
)
STORED AS PARQUET;

-- SUPERSEDED 2026-12-26 by link_option_order_event, link_option_trade_event, link_option_fulfillment_event and link_option_allocation_event in 08_option_events_silver_hive.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.link_option_event (
    option_event_hk             STRING,
    option_order_hk             STRING,
    option_instrument_hk        STRING,
    event_code                  STRING COMMENT 'CHECK in Section 5.1 codes',
    event_timestamp             TIMESTAMP,
    event_type_hk               STRING,
    venue_hk                    STRING,
    sender_party_hk             STRING,
    receiver_party_hk           STRING,
    load_dts                    TIMESTAMP,
    record_source               STRING,
    dv2_source_hk               STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET;

-- SUPERSEDED 2026-12-26 by the parent order key columns of sat_option_order_event_state in 08_option_events_silver_hive.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.link_option_child_order (
    option_child_order_hk       STRING,
    parent_option_order_hk      STRING,
    child_option_order_hk       STRING,
    load_dts                    TIMESTAMP,
    record_source               STRING,
    dv2_source_hk               STRING
)
STORED AS PARQUET;

-- SUPERSEDED 2026-12-26 by sat_option_order_event_state in 08_option_events_silver_hive.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.sat_option_order_state (
    option_order_hk             STRING,
    load_dts                    TIMESTAMP,
    load_end_dts                TIMESTAMP,
    hash_diff                   STRING,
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
    record_source               STRING
)
STORED AS PARQUET;

-- SUPERSEDED 2026-12-26 by the four sat_option_<family>_event_state tables and the two sat_option_<family>_side tables in 08_option_events_silver_hive.sql.
-- Kept, unchanged, until the notebooks that read it are moved. Do not build on it. It still lists the five
-- simple option quote events that CAT IM v4.2.0 retired.
CREATE TABLE IF NOT EXISTS silver.sat_option_event_state (
    option_event_hk             STRING,
    load_dts                    TIMESTAMP,
    load_end_dts                TIMESTAMP,
    hash_diff                   STRING,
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
    record_source               STRING
)
STORED AS PARQUET;
