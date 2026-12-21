-- Multi-leg option Silver-layer DDL (Microsoft Fabric Lakehouse).
-- Mirror of 01_multileg_silver_delta.sql for Fabric Lakehouse (Spark SQL on
-- OneLake / Delta Lake). Differences from Databricks Delta:
--   * USING DELTA stays
--   * Identity / surrogate-key generation uses Fabric Lakehouse default
--   * Constraints and CHECK clauses are kept (Fabric Lakehouse supports them)


CREATE TABLE IF NOT EXISTS silver.hub_multileg_order (
    multileg_order_hk           STRING NOT NULL,
    multileg_order_bk_orderID   STRING NOT NULL,
    multileg_order_bk_keyDate   DATE   NOT NULL,
    multileg_order_bk_imid      STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL
)
USING DELTA
PARTITIONED BY (multileg_order_bk_keyDate)
COMMENT 'DV2 Hub: Multi-leg / complex option orders (Fabric Lakehouse).';


CREATE TABLE IF NOT EXISTS silver.hub_multileg_leg (
    multileg_leg_hk             STRING NOT NULL,
    multileg_order_hk           STRING NOT NULL,
    leg_seq                     INT    NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Multi-leg legs (Fabric Lakehouse).';


CREATE TABLE IF NOT EXISTS silver.hub_multileg_quote (
    multileg_quote_hk           STRING NOT NULL,
    multileg_quote_bk_quoteID   STRING NOT NULL,
    multileg_quote_bk_keyDate   DATE NOT NULL,
    multileg_quote_bk_imid      STRING NOT NULL,
    multileg_quote_bk_rfqID     STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL
)
USING DELTA
PARTITIONED BY (multileg_quote_bk_keyDate)
COMMENT 'DV2 Hub: Multi-leg quotes. Business key is (quoteID, quoteKeyDate, CATReporterIMID, RFQID), the Quote Key of CAT IM Section 5.2.8.';


CREATE TABLE IF NOT EXISTS silver.hub_rfq (
    rfq_hk          STRING NOT NULL,
    rfq_bk          STRING NOT NULL,
    load_dts        TIMESTAMP NOT NULL,
    record_source   STRING NOT NULL,
    dv2_source_hk   STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Requests for quote and other solicitations. Business key is (rfq_bk), the RFQID as reported on CAT order and quote events. The specification does not state how widely an RFQID is unique.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_order_leg (
    multileg_order_leg_hk       STRING NOT NULL,
    multileg_order_hk           STRING NOT NULL,
    multileg_leg_hk             STRING NOT NULL,
    instrument_hk               STRING NOT NULL,
    leg_side                    STRING NOT NULL,
    leg_open_close_indicator    STRING,
    leg_ratio                   DECIMAL(10, 4),
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS silver.link_multileg_event (
    multileg_event_hk           STRING NOT NULL,
    multileg_order_hk           STRING NOT NULL,
    firm_roe_id                 STRING NOT NULL,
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
    CONSTRAINT chk_link_mle_code CHECK (event_code IN (
        'MLNO','MLOR','MLMR','MLCR','MLOA','MLIR','MLIM','MLIC','MLIMR','MLICR',
        'MLCO','MLCOM','MLCOC','MLOM','MLOMR','MLOC','MLOCR',
        'MLOS','MLOE'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: The 19 multi-leg order events (Section 5.2 of IM Tech Specs v4.1.0r15). The six quote events are in link_multileg_quote_event.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_quote_event (
    multileg_quote_event_hk   STRING NOT NULL,
    multileg_quote_hk         STRING NOT NULL,
    firm_roe_id               STRING NOT NULL,
    event_code                STRING NOT NULL,
    event_timestamp           TIMESTAMP NOT NULL,
    event_date                DATE NOT NULL,
    venue_hk                  STRING,
    sender_party_hk           STRING,
    receiver_party_hk         STRING,
    load_dts                  TIMESTAMP NOT NULL,
    record_source             STRING NOT NULL,
    dv2_source_hk             STRING NOT NULL,
    CONSTRAINT chk_link_mlqe_code CHECK (event_code IN (
        'MLNQ','MLRQ','MLQS','MLQR','MLQC','MLQM'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the six multi-leg quote events (CAT IM Section 5.2.8). A quote event belongs to a quote, not to an order.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_order_rfq (
    multileg_order_rfq_hk   STRING NOT NULL,
    multileg_order_hk       STRING NOT NULL,
    rfq_hk                  STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    record_source           STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Link: A multi-leg order that responds to, or results from, a request for quote. From the RFQID of the Multi-Leg New Order event.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_quote_rfq (
    multileg_quote_rfq_hk   STRING NOT NULL,
    multileg_quote_hk       STRING NOT NULL,
    rfq_hk                  STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    record_source           STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Link: A multi-leg quote and the request for quote it responds to. From the RFQID every multi-leg quote event carries.';


CREATE TABLE IF NOT EXISTS silver.link_multileg_child_order (
    multileg_child_order_hk     STRING NOT NULL,
    parent_multileg_order_hk    STRING NOT NULL,
    child_multileg_order_hk     STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    record_source               STRING NOT NULL,
    dv2_source_hk               STRING NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_order_state (
    multileg_order_hk           STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    load_end_dts                TIMESTAMP,
    hash_diff                   STRING NOT NULL,
    order_status                STRING,
    order_quantity              DECIMAL(38, 18),
    limit_price                 DECIMAL(38, 18),
    net_price                   DECIMAL(38, 18),
    time_in_force               STRING,
    handling_instructions       STRING,
    representative_ind          BOOLEAN,
    aggregated_orders_json      STRING,
    record_source               STRING NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_leg_state (
    multileg_leg_hk             STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    load_end_dts                TIMESTAMP,
    hash_diff                   STRING NOT NULL,
    leg_quantity                DECIMAL(38, 18),
    leg_price                   DECIMAL(38, 18),
    leg_open_close              STRING,
    leg_ratio                   DECIMAL(10, 4),
    leg_status                  STRING,
    leg_ref_id                  STRING,
    leg_symbol                  STRING,
    leg_option_id               STRING,
    record_source               STRING NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_event_state (
    multileg_event_hk           STRING NOT NULL,
    load_dts                    TIMESTAMP NOT NULL,
    load_end_dts                TIMESTAMP,
    hash_diff                   STRING NOT NULL,
    event_qty                   DECIMAL(38, 18),
    event_price                 DECIMAL(38, 18),
    route_dest_imid             STRING,
    rejected_flag               BOOLEAN,
    cancel_reason               STRING,
    action_type                 STRING,
    error_roe_id                STRING,
    underlying                  STRING,
    manual_flag                 BOOLEAN,
    manual_order_key_date       TIMESTAMP,
    manual_order_id             STRING,
    electronic_dup_flag         BOOLEAN,
    electronic_timestamp        TIMESTAMP,
    dept_type                   STRING,
    price                       DECIMAL(38, 18),
    quantity                    DECIMAL(38, 18),
    min_qty                     DECIMAL(38, 18),
    order_type                  STRING,
    time_in_force               STRING,
    trading_session             STRING,
    handling_instructions       STRING,
    firm_designated_id          STRING,
    account_holder_type         STRING,
    affiliate_flag              BOOLEAN,
    representative_ind          STRING,
    solicitation_flag           BOOLEAN,
    rfq_id                      STRING,
    number_of_legs              INT,
    price_type                  STRING,
    sender_imid                 STRING,
    destination                 STRING,
    destination_type            STRING,
    routed_order_id             STRING,
    session                     STRING,
    route_rejected_flag         BOOLEAN,
    exch_origin_code            STRING,
    paired_order_id             STRING,
    originating_imid            STRING,
    prior_routed_order_id       STRING,
    dup_roid_cond               BOOLEAN,
    cancel_qty                  DECIMAL(38, 18),
    receiver_imid               STRING,
    sender_type                 STRING,
    parent_order_key_date       TIMESTAMP,
    parent_order_id             STRING,
    receiving_desk_type         STRING,
    desk_order_id               STRING,
    prior_order_key_date        TIMESTAMP,
    prior_order_id              STRING,
    initiator                   STRING,
    leaves_qty                  DECIMAL(38, 18),
    request_timestamp           TIMESTAMP,
    prior_desk_order_id         STRING,
    trigger_price               DECIMAL(38, 18),
    aggregated_orders_json      STRING,
    raw_payload_json            STRING,
    record_source               STRING NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS silver.sat_multileg_quote_event_state (
    multileg_quote_event_hk   STRING NOT NULL,
    load_dts                  TIMESTAMP NOT NULL,
    load_end_dts              TIMESTAMP,
    hash_diff                 STRING NOT NULL,
    action_type               STRING,
    error_roe_id              STRING,
    underlying                STRING,
    only_one_quote_flag       BOOLEAN,
    bid_price                 DECIMAL(38, 18),
    bid_qty                   DECIMAL(38, 18),
    ask_price                 DECIMAL(38, 18),
    ask_qty                   DECIMAL(38, 18),
    firm_designated_id        STRING,
    account_holder_type       STRING,
    number_of_legs            INT,
    rfq_id                    STRING,
    rfq_flag                  BOOLEAN,
    quote_price_type          STRING,
    valid_until_duration      DECIMAL(38, 18),
    sender_imid               STRING,
    destination               STRING,
    routed_quote_id           STRING,
    dup_roid_cond             BOOLEAN,
    quote_rejected_flag       BOOLEAN,
    destination_type          STRING,
    received_quote_id         STRING,
    receiver_imid             STRING,
    sender_type               STRING,
    prior_quote_key_date      TIMESTAMP,
    prior_quote_id            STRING,
    raw_payload_json          STRING,
    record_source             STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each multi-leg quote event, as reported.';


CREATE TABLE IF NOT EXISTS silver.sat_multileg_quote_leg (
    multileg_quote_event_hk   STRING NOT NULL,
    leg_seq                   INT NOT NULL,
    load_dts                  TIMESTAMP NOT NULL,
    load_end_dts              TIMESTAMP,
    hash_diff                 STRING NOT NULL,
    leg_ref_id                STRING,
    leg_symbol                STRING,
    leg_option_id             STRING,
    leg_side                  STRING,
    leg_ratio_quantity        DECIMAL(38, 18),
    record_source             STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The legs of a multi-leg quote event, one row per leg.';
