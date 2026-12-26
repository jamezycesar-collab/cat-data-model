-- Simple-option event Silver-layer DDL (Microsoft Fabric Lakehouse).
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
-- 05_option_silver_fabric_lakehouse.sql, where it has always been. Its key was changed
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
-- Primary and foreign keys are not declared in this dialect. They are in the Delta file.


CREATE TABLE IF NOT EXISTS silver.hub_option_trade (
    option_trade_hk            STRING NOT NULL,
    option_trade_bk_tradeID    STRING NOT NULL,
    option_trade_bk_keyDate    TIMESTAMP NOT NULL,
    option_trade_bk_optionID   STRING NOT NULL,
    option_trade_bk_imid       STRING NOT NULL,
    load_dts                   TIMESTAMP NOT NULL,
    record_source              STRING NOT NULL,
    dv2_source_hk              STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Simple option trades. Business key is (tradeKeyDate, CATReporterIMID, optionID, tradeID), the Trade Key of CAT IM Section 5.1.';


CREATE TABLE IF NOT EXISTS silver.hub_option_fulfillment (
    option_fulfillment_hk                 STRING NOT NULL,
    option_fulfillment_bk_fulfillmentID   STRING NOT NULL,
    option_fulfillment_bk_keyDate         TIMESTAMP NOT NULL,
    option_fulfillment_bk_optionID        STRING NOT NULL,
    option_fulfillment_bk_imid            STRING NOT NULL,
    load_dts                              TIMESTAMP NOT NULL,
    record_source                         STRING NOT NULL,
    dv2_source_hk                         STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Simple option order fulfillments. Business key is (fillKeyDate, CATReporterIMID, optionID, fulfillmentID), the Fulfillment Key of CAT IM Section 5.1.';


CREATE TABLE IF NOT EXISTS silver.hub_option_allocation (
    option_allocation_hk                STRING NOT NULL,
    option_allocation_bk_allocationID   STRING NOT NULL,
    option_allocation_bk_keyDate        TIMESTAMP NOT NULL,
    option_allocation_bk_optionID       STRING NOT NULL,
    option_allocation_bk_imid           STRING NOT NULL,
    load_dts                            TIMESTAMP NOT NULL,
    record_source                       STRING NOT NULL,
    dv2_source_hk                       STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Simple option post-trade allocations. Business key is (allocationKeyDate, CATReporterIMID, optionID, allocationID), the Allocation Key of CAT IM Section 5.1.';


CREATE TABLE IF NOT EXISTS silver.link_option_order_event (
    option_order_event_hk   STRING NOT NULL,
    option_order_hk         STRING NOT NULL,
    firm_roe_id             STRING NOT NULL,
    event_code              STRING NOT NULL,
    event_timestamp         TIMESTAMP NOT NULL,
    event_date              DATE NOT NULL,
    cat_reporter_hk         STRING NOT NULL,
    cat_reporter_imid       STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    record_source           STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL,
    CONSTRAINT chk_link_opoe_code CHECK (event_code IN (
        'MONO','MONOS','MOOR','MOMR','MOCR','MOORS','MOMRS','MOCRS','MOOA','MOIR',
        'MOIM','MOIC','MOIMR','MOICR','MOCO','MOCOM','MOCOC','MOOM','MOOMS','MOOMR',
        'MOOJ','MOOC','MOOCR','MOOE'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 24 simple option order events of CAT IM Section 5.1 (MONO to MOOE). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_trade_event (
    option_trade_event_hk   STRING NOT NULL,
    option_trade_hk         STRING NOT NULL,
    firm_roe_id             STRING NOT NULL,
    event_code              STRING NOT NULL,
    event_timestamp         TIMESTAMP NOT NULL,
    event_date              DATE NOT NULL,
    cat_reporter_hk         STRING NOT NULL,
    cat_reporter_imid       STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    record_source           STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL,
    CONSTRAINT chk_link_opte_code CHECK (event_code IN (
        'MOOT'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for the one simple option trade event of CAT IM Section 5.1 (MOOT). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_fulfillment_event (
    option_fulfillment_event_hk   STRING NOT NULL,
    option_fulfillment_hk         STRING NOT NULL,
    firm_roe_id                   STRING NOT NULL,
    event_code                    STRING NOT NULL,
    event_timestamp               TIMESTAMP NOT NULL,
    event_date                    DATE NOT NULL,
    cat_reporter_hk               STRING NOT NULL,
    cat_reporter_imid             STRING NOT NULL,
    load_dts                      TIMESTAMP NOT NULL,
    record_source                 STRING NOT NULL,
    dv2_source_hk                 STRING NOT NULL,
    CONSTRAINT chk_link_opfe_code CHECK (event_code IN (
        'MOOF','MOOFS','MOFA'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 3 simple option fulfillment events of CAT IM Section 5.1 (MOOF to MOFA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_allocation_event (
    option_allocation_event_hk   STRING NOT NULL,
    option_allocation_hk         STRING NOT NULL,
    firm_roe_id                  STRING NOT NULL,
    event_code                   STRING NOT NULL,
    event_timestamp              TIMESTAMP NOT NULL,
    event_date                   DATE NOT NULL,
    cat_reporter_hk              STRING NOT NULL,
    cat_reporter_imid            STRING NOT NULL,
    load_dts                     TIMESTAMP NOT NULL,
    record_source                STRING NOT NULL,
    dv2_source_hk                STRING NOT NULL,
    CONSTRAINT chk_link_opae_code CHECK (event_code IN (
        'MOPA','MOAA'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 2 simple option allocation events of CAT IM Section 5.1 (MOPA to MOAA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_option_order_rfq (
    option_order_rfq_hk   STRING NOT NULL,
    option_order_hk       STRING NOT NULL,
    rfq_hk                STRING NOT NULL,
    load_dts              TIMESTAMP NOT NULL,
    record_source         STRING NOT NULL,
    dv2_source_hk         STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Link: A simple option order that responds to, or results from, a request for quote. From the RFQID of the New Option Order event.';


CREATE TABLE IF NOT EXISTS silver.sat_option_order_event_state (
    option_order_event_hk        STRING NOT NULL,
    load_dts                     TIMESTAMP NOT NULL,
    load_end_dts                 TIMESTAMP,
    hash_diff                    STRING NOT NULL,
    cat_reporter_imid_on_event   STRING,
    action_type                  STRING,
    error_roe_id                 STRING,
    manual_flag                  BOOLEAN,
    manual_order_key_date        TIMESTAMP,
    manual_order_id              STRING,
    electronic_dup_flag          BOOLEAN,
    electronic_timestamp         TIMESTAMP,
    dept_type                    STRING,
    side                         STRING,
    price                        DECIMAL(38, 18),
    quantity                     DECIMAL(38, 18),
    min_qty                      DECIMAL(38, 18),
    order_type                   STRING,
    time_in_force                STRING,
    trading_session              STRING,
    handling_instructions        STRING,
    firm_designated_id           STRING,
    account_holder_type          STRING,
    affiliate_flag               BOOLEAN,
    solicitation_flag            BOOLEAN,
    open_close_indicator         STRING,
    representative_ind           STRING,
    rfq_id                       STRING,
    net_price                    DECIMAL(38, 18),
    originating_imid             STRING,
    sender_imid                  STRING,
    destination                  STRING,
    destination_type             STRING,
    routed_order_id              STRING,
    session                      STRING,
    route_rejected_flag          BOOLEAN,
    exch_origin_code             STRING,
    multi_leg_ind                BOOLEAN,
    paired_order_id              STRING,
    prior_routed_order_id        STRING,
    dup_roid_cond                BOOLEAN,
    cancel_qty                   DECIMAL(38, 18),
    receiver_imid                STRING,
    sender_type                  STRING,
    parent_order_key_date        TIMESTAMP,
    parent_order_id              STRING,
    receiving_desk_type          STRING,
    desk_order_id                STRING,
    prior_order_key_date         TIMESTAMP,
    prior_order_id               STRING,
    initiator                    STRING,
    leaves_quantity              DECIMAL(38, 18),
    request_timestamp            TIMESTAMP,
    prior_desk_order_id          STRING,
    trigger_price                DECIMAL(38, 18),
    aggregated_orders_json       STRING,
    option_instrument_hk         STRING,
    venue_hk                     STRING,
    account_hk                   STRING,
    desk_hk                      STRING,
    trader_hk                    STRING,
    raw_payload_json             STRING,
    record_source                STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option order event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_trade_event_state (
    option_trade_event_hk        STRING NOT NULL,
    load_dts                     TIMESTAMP NOT NULL,
    load_end_dts                 TIMESTAMP,
    hash_diff                    STRING NOT NULL,
    cat_reporter_imid_on_event   STRING,
    action_type                  STRING,
    error_roe_id                 STRING,
    manual_flag                  BOOLEAN,
    electronic_timestamp         TIMESTAMP,
    cancel_flag                  BOOLEAN,
    cancel_timestamp             TIMESTAMP,
    quantity                     DECIMAL(38, 18),
    price                        DECIMAL(38, 18),
    capacity                     STRING,
    tape_trade_id                STRING,
    side_details_ind             STRING,
    market_center_id             STRING,
    multi_leg_ind                BOOLEAN,
    clearing_firm                BIGINT,
    option_instrument_hk         STRING,
    venue_hk                     STRING,
    account_hk                   STRING,
    desk_hk                      STRING,
    trader_hk                    STRING,
    raw_payload_json             STRING,
    record_source                STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option trade event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_fulfillment_event_state (
    option_fulfillment_event_hk   STRING NOT NULL,
    load_dts                      TIMESTAMP NOT NULL,
    load_end_dts                  TIMESTAMP,
    hash_diff                     STRING NOT NULL,
    cat_reporter_imid_on_event    STRING,
    action_type                   STRING,
    error_roe_id                  STRING,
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
    option_instrument_hk          STRING,
    venue_hk                      STRING,
    account_hk                    STRING,
    desk_hk                       STRING,
    trader_hk                     STRING,
    raw_payload_json              STRING,
    record_source                 STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option fulfillment event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_allocation_event_state (
    option_allocation_event_hk    STRING NOT NULL,
    load_dts                      TIMESTAMP NOT NULL,
    load_end_dts                  TIMESTAMP,
    hash_diff                     STRING NOT NULL,
    cat_reporter_imid_on_event    STRING,
    action_type                   STRING,
    error_roe_id                  STRING,
    cancel_flag                   BOOLEAN,
    cancel_timestamp              TIMESTAMP,
    quantity                      DECIMAL(38, 18),
    price                         DECIMAL(38, 18),
    side                          STRING,
    firm_designated_id            STRING,
    institution_flag              BOOLEAN,
    trade_date                    DATE,
    settlement_date               DATE,
    allocation_type               STRING,
    correspondent_crd             BIGINT,
    new_order_fdid                STRING,
    allocation_instruction_time   TIMESTAMP,
    occ_clearing_member_id        STRING,
    account_holder_type           STRING,
    prior_allocation_key_date     TIMESTAMP,
    prior_allocation_id           STRING,
    option_instrument_hk          STRING,
    venue_hk                      STRING,
    account_hk                    STRING,
    desk_hk                       STRING,
    trader_hk                     STRING,
    raw_payload_json              STRING,
    record_source                 STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each simple option allocation event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_option_trade_side (
    option_trade_event_hk   STRING NOT NULL,
    detail_field            STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    load_end_dts            TIMESTAMP,
    hash_diff               STRING NOT NULL,
    order_key_date          TIMESTAMP,
    order_id                STRING,
    side                    STRING,
    originating_imid        STRING,
    firm_designated_id      STRING,
    account_holder_type     STRING,
    option_order_hk         STRING,
    record_source           STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Trade Side Details of a simple option trade event, one row per side given.';


CREATE TABLE IF NOT EXISTS silver.sat_option_fulfillment_side (
    option_fulfillment_event_hk   STRING NOT NULL,
    detail_field                  STRING NOT NULL,
    load_dts                      TIMESTAMP NOT NULL,
    load_end_dts                  TIMESTAMP,
    hash_diff                     STRING NOT NULL,
    order_key_date                TIMESTAMP,
    order_id                      STRING,
    side                          STRING,
    originating_imid              STRING,
    firm_designated_id            STRING,
    account_holder_type           STRING,
    quantity                      DECIMAL(38, 18),
    option_order_hk               STRING,
    record_source                 STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Options Fulfillment Side Details of a simple option fulfillment event, one row per side given.';
