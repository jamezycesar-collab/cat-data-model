-- Equity Silver-layer DDL (Microsoft Fabric Lakehouse).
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
-- Primary and foreign keys are not declared in this dialect. They are in the Delta file.


CREATE TABLE IF NOT EXISTS silver.hub_equity_order (
    equity_order_hk           STRING NOT NULL,
    equity_order_bk_orderID   STRING NOT NULL,
    equity_order_bk_keyDate   TIMESTAMP NOT NULL,
    equity_order_bk_symbol    STRING NOT NULL,
    equity_order_bk_imid      STRING NOT NULL,
    load_dts                  TIMESTAMP NOT NULL,
    record_source             STRING NOT NULL,
    dv2_source_hk             STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Equity orders. Business key is (orderKeyDate, CATReporterIMID, symbol, orderID), the Order Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_quote (
    equity_quote_hk           STRING NOT NULL,
    equity_quote_bk_quoteID   STRING NOT NULL,
    equity_quote_bk_keyDate   TIMESTAMP NOT NULL,
    equity_quote_bk_symbol    STRING NOT NULL,
    equity_quote_bk_imid      STRING NOT NULL,
    load_dts                  TIMESTAMP NOT NULL,
    record_source             STRING NOT NULL,
    dv2_source_hk             STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Equity quotes. Business key is (quoteKeyDate, CATReporterIMID, symbol, quoteID), the Quote Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_trade (
    equity_trade_hk           STRING NOT NULL,
    equity_trade_bk_tradeID   STRING NOT NULL,
    equity_trade_bk_keyDate   TIMESTAMP NOT NULL,
    equity_trade_bk_symbol    STRING NOT NULL,
    equity_trade_bk_imid      STRING NOT NULL,
    load_dts                  TIMESTAMP NOT NULL,
    record_source             STRING NOT NULL,
    dv2_source_hk             STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Equity trades. Business key is (tradeKeyDate, CATReporterIMID, symbol, tradeID), the Trade Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_fulfillment (
    equity_fulfillment_hk                 STRING NOT NULL,
    equity_fulfillment_bk_fulfillmentID   STRING NOT NULL,
    equity_fulfillment_bk_keyDate         TIMESTAMP NOT NULL,
    equity_fulfillment_bk_symbol          STRING NOT NULL,
    equity_fulfillment_bk_imid            STRING NOT NULL,
    load_dts                              TIMESTAMP NOT NULL,
    record_source                         STRING NOT NULL,
    dv2_source_hk                         STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Equity order fulfillments. Business key is (fillKeyDate, CATReporterIMID, symbol, fulfillmentID), the Fulfillment Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.hub_equity_allocation (
    equity_allocation_hk                STRING NOT NULL,
    equity_allocation_bk_allocationID   STRING NOT NULL,
    equity_allocation_bk_keyDate        TIMESTAMP NOT NULL,
    equity_allocation_bk_symbol         STRING NOT NULL,
    equity_allocation_bk_imid           STRING NOT NULL,
    load_dts                            TIMESTAMP NOT NULL,
    record_source                       STRING NOT NULL,
    dv2_source_hk                       STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Hub: Equity post-trade allocations. Business key is (allocationKeyDate, CATReporterIMID, symbol, allocationID), the Allocation Key of CAT IM Section 4.';


CREATE TABLE IF NOT EXISTS silver.link_equity_order_event (
    equity_order_event_hk   STRING NOT NULL,
    equity_order_hk         STRING NOT NULL,
    firm_roe_id             STRING NOT NULL,
    event_code              STRING NOT NULL,
    event_timestamp         TIMESTAMP NOT NULL,
    event_date              DATE NOT NULL,
    cat_reporter_hk         STRING NOT NULL,
    cat_reporter_imid       STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    record_source           STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL,
    CONSTRAINT chk_link_eqoe_code CHECK (event_code IN (
        'MENO','MENOS','MEOR','MEMR','MECR','MEORS','MEMRS','MECRS','MEOA','MEIR',
        'MEIM','MEIC','MEIMR','MEICR','MECO','MECOM','MECOC','MEOM','MEOMS','MEOMR',
        'MEOJ','MEOC','MEOCR','MEOE'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 24 equity order events of CAT IM Section 4 (MENO to MEOE). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_quote_event (
    equity_quote_event_hk   STRING NOT NULL,
    equity_quote_hk         STRING NOT NULL,
    firm_roe_id             STRING NOT NULL,
    event_code              STRING NOT NULL,
    event_timestamp         TIMESTAMP NOT NULL,
    event_date              DATE NOT NULL,
    cat_reporter_hk         STRING NOT NULL,
    cat_reporter_imid       STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    record_source           STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL,
    CONSTRAINT chk_link_eqqe_code CHECK (event_code IN (
        'MENQ','MENQS','MERQ','MERQS','MEQR','MEQC','MEQM','MEQS'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 8 equity quote events of CAT IM Section 4 (MENQ to MEQS). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_trade_event (
    equity_trade_event_hk   STRING NOT NULL,
    equity_trade_hk         STRING NOT NULL,
    firm_roe_id             STRING NOT NULL,
    event_code              STRING NOT NULL,
    event_timestamp         TIMESTAMP NOT NULL,
    event_date              DATE NOT NULL,
    cat_reporter_hk         STRING NOT NULL,
    cat_reporter_imid       STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    record_source           STRING NOT NULL,
    dv2_source_hk           STRING NOT NULL,
    CONSTRAINT chk_link_eqte_code CHECK (event_code IN (
        'MEOT','MEOTS'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 2 equity trade events of CAT IM Section 4 (MEOT to MEOTS). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_fulfillment_event (
    equity_fulfillment_event_hk   STRING NOT NULL,
    equity_fulfillment_hk         STRING NOT NULL,
    firm_roe_id                   STRING NOT NULL,
    event_code                    STRING NOT NULL,
    event_timestamp               TIMESTAMP NOT NULL,
    event_date                    DATE NOT NULL,
    cat_reporter_hk               STRING NOT NULL,
    cat_reporter_imid             STRING NOT NULL,
    load_dts                      TIMESTAMP NOT NULL,
    record_source                 STRING NOT NULL,
    dv2_source_hk                 STRING NOT NULL,
    CONSTRAINT chk_link_eqfe_code CHECK (event_code IN (
        'MEOF','MEOFS','MEFA'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 3 equity fulfillment events of CAT IM Section 4 (MEOF to MEFA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_allocation_event (
    equity_allocation_event_hk   STRING NOT NULL,
    equity_allocation_hk         STRING NOT NULL,
    firm_roe_id                  STRING NOT NULL,
    event_code                   STRING NOT NULL,
    event_timestamp              TIMESTAMP NOT NULL,
    event_date                   DATE NOT NULL,
    cat_reporter_hk              STRING NOT NULL,
    cat_reporter_imid            STRING NOT NULL,
    load_dts                     TIMESTAMP NOT NULL,
    record_source                STRING NOT NULL,
    dv2_source_hk                STRING NOT NULL,
    CONSTRAINT chk_link_eqae_code CHECK (event_code IN (
        'MEPA','MEAA'
    ))
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'DV2 Link: First-class event for each of the 2 equity allocation events of CAT IM Section 4 (MEPA to MEAA). One row per reported record.';


CREATE TABLE IF NOT EXISTS silver.link_equity_order_rfq (
    equity_order_rfq_hk   STRING NOT NULL,
    equity_order_hk       STRING NOT NULL,
    rfq_hk                STRING NOT NULL,
    load_dts              TIMESTAMP NOT NULL,
    record_source         STRING NOT NULL,
    dv2_source_hk         STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Link: An equity order that responds to, or results from, a request for quote. From the RFQID of the New Order event.';


CREATE TABLE IF NOT EXISTS silver.link_equity_quote_rfq (
    equity_quote_rfq_hk   STRING NOT NULL,
    equity_quote_hk       STRING NOT NULL,
    rfq_hk                STRING NOT NULL,
    load_dts              TIMESTAMP NOT NULL,
    record_source         STRING NOT NULL,
    dv2_source_hk         STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Link: An equity quote and the request for quote it responds to. From the RFQID of the quote events that carry one.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_order_event_state (
    equity_order_event_hk        STRING NOT NULL,
    load_dts                     TIMESTAMP NOT NULL,
    load_end_dts                 TIMESTAMP,
    hash_diff                    STRING NOT NULL,
    cat_reporter_imid_on_event   STRING,
    action_type                  STRING,
    error_roe_id                 STRING,
    manual_flag                  BOOLEAN,
    electronic_dup_flag          BOOLEAN,
    electronic_timestamp         TIMESTAMP,
    manual_order_key_date        TIMESTAMP,
    manual_order_id              STRING,
    dept_type                    STRING,
    solicitation_flag            BOOLEAN,
    rfq_id                       STRING,
    side                         STRING,
    price                        DECIMAL(38, 18),
    quantity                     DECIMAL(38, 18),
    min_qty                      DECIMAL(38, 18),
    order_type                   STRING,
    time_in_force                STRING,
    trading_session              STRING,
    handling_instructions        STRING,
    cust_dsp_intr_flag           BOOLEAN,
    firm_designated_id           STRING,
    account_holder_type          STRING,
    affiliate_flag               BOOLEAN,
    info_barrier_id              STRING,
    negotiated_trade_flag        BOOLEAN,
    representative_ind           STRING,
    seq_num                      STRING,
    ats_display_ind              STRING,
    display_price                DECIMAL(38, 18),
    working_price                DECIMAL(38, 18),
    display_qty                  DECIMAL(38, 18),
    ats_order_type               STRING,
    nbb_price                    DECIMAL(38, 18),
    nbb_qty                      DECIMAL(38, 18),
    nbo_price                    DECIMAL(38, 18),
    nbo_qty                      DECIMAL(38, 18),
    nbbo_source                  STRING,
    nbbo_timestamp               TIMESTAMP,
    net_price                    DECIMAL(38, 18),
    bfmm_flag                    BOOLEAN,
    originating_imid             STRING,
    sender_imid                  STRING,
    destination                  STRING,
    destination_type             STRING,
    routed_order_id              STRING,
    session                      STRING,
    iso_ind                      STRING,
    route_rejected_flag          BOOLEAN,
    dup_roid_cond                BOOLEAN,
    multi_leg_ind                BOOLEAN,
    paired_order_id              STRING,
    quote_key_date               TIMESTAMP,
    quote_id                     STRING,
    prior_routed_order_id        STRING,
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
    instrument_hk                STRING,
    venue_hk                     STRING,
    account_hk                   STRING,
    desk_hk                      STRING,
    trader_hk                    STRING,
    raw_payload_json             STRING,
    record_source                STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity order event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_quote_event_state (
    equity_quote_event_hk        STRING NOT NULL,
    load_dts                     TIMESTAMP NOT NULL,
    load_end_dts                 TIMESTAMP,
    hash_diff                    STRING NOT NULL,
    cat_reporter_imid_on_event   STRING,
    action_type                  STRING,
    error_roe_id                 STRING,
    seq_num                      STRING,
    only_one_quote_flag          BOOLEAN,
    bid_price                    DECIMAL(38, 18),
    bid_qty                      DECIMAL(38, 18),
    ask_price                    DECIMAL(38, 18),
    ask_qty                      DECIMAL(38, 18),
    firm_designated_id           STRING,
    account_holder_type          STRING,
    unsolicited_ind              STRING,
    unpriced_ind                 BOOLEAN,
    manual_flag                  BOOLEAN,
    electronic_timestamp         TIMESTAMP,
    representative_quote_ind     STRING,
    rfq_id                       STRING,
    rfq_flag                     BOOLEAN,
    bid_relative_price           STRING,
    ask_relative_price           STRING,
    valid_until_duration         DECIMAL(38, 18),
    sender_imid                  STRING,
    destination                  STRING,
    routed_quote_id              STRING,
    quote_rejected_flag          BOOLEAN,
    dup_roid_cond                BOOLEAN,
    destination_type             STRING,
    session                      STRING,
    received_quote_id            STRING,
    receiver_imid                STRING,
    quote_wanted_ind             STRING,
    sender_type                  STRING,
    originating_imid             STRING,
    initiator                    STRING,
    prior_quote_key_date         TIMESTAMP,
    prior_quote_id               STRING,
    mp_status_code               STRING,
    ask_aggregated_orders_json   STRING,
    bid_aggregated_orders_json   STRING,
    instrument_hk                STRING,
    venue_hk                     STRING,
    account_hk                   STRING,
    desk_hk                      STRING,
    trader_hk                    STRING,
    raw_payload_json             STRING,
    record_source                STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity quote event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_trade_event_state (
    equity_trade_event_hk        STRING NOT NULL,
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
    market_center_id             STRING,
    side_details_ind             STRING,
    reporting_exception_code     STRING,
    seq_num                      STRING,
    nbb_price                    DECIMAL(38, 18),
    nbb_qty                      DECIMAL(38, 18),
    nbo_price                    DECIMAL(38, 18),
    nbo_qty                      DECIMAL(38, 18),
    nbbo_source                  STRING,
    nbbo_timestamp               TIMESTAMP,
    clearing_firm                BIGINT,
    counterparty                 STRING,
    multi_leg_ind                BOOLEAN,
    info_barrier_id              STRING,
    instrument_hk                STRING,
    venue_hk                     STRING,
    account_hk                   STRING,
    desk_hk                      STRING,
    trader_hk                    STRING,
    raw_payload_json             STRING,
    record_source                STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity trade event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_fulfillment_event_state (
    equity_fulfillment_event_hk   STRING NOT NULL,
    load_dts                      TIMESTAMP NOT NULL,
    load_end_dts                  TIMESTAMP,
    hash_diff                     STRING NOT NULL,
    cat_reporter_imid_on_event    STRING,
    action_type                   STRING,
    error_roe_id                  STRING,
    manual_flag                   BOOLEAN,
    electronic_timestamp          TIMESTAMP,
    fulfillment_link_type         STRING,
    cancel_flag                   BOOLEAN,
    cancel_timestamp              TIMESTAMP,
    quantity                      DECIMAL(38, 18),
    price                         DECIMAL(38, 18),
    capacity                      STRING,
    info_barrier_id               STRING,
    prior_fill_key_date           TIMESTAMP,
    prior_fulfillment_id          STRING,
    originating_imid              STRING,
    instrument_hk                 STRING,
    venue_hk                      STRING,
    account_hk                    STRING,
    desk_hk                       STRING,
    trader_hk                     STRING,
    raw_payload_json              STRING,
    record_source                 STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity fulfillment event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_allocation_event_state (
    equity_allocation_event_hk    STRING NOT NULL,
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
    dvp_custodian_id              STRING,
    correspondent_crd             BIGINT,
    new_order_fdid                STRING,
    allocation_instruction_time   TIMESTAMP,
    account_holder_type           STRING,
    prior_allocation_key_date     TIMESTAMP,
    prior_allocation_id           STRING,
    instrument_hk                 STRING,
    venue_hk                      STRING,
    account_hk                    STRING,
    desk_hk                       STRING,
    trader_hk                     STRING,
    raw_payload_json              STRING,
    record_source                 STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite: The CAT fields of each equity allocation event, as reported. A correction or repair is a new row.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_trade_side (
    equity_trade_event_hk   STRING NOT NULL,
    detail_field            STRING NOT NULL,
    load_dts                TIMESTAMP NOT NULL,
    load_end_dts            TIMESTAMP,
    hash_diff               STRING NOT NULL,
    order_key_date          TIMESTAMP,
    order_id                STRING,
    side                    STRING,
    firm_designated_id      STRING,
    account_holder_type     STRING,
    originating_imid        STRING,
    bfmm_flag               BOOLEAN,
    quantity                DECIMAL(38, 18),
    equity_order_hk         STRING,
    record_source           STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Trade Side Details of an equity trade event, one row per side given.';


CREATE TABLE IF NOT EXISTS silver.sat_equity_fulfillment_side (
    equity_fulfillment_event_hk   STRING NOT NULL,
    detail_field                  STRING NOT NULL,
    load_dts                      TIMESTAMP NOT NULL,
    load_end_dts                  TIMESTAMP,
    hash_diff                     STRING NOT NULL,
    order_key_date                TIMESTAMP,
    order_id                      STRING,
    side                          STRING,
    firm_designated_id            STRING,
    account_holder_type           STRING,
    originating_imid              STRING,
    quantity                      DECIMAL(38, 18),
    equity_order_hk               STRING,
    record_source                 STRING NOT NULL
)
USING DELTA
COMMENT 'DV2 Satellite (multi-active): The Fulfillment Side Details of an equity fulfillment event, one row per side given.';
