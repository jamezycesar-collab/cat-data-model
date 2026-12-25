-- ============================================================================
-- Multi-leg option Gold layer (Microsoft Fabric Lakehouse)
-- ============================================================================
--
-- Mirror of 02_multileg_gold_delta.sql for Fabric Lakehouse (Spark SQL on
-- OneLake / Delta Lake): an order-event fact and a quote-event fact, each with
-- its legs, linked through dim_rfq. CHECK constraints are kept. Primary and
-- foreign keys are in the Delta file.
-- ============================================================================


CREATE TABLE IF NOT EXISTS gold.dim_multileg_strategy (
    multileg_strategy_sk        BIGINT GENERATED ALWAYS AS IDENTITY,
    multileg_strategy_bk        STRING NOT NULL,
    strategy_name               STRING NOT NULL,
    leg_count_min               INT,
    leg_count_max               INT,
    description                 STRING,
    effective_dts               TIMESTAMP NOT NULL,
    end_dts                     TIMESTAMP,
    is_current                  BOOLEAN NOT NULL
)
USING DELTA
COMMENT 'Gold dim: known multi-leg option strategies (SCD2).';


CREATE TABLE IF NOT EXISTS gold.dim_rfq (
    dim_rfq_sk      BIGINT NOT NULL,
    rfq_id          STRING NOT NULL,
    dv2_source_hk   STRING NOT NULL,
    load_dts        TIMESTAMP NOT NULL,
    record_source   STRING NOT NULL
)
USING DELTA
COMMENT 'Gold dim: requests for quote and other solicitations, one row per RFQID as reported. It is what links multi-leg quotes to multi-leg orders: the specification gives a quote and an order no other field in common.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_order_events (
    multileg_order_event_sk   BIGINT NOT NULL,
    event_date                DATE NOT NULL,
    event_timestamp           TIMESTAMP NOT NULL,
    date_sk                   INT NOT NULL,
    party_sk                  BIGINT NOT NULL,
    cat_reporter_sk           BIGINT NOT NULL,
    venue_sk                  BIGINT,
    event_type_sk             INT NOT NULL,
    instrument_sk             BIGINT,
    trader_sk                 BIGINT,
    desk_sk                   BIGINT,
    account_sk                BIGINT,
    multileg_strategy_sk      BIGINT,
    rfq_sk                    BIGINT,
    firm_roe_id               STRING NOT NULL,
    action_type               STRING NOT NULL,
    error_roe_id              STRING,
    cat_event_code            STRING NOT NULL,
    cat_reporter_imid         STRING NOT NULL,
    order_key_date            TIMESTAMP NOT NULL,
    cat_order_id              STRING NOT NULL,
    underlying                STRING,
    manual_flag               BOOLEAN,
    manual_order_key_date     TIMESTAMP,
    manual_order_id           STRING,
    electronic_dup_flag       BOOLEAN,
    electronic_timestamp      TIMESTAMP,
    dept_type                 STRING,
    price                     DECIMAL(38, 18),
    quantity                  DECIMAL(38, 18),
    min_qty                   DECIMAL(38, 18),
    order_type                STRING,
    time_in_force             STRING,
    trading_session           STRING,
    handling_instructions     STRING,
    firm_designated_id        STRING,
    account_holder_type       STRING,
    affiliate_flag            BOOLEAN,
    representative_ind        STRING,
    solicitation_flag         BOOLEAN,
    rfq_id                    STRING,
    number_of_legs            INT,
    price_type                STRING,
    sender_imid               STRING,
    destination               STRING,
    destination_type          STRING,
    routed_order_id           STRING,
    session                   STRING,
    route_rejected_flag       BOOLEAN,
    exch_origin_code          STRING,
    paired_order_id           STRING,
    originating_imid          STRING,
    prior_routed_order_id     STRING,
    dup_roid_cond             BOOLEAN,
    cancel_qty                DECIMAL(38, 18),
    receiver_imid             STRING,
    sender_type               STRING,
    parent_order_key_date     TIMESTAMP,
    parent_order_id           STRING,
    receiving_desk_type       STRING,
    desk_order_id             STRING,
    prior_order_key_date      TIMESTAMP,
    prior_order_id            STRING,
    initiator                 STRING,
    leaves_qty                DECIMAL(38, 18),
    request_timestamp         TIMESTAMP,
    prior_desk_order_id       STRING,
    trigger_price             DECIMAL(38, 18),
    aggregated_orders_json    STRING,
    source_file               STRING NOT NULL,
    source_batch_id           STRING NOT NULL,
    dv2_source_hk             STRING NOT NULL,
    quality_outcome           STRING,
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
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per multi-leg order event, as held after corrections (19 event codes, CAT IM Tech Specs v4.1.0r15, Section 5.2). Keyed in CAT by the Order Key. Which fields an event must carry is in primary-sources/cat_im_multileg_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_order_legs (
    multileg_order_leg_sk      BIGINT NOT NULL,
    multileg_order_event_sk    BIGINT NOT NULL,
    leg_seq                    INT NOT NULL,
    instrument_sk              BIGINT,
    leg_ref_id                 STRING,
    leg_symbol                 STRING,
    leg_option_id              STRING,
    leg_open_close_indicator   STRING,
    leg_side                   STRING NOT NULL,
    leg_ratio_quantity         DECIMAL(38, 18) NOT NULL,
    leg_quantity               DECIMAL(38, 18),
    leg_price                  DECIMAL(38, 18),
    leg_status                 STRING,
    source_file                STRING NOT NULL,
    source_batch_id            STRING NOT NULL
)
USING DELTA
COMMENT 'Gold fact: the legs of a multi-leg order event, one row per leg. An event in fact_multileg_order_events has N rows here.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_quote_events (
    multileg_quote_event_sk   BIGINT NOT NULL,
    event_date                DATE NOT NULL,
    event_timestamp           TIMESTAMP NOT NULL,
    date_sk                   INT NOT NULL,
    party_sk                  BIGINT NOT NULL,
    cat_reporter_sk           BIGINT NOT NULL,
    venue_sk                  BIGINT,
    event_type_sk             INT NOT NULL,
    rfq_sk                    BIGINT NOT NULL,
    firm_roe_id               STRING NOT NULL,
    action_type               STRING NOT NULL,
    error_roe_id              STRING,
    cat_event_code            STRING NOT NULL,
    cat_reporter_imid         STRING NOT NULL,
    quote_key_date            TIMESTAMP NOT NULL,
    quote_id                  STRING NOT NULL,
    underlying                STRING,
    only_one_quote_flag       BOOLEAN,
    bid_price                 DECIMAL(38, 18),
    bid_qty                   DECIMAL(38, 18),
    ask_price                 DECIMAL(38, 18),
    ask_qty                   DECIMAL(38, 18),
    firm_designated_id        STRING,
    account_holder_type       STRING,
    number_of_legs            INT,
    rfq_id                    STRING NOT NULL,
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
    source_file               STRING NOT NULL,
    source_batch_id           STRING NOT NULL,
    dv2_source_hk             STRING NOT NULL,
    quality_outcome           STRING,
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
    CONSTRAINT chk_fact_mlqe_retired CHECK (event_date < DATE '2026-12-14')
)
USING DELTA
PARTITIONED BY (event_date)
COMMENT 'Gold fact: one row per multi-leg quote event, as held after corrections (6 event codes, all retired by CAT IM Tech Specs v4.2.0 from 2026-12-14; CAT IM Tech Specs v4.1.0r15, Section 5.2.8). Keyed in CAT by the Quote Key. Which fields an event must carry is in primary-sources/cat_im_multileg_field_requirements.csv.';


CREATE TABLE IF NOT EXISTS gold.fact_multileg_quote_legs (
    multileg_quote_leg_sk     BIGINT NOT NULL,
    multileg_quote_event_sk   BIGINT NOT NULL,
    leg_seq                   INT NOT NULL,
    instrument_sk             BIGINT,
    leg_ref_id                STRING,
    leg_symbol                STRING,
    leg_option_id             STRING,
    leg_side                  STRING NOT NULL,
    leg_ratio_quantity        DECIMAL(38, 18) NOT NULL,
    source_file               STRING NOT NULL,
    source_batch_id           STRING NOT NULL
)
USING DELTA
COMMENT 'Gold fact: the legs of a multi-leg quote event, one row per leg. An event in fact_multileg_quote_events has N rows here.';


-- Multi-leg order events with their legs, for BI.
CREATE OR REPLACE VIEW gold.vw_multileg_order_lifecycle AS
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
CREATE OR REPLACE VIEW gold.vw_multileg_rfq_activity AS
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
