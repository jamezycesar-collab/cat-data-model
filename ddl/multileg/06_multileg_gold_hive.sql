-- Multi-leg option Gold-layer DDL (Apache Hive).
-- Hive mirror of 02_multileg_gold_delta.sql: an order-event fact and a
-- quote-event fact, each with its legs, linked through dim_rfq.
-- Notes: Hive does not enforce PRIMARY KEY / FOREIGN KEY / CHECK constraints;
-- they are documented as comments only. Which fields an event must carry is in
-- primary-sources/cat_im_multileg_field_requirements.csv and is enforced
-- upstream.


CREATE TABLE IF NOT EXISTS gold.dim_multileg_strategy (
    multileg_strategy_sk        BIGINT,
    multileg_strategy_bk        STRING,
    strategy_name               STRING,
    leg_count_min               INT,
    leg_count_max               INT,
    description                 STRING,
    effective_dts               TIMESTAMP,
    end_dts                     TIMESTAMP,
    is_current                  BOOLEAN
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold dim: known multi-leg option strategies (SCD2).');


CREATE TABLE IF NOT EXISTS gold.dim_rfq (
    dim_rfq_sk      BIGINT COMMENT 'Surrogate key: 64-bit hash of rfq_id, set by the pipeline',
    rfq_id          STRING COMMENT 'CAT RFQID, as reported',
    dv2_source_hk   STRING COMMENT 'hash key of silver.hub_rfq',
    load_dts        TIMESTAMP,
    record_source   STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold dim: requests for quote and other solicitations, one row per RFQID as reported. It is what links multi-leg quotes to multi-leg orders: the specification gives a quote and an order no other field in common.');


CREATE TABLE IF NOT EXISTS gold.fact_multileg_order_events (
    multileg_order_event_sk   BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline',
    event_timestamp           TIMESTAMP COMMENT 'CAT eventTimestamp',
    date_sk                   INT COMMENT 'FK to dim_date',
    party_sk                  BIGINT COMMENT 'FK to dim_party: the reporting firm, found through the reporter',
    cat_reporter_sk           BIGINT COMMENT 'FK to dim_cat_reporter: the IMID the event was reported under',
    venue_sk                  BIGINT COMMENT 'FK to dim_venue',
    event_type_sk             INT COMMENT 'FK to dim_event_type',
    instrument_sk             BIGINT COMMENT 'FK to dim_instrument, the legs carry the instruments',
    trader_sk                 BIGINT,
    desk_sk                   BIGINT,
    account_sk                BIGINT,
    multileg_strategy_sk      BIGINT COMMENT 'FK to dim_multileg_strategy',
    rfq_sk                    BIGINT COMMENT 'FK to dim_rfq, set where the event carries an RFQID',
    firm_roe_id               STRING COMMENT 'CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)',
    action_type               STRING COMMENT 'CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)',
    error_roe_id              STRING COMMENT 'CAT errorROEID, required when action_type is RPR',
    cat_event_code            STRING COMMENT 'CHECK in MLNO,MLOR,MLMR,MLCR,MLOA,MLIR,MLIM,MLIC,MLIMR,MLICR,MLCO,MLCOM,MLCOC,MLOM,MLOMR,MLOC,MLOCR,MLOS,MLOE',
    cat_reporter_imid         STRING COMMENT 'CAT Reporter IMID, part of the key below',
    order_key_date            TIMESTAMP COMMENT 'CAT orderKeyDate, with cat_reporter_imid and cat_order_id, the Order Key',
    cat_order_id              STRING COMMENT 'CAT orderID',
    underlying                STRING COMMENT 'CAT underlying',
    manual_flag               BOOLEAN COMMENT 'CAT manualFlag',
    manual_order_key_date     TIMESTAMP COMMENT 'CAT manualOrderKeyDate',
    manual_order_id           STRING COMMENT 'CAT manualOrderID',
    electronic_dup_flag       BOOLEAN COMMENT 'CAT electronicDupFlag',
    electronic_timestamp      TIMESTAMP COMMENT 'CAT electronicTimestamp',
    dept_type                 STRING COMMENT 'CAT deptType',
    price                     DECIMAL(38, 18) COMMENT 'CAT price',
    quantity                  DECIMAL(38, 18) COMMENT 'CAT quantity',
    min_qty                   DECIMAL(38, 18) COMMENT 'CAT minQty',
    order_type                STRING COMMENT 'CAT orderType',
    time_in_force             STRING COMMENT 'CAT timeInForce, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): IOC or DAY=20190528',
    trading_session           STRING COMMENT 'CAT tradingSession',
    handling_instructions     STRING COMMENT 'CAT handlingInstructions, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): AOK|DISP=10.00|DLVT=MM1@MM2',
    firm_designated_id        STRING COMMENT 'CAT firmDesignatedID',
    account_holder_type       STRING COMMENT 'CAT accountHolderType',
    affiliate_flag            BOOLEAN COMMENT 'CAT affiliateFlag',
    representative_ind        STRING COMMENT 'CAT representativeInd',
    solicitation_flag         BOOLEAN COMMENT 'CAT solicitationFlag',
    rfq_id                    STRING COMMENT 'CAT RFQID',
    number_of_legs            INT COMMENT 'CAT numberOfLegs',
    price_type                STRING COMMENT 'CAT priceType',
    sender_imid               STRING COMMENT 'CAT senderIMID',
    destination               STRING COMMENT 'CAT destination',
    destination_type          STRING COMMENT 'CAT destinationType',
    routed_order_id           STRING COMMENT 'CAT routedOrderID',
    session                   STRING COMMENT 'CAT session',
    route_rejected_flag       BOOLEAN COMMENT 'CAT routeRejectedFlag',
    exch_origin_code          STRING COMMENT 'CAT exchOriginCode',
    paired_order_id           STRING COMMENT 'CAT pairedOrderID',
    originating_imid          STRING COMMENT 'CAT originatingIMID',
    prior_routed_order_id     STRING COMMENT 'CAT priorRoutedOrderID',
    dup_roid_cond             BOOLEAN COMMENT 'CAT dupROIDCond',
    cancel_qty                DECIMAL(38, 18) COMMENT 'CAT cancelQty',
    receiver_imid             STRING COMMENT 'CAT receiverIMID',
    sender_type               STRING COMMENT 'CAT senderType',
    parent_order_key_date     TIMESTAMP COMMENT 'CAT parentOrderKeyDate',
    parent_order_id           STRING COMMENT 'CAT parentOrderID',
    receiving_desk_type       STRING COMMENT 'CAT receivingDeskType',
    desk_order_id             STRING COMMENT 'CAT deskOrderID',
    prior_order_key_date      TIMESTAMP COMMENT 'CAT priorOrderKeyDate',
    prior_order_id            STRING COMMENT 'CAT priorOrderID',
    initiator                 STRING COMMENT 'CAT initiator',
    leaves_qty                DECIMAL(38, 18) COMMENT 'CAT leavesQty',
    request_timestamp         TIMESTAMP COMMENT 'CAT requestTimestamp',
    prior_desk_order_id       STRING COMMENT 'CAT priorDeskOrderID',
    trigger_price             DECIMAL(38, 18) COMMENT 'CAT triggerPrice',
    aggregated_orders_json    STRING COMMENT 'CAT aggregatedOrders, held as the JSON text of the array of orders, as reported',
    source_file               STRING,
    source_batch_id           STRING,
    dv2_source_hk             STRING COMMENT 'hash key of the Silver event link',
    quality_outcome           STRING COMMENT 'PASS / QUARANTINE'
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: one row per multi-leg order event, as held after corrections (19 event codes, CAT IM Tech Specs v4.1.0r15, Section 5.2). Keyed in CAT by the Order Key. Which fields an event must carry is in primary-sources/cat_im_multileg_field_requirements.csv.');


CREATE TABLE IF NOT EXISTS gold.fact_multileg_order_legs (
    multileg_order_leg_sk      BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and leg_seq, set by the pipeline',
    multileg_order_event_sk    BIGINT COMMENT 'FK to fact_multileg_order_events',
    leg_seq                    INT COMMENT 'the leg index n in the CAT legDetails array',
    instrument_sk              BIGINT COMMENT 'FK to dim_instrument: the option contract or the stock',
    leg_ref_id                 STRING COMMENT 'CAT legRefID',
    leg_symbol                 STRING COMMENT 'CAT symbol of an equity leg',
    leg_option_id              STRING COMMENT 'CAT optionID of an option leg',
    leg_open_close_indicator   STRING COMMENT 'CAT openCloseIndicator',
    leg_side                   STRING COMMENT 'CAT side, required on every leg',
    leg_ratio_quantity         DECIMAL(38, 18) COMMENT 'CAT legRatioQuantity, required on every leg',
    leg_quantity               DECIMAL(38, 18),
    leg_price                  DECIMAL(38, 18),
    leg_status                 STRING,
    source_file                STRING,
    source_batch_id            STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: the legs of a multi-leg order event, one row per leg. An event in fact_multileg_order_events has N rows here.');


CREATE TABLE IF NOT EXISTS gold.fact_multileg_quote_events (
    multileg_quote_event_sk   BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline',
    event_timestamp           TIMESTAMP COMMENT 'CAT eventTimestamp',
    date_sk                   INT COMMENT 'FK to dim_date',
    party_sk                  BIGINT COMMENT 'FK to dim_party: the reporting firm, found through the reporter',
    cat_reporter_sk           BIGINT COMMENT 'FK to dim_cat_reporter: the IMID the event was reported under',
    venue_sk                  BIGINT COMMENT 'FK to dim_venue',
    event_type_sk             INT COMMENT 'FK to dim_event_type',
    rfq_sk                    BIGINT COMMENT 'FK to dim_rfq, every multi-leg quote event carries an RFQID',
    firm_roe_id               STRING COMMENT 'CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)',
    action_type               STRING COMMENT 'CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)',
    error_roe_id              STRING COMMENT 'CAT errorROEID, required when action_type is RPR',
    cat_event_code            STRING COMMENT 'CHECK in MLNQ,MLRQ,MLQS,MLQR,MLQC,MLQM',
    cat_reporter_imid         STRING COMMENT 'CAT Reporter IMID, part of the key below',
    quote_key_date            TIMESTAMP COMMENT 'CAT quoteKeyDate, with cat_reporter_imid, quote_id and rfq_id, the Quote Key',
    quote_id                  STRING COMMENT 'CAT quoteID',
    underlying                STRING COMMENT 'CAT underlying',
    only_one_quote_flag       BOOLEAN COMMENT 'CAT onlyOneQuoteFlag',
    bid_price                 DECIMAL(38, 18) COMMENT 'CAT bidPrice',
    bid_qty                   DECIMAL(38, 18) COMMENT 'CAT bidQty',
    ask_price                 DECIMAL(38, 18) COMMENT 'CAT askPrice',
    ask_qty                   DECIMAL(38, 18) COMMENT 'CAT askQty',
    firm_designated_id        STRING COMMENT 'CAT firmDesignatedID',
    account_holder_type       STRING COMMENT 'CAT accountHolderType',
    number_of_legs            INT COMMENT 'CAT numberOfLegs',
    rfq_id                    STRING COMMENT 'CAT RFQID',
    rfq_flag                  BOOLEAN COMMENT 'CAT RFQFlag',
    quote_price_type          STRING COMMENT 'CAT quotePriceType',
    valid_until_duration      DECIMAL(38, 18) COMMENT 'CAT validUntilDuration',
    sender_imid               STRING COMMENT 'CAT senderIMID',
    destination               STRING COMMENT 'CAT destination',
    routed_quote_id           STRING COMMENT 'CAT routedQuoteID',
    dup_roid_cond             BOOLEAN COMMENT 'CAT dupROIDCond',
    quote_rejected_flag       BOOLEAN COMMENT 'CAT quoteRejectedFlag',
    destination_type          STRING COMMENT 'CAT destinationType',
    received_quote_id         STRING COMMENT 'CAT receivedQuoteID',
    receiver_imid             STRING COMMENT 'CAT receiverIMID',
    sender_type               STRING COMMENT 'CAT senderType',
    prior_quote_key_date      TIMESTAMP COMMENT 'CAT priorQuoteKeyDate',
    prior_quote_id            STRING COMMENT 'CAT priorQuoteID',
    source_file               STRING,
    source_batch_id           STRING,
    dv2_source_hk             STRING COMMENT 'hash key of the Silver event link',
    quality_outcome           STRING COMMENT 'PASS / QUARANTINE'
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: one row per multi-leg quote event, as held after corrections (6 event codes, CAT IM Tech Specs v4.1.0r15, Section 5.2.8). Keyed in CAT by the Quote Key. Which fields an event must carry is in primary-sources/cat_im_multileg_field_requirements.csv.');


CREATE TABLE IF NOT EXISTS gold.fact_multileg_quote_legs (
    multileg_quote_leg_sk     BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and leg_seq, set by the pipeline',
    multileg_quote_event_sk   BIGINT COMMENT 'FK to fact_multileg_quote_events',
    leg_seq                   INT COMMENT 'the leg index n in the CAT legDetails array',
    instrument_sk             BIGINT COMMENT 'FK to dim_instrument: the option contract or the stock',
    leg_ref_id                STRING COMMENT 'CAT legRefID',
    leg_symbol                STRING COMMENT 'CAT symbol of an equity leg',
    leg_option_id             STRING COMMENT 'CAT optionID of an option leg',
    leg_side                  STRING COMMENT 'CAT side, required on every leg',
    leg_ratio_quantity        DECIMAL(38, 18) COMMENT 'CAT legRatioQuantity, required on every leg',
    source_file               STRING,
    source_batch_id           STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: the legs of a multi-leg quote event, one row per leg. An event in fact_multileg_quote_events has N rows here.');


-- Multi-leg order events with their legs, for BI.
CREATE VIEW IF NOT EXISTS gold.vw_multileg_order_lifecycle AS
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
CREATE VIEW IF NOT EXISTS gold.vw_multileg_rfq_activity AS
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
