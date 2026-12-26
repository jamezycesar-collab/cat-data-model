-- Simple-option Gold-layer DDL (Apache Hive).
-- Hive mirror of 02_option_gold_delta.sql. Hive does not enforce PRIMARY KEY / FOREIGN KEY / CHECK
-- constraints; they are documented as comments only.
--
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
--
-- fact_option_executions and fact_option_allocations are the older facts. They are superseded and marked so
-- below, and kept until the notebooks that load them are moved.


CREATE TABLE IF NOT EXISTS gold.fact_option_order_events (
    option_order_event_sk    BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline',
    event_timestamp          TIMESTAMP COMMENT 'CAT eventTimestamp',
    date_sk                  INT COMMENT 'FK to dim_date',
    cat_reporter_sk          BIGINT COMMENT 'FK to dim_cat_reporter: the IMID the event was reported under',
    party_sk                 BIGINT COMMENT 'FK to dim_party: the reporting firm, found through the reporter',
    instrument_sk            BIGINT COMMENT 'FK to dim_instrument: the option the optionID names, where Silver has resolved it',
    venue_sk                 BIGINT COMMENT 'FK to dim_venue, where the event names a venue and Silver has resolved it',
    account_sk               BIGINT COMMENT 'FK to dim_account, where the event names an account and Silver has resolved it',
    desk_sk                  BIGINT COMMENT 'FK to dim_desk: the desk the firm attributes the event to. Not a CAT field',
    trader_sk                BIGINT COMMENT 'FK to dim_trader: the trader the firm attributes the event to. Not a CAT field',
    event_type_sk            INT COMMENT 'FK to dim_event_type',
    rfq_sk                   BIGINT COMMENT 'FK to dim_rfq, set where the event carries an RFQID',
    firm_roe_id              STRING COMMENT 'CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)',
    action_type              STRING COMMENT 'CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)',
    error_roe_id             STRING COMMENT 'CAT errorROEID, required when action_type is RPR',
    cat_event_code           STRING COMMENT 'CHECK in MONO,MONOS,MOOR,MOMR,MOCR,MOORS,MOMRS,MOCRS,MOOA,MOIR,MOIM,MOIC,MOIMR,MOICR,MOCO,MOCOM,MOCOC,MOOM,MOOMS,MOOMR,MOOJ,MOOC,MOOCR,MOOE',
    cat_reporter_imid        STRING COMMENT 'CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under',
    order_key_date           TIMESTAMP COMMENT 'CAT orderKeyDate, part of the Order Key',
    cat_order_id             STRING COMMENT 'CAT orderID, part of the Order Key',
    option_id                STRING COMMENT 'CAT optionID, part of the Order Key',
    manual_flag              BOOLEAN COMMENT 'CAT manualFlag',
    manual_order_key_date    TIMESTAMP COMMENT 'CAT manualOrderKeyDate',
    manual_order_id          STRING COMMENT 'CAT manualOrderID',
    electronic_dup_flag      BOOLEAN COMMENT 'CAT electronicDupFlag',
    electronic_timestamp     TIMESTAMP COMMENT 'CAT electronicTimestamp',
    dept_type                STRING COMMENT 'CAT deptType',
    side                     STRING COMMENT 'CAT side',
    price                    DECIMAL(38, 18) COMMENT 'CAT price',
    quantity                 DECIMAL(38, 18) COMMENT 'CAT quantity',
    min_qty                  DECIMAL(38, 18) COMMENT 'CAT minQty',
    order_type               STRING COMMENT 'CAT orderType',
    time_in_force            STRING COMMENT 'CAT timeInForce, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): IOC or DAY=20190528',
    trading_session          STRING COMMENT 'CAT tradingSession',
    handling_instructions    STRING COMMENT 'CAT handlingInstructions, held as the CSV text of the Name/Value Pairs (CAT IM 2.5.1): AOK|DISP=10.00|DLVT=MM1@MM2',
    firm_designated_id       STRING COMMENT 'CAT firmDesignatedID',
    account_holder_type      STRING COMMENT 'CAT accountHolderType',
    affiliate_flag           BOOLEAN COMMENT 'CAT affiliateFlag',
    solicitation_flag        BOOLEAN COMMENT 'CAT solicitationFlag',
    open_close_indicator     STRING COMMENT 'CAT openCloseIndicator',
    representative_ind       STRING COMMENT 'CAT representativeInd',
    rfq_id                   STRING COMMENT 'CAT RFQID',
    net_price                DECIMAL(38, 18) COMMENT 'CAT netPrice',
    originating_imid         STRING COMMENT 'CAT originatingIMID',
    sender_imid              STRING COMMENT 'CAT senderIMID',
    destination              STRING COMMENT 'CAT destination',
    destination_type         STRING COMMENT 'CAT destinationType',
    routed_order_id          STRING COMMENT 'CAT routedOrderID',
    session                  STRING COMMENT 'CAT session',
    route_rejected_flag      BOOLEAN COMMENT 'CAT routeRejectedFlag',
    exch_origin_code         STRING COMMENT 'CAT exchOriginCode',
    multi_leg_ind            BOOLEAN COMMENT 'CAT multiLegInd',
    paired_order_id          STRING COMMENT 'CAT pairedOrderID',
    prior_routed_order_id    STRING COMMENT 'CAT priorRoutedOrderID',
    dup_roid_cond            BOOLEAN COMMENT 'CAT dupROIDCond',
    cancel_qty               DECIMAL(38, 18) COMMENT 'CAT cancelQty',
    receiver_imid            STRING COMMENT 'CAT receiverIMID',
    sender_type              STRING COMMENT 'CAT senderType',
    parent_order_key_date    TIMESTAMP COMMENT 'CAT parentOrderKeyDate',
    parent_order_id          STRING COMMENT 'CAT parentOrderID',
    receiving_desk_type      STRING COMMENT 'CAT receivingDeskType',
    desk_order_id            STRING COMMENT 'CAT deskOrderID',
    prior_order_key_date     TIMESTAMP COMMENT 'CAT priorOrderKeyDate',
    prior_order_id           STRING COMMENT 'CAT priorOrderID',
    initiator                STRING COMMENT 'CAT initiator',
    leaves_quantity          DECIMAL(38, 18) COMMENT 'CAT leavesQty',
    request_timestamp        TIMESTAMP COMMENT 'CAT requestTimestamp',
    prior_desk_order_id      STRING COMMENT 'CAT priorDeskOrderID',
    trigger_price            DECIMAL(38, 18) COMMENT 'CAT triggerPrice',
    aggregated_orders_json   STRING COMMENT 'CAT aggregatedOrders, held as the JSON text of the array of orders, as reported',
    source_file              STRING,
    source_batch_id          STRING,
    dv2_source_hk            STRING COMMENT 'hash key of the Silver event link',
    quality_outcome          STRING COMMENT 'PASS / QUARANTINE'
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: one row per simple option order event, as held after corrections (24 event codes, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Order Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.');


CREATE TABLE IF NOT EXISTS gold.fact_option_trade_events (
    option_trade_event_sk   BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline',
    event_timestamp         TIMESTAMP COMMENT 'CAT eventTimestamp',
    date_sk                 INT COMMENT 'FK to dim_date',
    cat_reporter_sk         BIGINT COMMENT 'FK to dim_cat_reporter: the IMID the event was reported under',
    party_sk                BIGINT COMMENT 'FK to dim_party: the reporting firm, found through the reporter',
    instrument_sk           BIGINT COMMENT 'FK to dim_instrument: the option the optionID names, where Silver has resolved it',
    venue_sk                BIGINT COMMENT 'FK to dim_venue, where the event names a venue and Silver has resolved it',
    account_sk              BIGINT COMMENT 'FK to dim_account, where the event names an account and Silver has resolved it',
    desk_sk                 BIGINT COMMENT 'FK to dim_desk: the desk the firm attributes the event to. Not a CAT field',
    trader_sk               BIGINT COMMENT 'FK to dim_trader: the trader the firm attributes the event to. Not a CAT field',
    event_type_sk           INT COMMENT 'FK to dim_event_type',
    firm_roe_id             STRING COMMENT 'CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)',
    action_type             STRING COMMENT 'CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)',
    error_roe_id            STRING COMMENT 'CAT errorROEID, required when action_type is RPR',
    cat_event_code          STRING COMMENT 'CHECK in MOOT',
    cat_reporter_imid       STRING COMMENT 'CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under',
    trade_key_date          TIMESTAMP COMMENT 'CAT tradeKeyDate, part of the Trade Key',
    trade_id                STRING COMMENT 'CAT tradeID, part of the Trade Key',
    option_id               STRING COMMENT 'CAT optionID, part of the Trade Key',
    manual_flag             BOOLEAN COMMENT 'CAT manualFlag',
    electronic_timestamp    TIMESTAMP COMMENT 'CAT electronicTimestamp',
    cancel_flag             BOOLEAN COMMENT 'CAT cancelFlag',
    cancel_timestamp        TIMESTAMP COMMENT 'CAT cancelTimestamp',
    quantity                DECIMAL(38, 18) COMMENT 'CAT quantity',
    price                   DECIMAL(38, 18) COMMENT 'CAT price',
    capacity                STRING COMMENT 'CAT capacity',
    tape_trade_id           STRING COMMENT 'CAT tapeTradeID',
    side_details_ind        STRING COMMENT 'CAT sideDetailsInd',
    market_center_id        STRING COMMENT 'CAT marketCenterID',
    multi_leg_ind           BOOLEAN COMMENT 'CAT multiLegInd',
    clearing_firm           BIGINT COMMENT 'CAT clearingFirm',
    source_file             STRING,
    source_batch_id         STRING,
    dv2_source_hk           STRING COMMENT 'hash key of the Silver event link',
    quality_outcome         STRING COMMENT 'PASS / QUARANTINE'
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: one row per simple option trade event, as held after corrections (1 event code, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Trade Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.');


CREATE TABLE IF NOT EXISTS gold.fact_option_trade_sides (
    option_trade_side_sk    BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and detail_field, set by the pipeline',
    option_trade_event_sk   BIGINT COMMENT 'FK to fact_option_trade_events',
    cat_event_code          STRING COMMENT 'CHECK in MOOT',
    detail_field            STRING COMMENT 'the CAT field the details were given in: buyDetails or sellDetails',
    order_key_date          TIMESTAMP COMMENT 'CAT orderKeyDate',
    order_id                STRING COMMENT 'CAT orderID',
    side                    STRING COMMENT 'CAT side',
    originating_imid        STRING COMMENT 'CAT originatingIMID',
    firm_designated_id      STRING COMMENT 'CAT firmDesignatedID',
    account_holder_type     STRING COMMENT 'CAT accountHolderType',
    source_file             STRING,
    source_batch_id         STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: the Trade Side Details of a simple option trade event, one row per side given (buyDetails or sellDetails).');


CREATE TABLE IF NOT EXISTS gold.fact_option_fulfillment_events (
    option_fulfillment_event_sk   BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline',
    event_timestamp               TIMESTAMP COMMENT 'CAT eventTimestamp',
    date_sk                       INT COMMENT 'FK to dim_date',
    cat_reporter_sk               BIGINT COMMENT 'FK to dim_cat_reporter: the IMID the event was reported under',
    party_sk                      BIGINT COMMENT 'FK to dim_party: the reporting firm, found through the reporter',
    instrument_sk                 BIGINT COMMENT 'FK to dim_instrument: the option the optionID names, where Silver has resolved it',
    venue_sk                      BIGINT COMMENT 'FK to dim_venue, where the event names a venue and Silver has resolved it',
    account_sk                    BIGINT COMMENT 'FK to dim_account, where the event names an account and Silver has resolved it',
    desk_sk                       BIGINT COMMENT 'FK to dim_desk: the desk the firm attributes the event to. Not a CAT field',
    trader_sk                     BIGINT COMMENT 'FK to dim_trader: the trader the firm attributes the event to. Not a CAT field',
    event_type_sk                 INT COMMENT 'FK to dim_event_type',
    firm_roe_id                   STRING COMMENT 'CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)',
    action_type                   STRING COMMENT 'CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)',
    error_roe_id                  STRING COMMENT 'CAT errorROEID, required when action_type is RPR',
    cat_event_code                STRING COMMENT 'CHECK in MOOF,MOOFS,MOFA',
    cat_reporter_imid             STRING COMMENT 'CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under',
    fill_key_date                 TIMESTAMP COMMENT 'CAT fillKeyDate, part of the Fulfillment Key',
    fulfillment_id                STRING COMMENT 'CAT fulfillmentID, part of the Fulfillment Key',
    option_id                     STRING COMMENT 'CAT optionID, part of the Fulfillment Key',
    manual_flag                   BOOLEAN COMMENT 'CAT manualFlag',
    electronic_timestamp          TIMESTAMP COMMENT 'CAT electronicTimestamp',
    quantity                      DECIMAL(38, 18) COMMENT 'CAT quantity',
    price                         DECIMAL(38, 18) COMMENT 'CAT price',
    fulfillment_link_type         STRING COMMENT 'CAT fulfillmentLinkType',
    cancel_flag                   BOOLEAN COMMENT 'CAT cancelFlag',
    cancel_timestamp              TIMESTAMP COMMENT 'CAT cancelTimestamp',
    prior_fill_key_date           TIMESTAMP COMMENT 'CAT priorFillKeyDate',
    prior_fulfillment_id          STRING COMMENT 'CAT priorFulfillmentID',
    originating_imid              STRING COMMENT 'CAT originatingIMID',
    source_file                   STRING,
    source_batch_id               STRING,
    dv2_source_hk                 STRING COMMENT 'hash key of the Silver event link',
    quality_outcome               STRING COMMENT 'PASS / QUARANTINE'
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: one row per simple option fulfillment event, as held after corrections (3 event codes, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Fulfillment Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.');


CREATE TABLE IF NOT EXISTS gold.fact_option_fulfillment_sides (
    option_fulfillment_side_sk    BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id of the event, and detail_field, set by the pipeline',
    option_fulfillment_event_sk   BIGINT COMMENT 'FK to fact_option_fulfillment_events',
    cat_event_code                STRING COMMENT 'CHECK in MOOF,MOOFS,MOFA',
    detail_field                  STRING COMMENT 'the CAT field the details were given in: clientDetails or firmDetails',
    order_key_date                TIMESTAMP COMMENT 'CAT orderKeyDate',
    order_id                      STRING COMMENT 'CAT orderID',
    side                          STRING COMMENT 'CAT side',
    originating_imid              STRING COMMENT 'CAT originatingIMID',
    firm_designated_id            STRING COMMENT 'CAT firmDesignatedID',
    account_holder_type           STRING COMMENT 'CAT accountHolderType',
    quantity                      DECIMAL(38, 18) COMMENT 'CAT quantity',
    source_file                   STRING,
    source_batch_id               STRING
)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: the Options Fulfillment Side Details of a simple option fulfillment event, one row per side given (clientDetails or firmDetails).');


CREATE TABLE IF NOT EXISTS gold.fact_option_allocation_events (
    option_allocation_event_sk    BIGINT COMMENT 'Row key: 64-bit hash of event_date, cat_reporter_imid and firm_roe_id, set by the pipeline',
    event_timestamp               TIMESTAMP COMMENT 'CAT eventTimestamp',
    date_sk                       INT COMMENT 'FK to dim_date',
    cat_reporter_sk               BIGINT COMMENT 'FK to dim_cat_reporter: the IMID the event was reported under',
    party_sk                      BIGINT COMMENT 'FK to dim_party: the reporting firm, found through the reporter',
    instrument_sk                 BIGINT COMMENT 'FK to dim_instrument: the option the optionID names, where Silver has resolved it',
    venue_sk                      BIGINT COMMENT 'FK to dim_venue, where the event names a venue and Silver has resolved it',
    account_sk                    BIGINT COMMENT 'FK to dim_account, where the event names an account and Silver has resolved it',
    desk_sk                       BIGINT COMMENT 'FK to dim_desk: the desk the firm attributes the event to. Not a CAT field',
    trader_sk                     BIGINT COMMENT 'FK to dim_trader: the trader the firm attributes the event to. Not a CAT field',
    event_type_sk                 INT COMMENT 'FK to dim_event_type',
    firm_roe_id                   STRING COMMENT 'CAT firmROEID, unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)',
    action_type                   STRING COMMENT 'CAT actionType of the version held: NEW, COR or RPR (CAT IM 7.6)',
    error_roe_id                  STRING COMMENT 'CAT errorROEID, required when action_type is RPR',
    cat_event_code                STRING COMMENT 'CHECK in MOPA,MOAA',
    cat_reporter_imid             STRING COMMENT 'CAT CATReporterIMID of the event when given, else of the file it came in (CAT IM 2.4.1.1): the IMID the event was reported under',
    allocation_key_date           TIMESTAMP COMMENT 'CAT allocationKeyDate, part of the Allocation Key',
    allocation_id                 STRING COMMENT 'CAT allocationID, part of the Allocation Key',
    option_id                     STRING COMMENT 'CAT optionID, part of the Allocation Key',
    cancel_flag                   BOOLEAN COMMENT 'CAT cancelFlag',
    cancel_timestamp              TIMESTAMP COMMENT 'CAT cancelTimestamp',
    quantity                      DECIMAL(38, 18) COMMENT 'CAT quantity',
    price                         DECIMAL(38, 18) COMMENT 'CAT price',
    side                          STRING COMMENT 'CAT side',
    firm_designated_id            STRING COMMENT 'CAT firmDesignatedID',
    institution_flag              BOOLEAN COMMENT 'CAT institutionFlag',
    trade_date                    DATE COMMENT 'CAT tradeDate',
    settlement_date               DATE COMMENT 'CAT settlementDate',
    allocation_type               STRING COMMENT 'CAT allocationType',
    correspondent_crd             BIGINT COMMENT 'CAT correspondentCRD',
    new_order_fdid                STRING COMMENT 'CAT newOrderFDID',
    allocation_instruction_time   TIMESTAMP COMMENT 'CAT allocationInstructionTime',
    occ_clearing_member_id        STRING COMMENT 'CAT occClearingMemberID',
    account_holder_type           STRING COMMENT 'CAT accountHolderType',
    prior_allocation_key_date     TIMESTAMP COMMENT 'CAT priorAllocationKeyDate',
    prior_allocation_id           STRING COMMENT 'CAT priorAllocationID',
    source_file                   STRING,
    source_batch_id               STRING,
    dv2_source_hk                 STRING COMMENT 'hash key of the Silver event link',
    quality_outcome               STRING COMMENT 'PASS / QUARANTINE'
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET
TBLPROPERTIES ('comment' = 'Gold fact: one row per simple option allocation event, as held after corrections (2 event codes, CAT IM Tech Specs v4.2.0r4, Section 5.1). Keyed in CAT by the Allocation Key. Which fields an event must carry is in primary-sources/cat_im_option_field_requirements.csv.');

-- SUPERSEDED 2026-12-26 by fact_option_trade_events, fact_option_fulfillment_events and their side tables.
-- Kept, unchanged, until the notebook that loads it is moved. Do not build on it.
CREATE TABLE IF NOT EXISTS gold.fact_option_executions (
    option_execution_sk         BIGINT,
    event_dts                   TIMESTAMP,
    date_sk                     BIGINT,
    instrument_sk               BIGINT,
    party_sk                    BIGINT,
    venue_sk                    BIGINT,
    event_type_sk               BIGINT,
    option_id                   STRING,
    cat_event_code              STRING COMMENT 'CHECK in MOOT,MOOF,MOOFS,MOFA',
    trade_id                    STRING,
    trade_key_date              TIMESTAMP COMMENT 'CAT IM v4.1.0r15 section 5.1.11 row 6 (MOOT)',
    fulfillment_id              STRING,
    fill_key_date               TIMESTAMP COMMENT 'CAT IM v4.1.0r15 section 5.1.12.1 row 6 (MOOF/MOOFS)',
    prior_fulfillment_id        STRING,
    prior_fill_key_date         TIMESTAMP COMMENT 'CAT IM v4.1.0r15 section 5.1.12.3 row 9 (MOFA)',
    quantity                    DECIMAL(38, 18),
    price                       DECIMAL(38, 18),
    capacity                    STRING,
    tape_trade_id               STRING,
    market_center_id            STRING,
    side_details_ind            STRING,
    clearing_firm               BIGINT,
    fulfillment_link_type       STRING,
    cancel_flag                 BOOLEAN,
    cancel_timestamp            TIMESTAMP,
    multi_leg_ind               BOOLEAN,
    source_file                 STRING,
    source_batch_id             STRING,
    dv2_source_hk               STRING,
    quality_outcome             STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET;

-- SUPERSEDED 2026-12-26 by fact_option_allocation_events.
-- Kept, unchanged, until the notebook that loads it is moved. Do not build on it.
CREATE TABLE IF NOT EXISTS gold.fact_option_allocations (
    option_allocation_sk        BIGINT,
    event_dts                   TIMESTAMP,
    date_sk                     BIGINT,
    instrument_sk               BIGINT,
    party_sk                    BIGINT,
    account_sk                  BIGINT,
    event_type_sk               BIGINT,
    option_id                   STRING,
    cat_event_code              STRING COMMENT 'CHECK in MOPA,MOAA',
    allocation_id               STRING,
    allocation_key_date         TIMESTAMP COMMENT 'CAT IM v4.1.0r15 section 5.1.13.1 row 6 (MOPA/MOAA)',
    prior_allocation_id         STRING,
    prior_allocation_key_date   TIMESTAMP COMMENT 'CAT IM v4.1.0r15 section 5.1.13.2 row 8 (MOAA)',
    side                        STRING,
    quantity                    DECIMAL(38, 18),
    price                       DECIMAL(38, 18),
    firm_designated_id          STRING,
    new_order_fdid              STRING,
    correspondent_crd           BIGINT,
    occ_clearing_member_id      STRING,
    trade_date                  DATE,
    settlement_date             DATE,
    allocation_type             STRING,
    institution_flag            BOOLEAN,
    account_holder_type         STRING,
    allocation_instruction_time TIMESTAMP COMMENT 'CAT IM v4.1.0r15 section 5.1.13.1 row 24 (MOPA/MOAA)',
    cancel_flag                 BOOLEAN,
    cancel_timestamp            TIMESTAMP,
    source_file                 STRING,
    source_batch_id             STRING,
    dv2_source_hk               STRING,
    quality_outcome             STRING
)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET;
