-- SPDX-License-Identifier: Apache-2.0
-- Copyright 2026 cat-pretrade-data-model contributors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- ============================================================================
-- File: 02_fact_tables.sql
-- Purpose: Gold layer - the CAIS customer records fact
-- Grain: fact_cat_customer_records is a daily snapshot
-- Partition: BY snapshot_date
-- The equity event facts are in ddl/equity, the option facts in ddl/option and
-- the multi-leg facts in ddl/multileg. The three generic event facts that were
-- here (fact_cat_order_events, fact_cat_allocations, fact_cat_quotes) were
-- retired on 2026-12-24: the equity facts replaced them.
-- Consumers: CAT submission generator (07_*.py) + Power BI semantic model
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. fact_cat_customer_records - CAIS daily snapshot
-- Covers CAT events: CAIS_Customer, CAIS_Account, CAIS_TradingRelationship
-- Snapshot grain - partitioned by snapshot_date (per CAIS file submission)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_cat_customer_records (cais_fact_sk BIGINT NOT NULL,
 snapshot_date DATE NOT NULL COMMENT 'Partition key - CAIS snapshot date',
 event_date DATE NOT NULL COMMENT 'Alias of snapshot_date for submission dispatch',
 firm_roe_id STRING NOT NULL COMMENT 'CAIS submission identifier (firm + date + seq)',
 fdid STRING NOT NULL COMMENT 'CAT Firm Designated ID - natural key of CAIS record',
 cat_event_code STRING NOT NULL COMMENT 'FK -> dim_event_type (CAIS records moved to fact_cais_* in ddl/cais/)',
 dim_party_sk BIGINT NOT NULL COMMENT 'FK -> dim_party',
 dim_account_sk BIGINT NOT NULL COMMENT 'FK -> dim_account',
 record_type STRING NOT NULL COMMENT 'CUSTOMER | ACCOUNT | TRADING_RELATIONSHIP',
 action_type STRING NOT NULL COMMENT 'INSERT | UPDATE | DELETE',
 customer_type STRING COMMENT 'INDIVIDUAL | ENTITY',
 natural_person_flag BOOLEAN,
 primary_identifier_type STRING COMMENT 'SSN | EIN | ITIN | TIN | PASSPORT',
 primary_identifier_hash STRING COMMENT 'SHA-256 of PII per CAT privacy requirements',
 birth_year INT COMMENT 'CAT allows year only',
 residence_country STRING COMMENT 'ISO 3166-1 alpha-2',
 postal_code STRING COMMENT 'First 5 digits for CAT privacy',
 account_type STRING,
 account_status STRING,
 account_open_date DATE,
 account_close_date DATE,
 trading_authorization STRING COMMENT 'For TradingRelationship records',
 authorized_trader_fdid STRING,
 relationship_start_date DATE,
 relationship_end_date DATE,
 large_trader_flag BOOLEAN COMMENT 'Regulation 13H',
 large_trader_id STRING COMMENT 'SEC-assigned LTID (first 8 chars)',
 effective_start_date DATE NOT NULL COMMENT 'Record effective date',
 dv2_source_hk STRING NOT NULL COMMENT 'Silver customer link hash - BCBS 239 lineage',
 source_system STRING,
 load_date TIMESTAMP NOT NULL,
 record_source STRING NOT NULL)
USING DELTA
PARTITIONED BY (snapshot_date)
COMMENT 'CAIS customer/account/relationship fact - daily snapshot grain'
TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
 'delta.autoOptimize.optimizeWrite'='true',
 'compression.codec'='zstd',
 'subject_area'='gold_fact',
 'cat_submission_file_type'='CAIS',
 'grain'='one row per CAIS record per snapshot');

-- ----------------------------------------------------------------------------
-- Z-ORDER optimisation - run nightly post-load
-- ----------------------------------------------------------------------------
-- OPTIMIZE fact_cat_customer_records ZORDER BY (dim_party_sk, fdid);
