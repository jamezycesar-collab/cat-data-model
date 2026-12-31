-- ==========================================================================
-- CAT-PreTrade Enterprise Trade Lifecycle - CONSOLIDATED Delta Lake DDL
-- Auto-concatenated by. Run sequentially in a Databricks notebook.
-- ==========================================================================

-- @@@ Begin: 01_party_model_delta.sql
-- ============================================================================
-- File: 01a_party_core_delta.sql
-- Purpose: Enterprise Party Model - Core Entities (5 entities, Delta Lake)
-- BSBS-G-SIB, ownership %, role capacity, desk linkage)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 5: party (supertype) - ENHANCED
-- ultimate_parent_party_id, domicile_country, tax_residency
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party (
 party_id STRING NOT NULL COMMENT 'UUID v4 - Party supertype primary key',
 party_type STRING NOT NULL COMMENT 'Discriminator enum: LEGAL_ENTITY, NATURAL_PERSON',
 party_status STRING NOT NULL COMMENT 'Lifecycle status: ACTIVE, INACTIVE, SUSPENDED, DECEASED',
 ultimate_parent_party_id STRING COMMENT 'NEW - FK to party.party_id identifying ultimate parent in ownership hierarchy (self-reference); NULL for standalone UBO; resolved by beneficial_ownership recursive CTE',
 domicile_country STRING COMMENT 'NEW - ISO 3166-1 alpha-2 country of legal domicile (regulatory residence); used for Basel BCBS 239 reporting and cross-border gating',
 tax_residency STRING COMMENT 'NEW - ISO 3166-1 alpha-2 primary tax residency country (FATCA/CRS residency); may differ from domicile and citizenship',
 created_date DATE NOT NULL COMMENT 'Record creation date in source system',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date - when this version became active',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date - 9999-12-31 for current version',
 ingestion_timestamp TIMESTAMP NOT NULL COMMENT 'Platform ingestion timestamp (UTC) - standardized from ingestion_ts',
 source_system STRING NOT NULL COMMENT 'Originating system identifier (e.g., CRM-PROD-01, ADM-FEE-01)',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit: record creation timestamp',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit: record update timestamp'
)
USING DELTA
COMMENT 'Enterprise party supertype (ISO 20022 Party) - legal entities and natural persons with enterprise enrichments: ultimate parent resolution, domicile country, and tax residency for cross-border and UBO reporting'
PARTITIONED BY (created_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'delta.logRetentionDuration' = 'interval 180 days',
 'delta.deletedFileRetentionDuration' = 'interval 30 days',
 'delta.minReaderVersion' = '3',
 'delta.minWriterVersion' = '7',
 'classification' = 'internal',
 'pii_columns' = 'none',
 'description' = 'Enterprise party supertype implementing ISO 20022 Party with UBO chain, domicile, and tax residency',
 'compression.codec' = 'zstd',
 'owner' = 'data-platform-team',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Indexing recommendations:
-- Z-ORDER BY (party_id, effective_date) - temporal lookups
-- LIQUID CLUSTERING BY (party_type, party_status, domicile_country) - equality & range filters

-- ----------------------------------------------------------------------------
-- Entity 2 of 5: legal_entity (subtype) - ENHANCED
-- fiscal_year_end, gsib_indicator, entity_legal_form (ISO 20275)
-- (incorporation_date already present in source; retained for completeness)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS legal_entity (
 party_id STRING NOT NULL COMMENT 'FK to party.party_id - PK of 1:1 subtype (inheritance from supertype)',
 lei STRING COMMENT 'Legal Entity Identifier (ISO 17442) - 20-char globally unique code issued by LOU',
 ein STRING COMMENT 'Employer Identification Number (US IRS) - 9 digits format XX-XXXXXXX',
 entity_name STRING NOT NULL COMMENT 'Legal entity name as registered at incorporation authority (PII - mask non-prod)',
 dba_name STRING COMMENT 'Doing-business-as / trading name (PII - mask non-prod)',
 entity_type STRING NOT NULL COMMENT 'High-level classification: CORPORATION, PARTNERSHIP, LLC, LP, TRUST, FUND, GOVERNMENT, SPV',
 entity_legal_form STRING COMMENT 'NEW - ISO 20275 Entity Legal Form (ELF) code; granular legal form (~3000 codes covering all jurisdictions, e.g., XTIQ=US Corporation, 8888=Other)',
 incorporation_country STRING COMMENT 'ISO 3166-1 alpha-2 country code of incorporation',
 incorporation_state STRING COMMENT 'State/province code of incorporation (Delaware, Cayman, etc.)',
 incorporation_date DATE COMMENT 'Date of incorporation / founding / registration',
 fiscal_year_end STRING COMMENT 'NEW - Fiscal year-end in MM-DD format (e.g., 12-31 for calendar year, 03-31 for Japanese FY); required for Pillar 3 and consolidated reporting',
 gsib_indicator BOOLEAN COMMENT 'NEW - Global Systemically Important Bank flag (FSB designation); drives Basel III G-SIB surcharge, TLAC, stress-test gating',
 regulatory_status STRING COMMENT 'REGISTERED_BD, REGISTERED_IA, EXEMPT, FOREIGN, UNREGISTERED',
 sic_code STRING COMMENT 'Standard Industrial Classification code (4 digits)',
 naics_code STRING COMMENT 'North American Industry Classification System code (6 digits)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Legal entity subtype (ISO 20022 Organisation) - enhanced with ISO 20275 entity_legal_form, fiscal_year_end for Pillar 3, and gsib_indicator for G-SIB surcharge identification'
PARTITIONED BY (incorporation_country)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'pii_columns' = 'entity_name,dba_name',
 'description' = 'Legal entity dimension with ISO 20275 ELF and G-SIB flag',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (lei, ein) - regulatory lookup hotspots
-- PII masking: apply external-view redaction for entity_name, dba_name in non-prod

-- ----------------------------------------------------------------------------
-- Entity 3 of 5: natural_person (subtype) - ENHANCED
-- nationality, mifid_classification
-- (tax_id_type already present in source; retained for completeness)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS natural_person (
 party_id STRING NOT NULL COMMENT 'FK to party.party_id - PK of 1:1 subtype',
 first_name STRING COMMENT 'PII - given name (mask non-prod via external view)',
 middle_name STRING COMMENT 'PII - middle name/initial (mask non-prod)',
 last_name STRING COMMENT 'PII - family name/surname (mask non-prod via external view)',
 name_suffix STRING COMMENT 'Generational/honorific suffix: Jr, Sr, II, III',
 date_of_birth DATE COMMENT 'PII - DOB; use YYYY-01-15 placeholder in non-prod',
 nationality STRING COMMENT 'NEW - ISO 3166-1 alpha-2 nationality code; MiFID II National ID construction (e.g., concatenated with passport number per MiFIR RTS 22)',
 citizenship_country STRING COMMENT 'ISO 3166-1 alpha-2 country of citizenship (may be multiple; see party_identifier for additional)',
 tax_residency_country STRING COMMENT 'ISO 3166-1 alpha-2 primary tax residency (CRS/FATCA); may differ from citizenship',
 tax_id_type STRING COMMENT 'Tax identifier scheme: SSN (US), ITIN (US), FOREIGN_TIN, EIN',
 tax_id_encrypted STRING COMMENT 'Encrypted tax ID (AES-256-GCM); decrypt only in secure context',
 mifid_classification STRING COMMENT 'NEW - MiFID II client classification: RETAIL, PROFESSIONAL_ELECTIVE, PROFESSIONAL_PER_SE, ELIGIBLE_COUNTERPARTY; drives suitability/appropriateness obligations',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Natural person subtype - individuals with trading, beneficial ownership, or signatory roles; enhanced with nationality (for MiFIR National ID), MiFID II classification, and encrypted tax identifiers'
PARTITIONED BY (citizenship_country)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'pii_columns' = 'first_name,middle_name,last_name,date_of_birth,tax_id_encrypted,nationality',
 'description' = 'Natural person dimension with MiFID II classification and MiFIR National ID inputs',
 'compression.codec' = 'zstd',
 'encryption' = 'AES-256-GCM for tax_id_encrypted',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- PII CRITICAL: first_name, last_name, date_of_birth, tax_id_encrypted, nationality
-- Create masked view natural_person_masked for analytics and non-prod consumption

-- ----------------------------------------------------------------------------
-- Entity 4 of 5: party_role (enriched) - ENHANCED
-- role_capacity (PRINCIPAL / AGENCY / RISKLESS_PRINCIPAL), desk_id
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_role (
 party_role_id STRING NOT NULL COMMENT 'UUID v4 - Party role primary key',
 party_id STRING NOT NULL COMMENT 'FK to party.party_id',
 role_type STRING NOT NULL COMMENT 'Role taxonomy (FK to ref_party_role): ACCOUNT_HOLDER, COUNTERPARTY, BROKER_DEALER, CUSTODIAN, BENEFICIAL_OWNER, AUTHORIZED_TRADER, MARKET_MAKER, EXCHANGE_OPERATOR, CLEARING_MEMBER, PRIME_BROKER, INTRODUCING_BROKER, CORRESPONDENT, SETTLEMENT_AGENT, ISSUER, LENDER, BORROWER, CCP',
 role_capacity STRING COMMENT 'NEW - Trading capacity for this role (FIX tag 528): PRINCIPAL (principal trading), AGENCY (pure agent), RISKLESS_PRINCIPAL (facilitation with offsetting fill)',
 role_status STRING NOT NULL COMMENT 'ACTIVE, INACTIVE, SUSPENDED, PENDING, REVOKED',
 role_context STRING COMMENT 'Additional context - e.g., desk name, division, trading floor identifier',
 desk_id STRING COMMENT 'NEW - FK to desk.desk_id; links role to trading desk / business unit for MAR/STOR and info-barrier resolution',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date - when role assignment became active',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party role assignments (ISO 20022 Role) - polymorphic role-to-party mapping enhanced with FIX tag 528 role_capacity and desk linkage for MAR surveillance and information-barrier enforcement'
PARTITIONED BY (role_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Party role assignments with capacity and desk linkage',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (party_id, role_type) - common access pattern
-- LIQUID CLUSTERING BY (role_status, desk_id)

-- ----------------------------------------------------------------------------
-- Entity 5 of 5: party_relationship (enriched) - ENHANCED
-- control_type, relationship_category
-- (ownership_percentage already present in source; retained)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_relationship (
 relationship_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 parent_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - parent/superior side (e.g., parent company, controlling party)',
 child_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - child/subordinate side (e.g., subsidiary, controlled party)',
 relationship_type STRING NOT NULL COMMENT 'Relationship taxonomy: PARENT_SUBSIDIARY, CONTROL_PERSON, AUTHORIZED_TRADER_OF, BENEFICIAL_OWNER_OF, PRIME_BROKER_CLIENT, CLEARING_RELATIONSHIP, CUSTODY_RELATIONSHIP, CORRESPONDENT_RELATIONSHIP, GIVE_UP, INTRODUCING_BROKER_RELATIONSHIP',
 relationship_category STRING COMMENT 'NEW - High-level grouping: OWNERSHIP, CONTROL, AUTHORIZATION, COMMERCIAL, REGULATORY; enables filtering for Form 13F/13G/13D and Rule 144A compliance',
 control_type STRING COMMENT 'NEW - For CONTROL-category relationships: VOTING_CONTROL, ECONOMIC_CONTROL, BOARD_CONTROL, CONTRACTUAL_CONTROL, JOINT_VENTURE; drives 10-percent-owner and control-person disclosure',
 relationship_status STRING NOT NULL COMMENT 'ACTIVE, TERMINATED, SUSPENDED, PENDING',
 ownership_percentage DECIMAL(7,4) COMMENT 'Ownership percentage for BENEFICIAL_OWNER_OF (0.0000 to 100.0000); DECIMAL(7,4) precision for sub-basis-point reporting',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party relationships - hierarchies and associations enriched with relationship_category (OWNERSHIP/CONTROL/AUTHORIZATION) and control_type (VOTING/ECONOMIC/BOARD/CONTRACTUAL) for 13F/13D/13G and control-person reporting'
PARTITIONED BY (relationship_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Party relationships with control typology',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (parent_party_role_id, child_party_role_id) - hierarchy traversal
-- LIQUID CLUSTERING BY (relationship_category, relationship_status)

-- ============================================================================
-- END OF FILE - 5 CREATE TABLE statements
-- Verification: grep -c "CREATE TABLE" should return 5
-- ============================================================================
-- ============================================================================
-- File: 01b_party_attributes_delta.sql
-- Purpose: Enterprise Party Model - Attribute Entities (4 entities, Delta Lake)
-- SIC/NAICS/GICS/FATF on classification; account_purpose/margin_type/
-- custodian_party_id on account.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 4: party_identifier (enriched) - ENHANCED
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_identifier (
 identifier_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 party_id STRING NOT NULL COMMENT 'FK to party.party_id',
 id_type STRING NOT NULL COMMENT 'Identifier scheme: LEI, EIN, SSN, CRD, IMID, MPID, FDID, LTID, SWIFT_BIC, DTCC_PARTICIPANT, CLEARING_NUMBER, OCC_CLEARING_MEMBER, NFA_ID, IARD, SEC_FILE_NUMBER, CFTC_ID, PASSPORT, NATIONAL_ID',
 id_value STRING NOT NULL COMMENT 'Identifier value - encrypted for SSN/TIN/passport; plaintext for LEI/EIN',
 id_issuer STRING COMMENT 'NEW - Issuing organization / LOU / government agency (e.g., GLEIF-accredited LOU, IRS, UK Passport Office)',
 id_country STRING COMMENT 'NEW - ISO 3166-1 alpha-2 country of issuance (jurisdiction of the identifier)',
 issuing_authority STRING COMMENT 'Authority that issued the identifier (e.g., SEC, FINRA, DTCC, SWIFT); may equal id_issuer for regulatory IDs',
 verification_date DATE COMMENT 'NEW - Date the identifier was last verified/refreshed (KYC refresh cycle driver; null = not verified)',
 is_primary BOOLEAN DEFAULT false COMMENT 'Primary identifier flag for this id_type within the party (exactly one TRUE per party+id_type)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party identifiers with issuer/country provenance and KYC verification_date; supports regulatory cross-reference (LEI, CRD, MPID, IMID, FDID/LTID for CAT)'
PARTITIONED BY (id_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Party identifier catalog with issuer and verification provenance',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (party_id, id_type, id_value) - KYC/regulatory lookup
-- LIQUID CLUSTERING BY (id_type, id_country)

-- ----------------------------------------------------------------------------
-- Entity 2 of 4: party_address (enriched) - ENHANCED
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_address (
 address_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 party_id STRING NOT NULL COMMENT 'FK to party.party_id',
 address_type STRING NOT NULL COMMENT 'Physical/logical address type: LEGAL, MAILING, TRADING_DESK, REGISTERED_AGENT, PRINCIPAL_OFFICE, BRANCH, CONTACT',
 address_purpose STRING COMMENT 'NEW - Usage purpose: REGISTERED (jurisdictional/legal record), OPERATIONAL (daily operations), MAILING (statements/correspondence), LEGAL (service of process); an address_type may have multiple purposes over time',
 address_line_1 STRING COMMENT 'PII - street address (mask non-prod)',
 address_line_2 STRING COMMENT 'PII - suite/floor/unit',
 city STRING COMMENT 'City/municipality',
 state_province STRING COMMENT 'State/province/region abbreviation',
 postal_code STRING COMMENT 'ZIP / postal code',
 country_code STRING NOT NULL COMMENT 'ISO 3166-1 alpha-2 (e.g., US, GB, JP) - FK-enforceable against ref_country',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party addresses with address_purpose distinguishing REGISTERED / OPERATIONAL / MAILING / LEGAL use; PII-sensitive with non-prod masking obligations'
PARTITIONED BY (country_code)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'pii_columns' = 'address_line_1,address_line_2,city,state_province,postal_code',
 'description' = 'Address dimension (PII-sensitive) with purpose tagging',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (party_id, address_type, address_purpose)
-- PII: address fields require non-prod masking via external view

-- ----------------------------------------------------------------------------
-- Entity 3 of 4: party_classification (enriched) - ENHANCED
-- sic_code, naics_code, gics_sector, fatf_risk_rating
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_classification (
 classification_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 party_id STRING NOT NULL COMMENT 'FK to party.party_id',
 classification_scheme STRING NOT NULL COMMENT 'Scheme: MIFID_CLIENT (CAT), CFTC_CLASSIFICATION, SEC_13F, FATCA_STATUS, CRS_STATUS, INSTITUTIONAL_TYPE, CAT_CUSTOMER_TYPE, KYC_RATING, SANCTIONS_SCREENING',
 classification_value STRING NOT NULL COMMENT 'Scheme-specific value (e.g., PROFESSIONAL, RETAIL, INSTITUTIONAL, FFI, PASSIVE_NFFE)',
 sic_code STRING COMMENT 'NEW - Standard Industrial Classification code (4 digits); enables sector-based surveillance and sanctions screening',
 naics_code STRING COMMENT 'NEW - North American Industry Classification System code (6 digits); NA replacement for SIC',
 gics_sector STRING COMMENT 'NEW - MSCI/S&P Global Industry Classification Standard sector (e.g., 10=Energy, 25=Consumer Discretionary, 40=Financials)',
 fatf_risk_rating STRING COMMENT 'NEW - FATF AML/CTF risk classification: HIGH, MEDIUM, LOW; drives EDD (Enhanced Due Diligence) gating and transaction monitoring thresholds',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party classifications - regulatory (MiFID/SEC/CFTC/FATCA/CRS) and commercial (SIC/NAICS/GICS) classifications with FATF AML risk tier'
PARTITIONED BY (classification_scheme)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Classification mappings with SIC/NAICS/GICS and FATF risk tiering',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (party_id, classification_scheme)
-- LIQUID CLUSTERING BY (fatf_risk_rating, gics_sector)

-- ----------------------------------------------------------------------------
-- Entity 4 of 4: account (enriched) - ENHANCED
-- account_purpose, base_currency (already present), margin_type, custodian_party_id
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS account (
 account_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 account_holder_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id (role_type = ACCOUNT_HOLDER)',
 account_number STRING NOT NULL COMMENT 'Firm-assigned account number; unique within firm',
 account_type STRING NOT NULL COMMENT 'Account category: CUSTOMER_CASH, CUSTOMER_MARGIN, PROPRIETARY, MARKET_MAKING, ERROR_ACCOUNT, AVERAGE_PRICE, ALLOCATION, OMNIBUS, GIVE_UP, PRIME_BROKERAGE, CUSTODY',
 account_subtype STRING COMMENT 'Further classification: IRA, 401K, JOINT, UGMA, INDIVIDUAL, EDGE, SMA, UMA, LLC, PARTNERSHIP',
 account_purpose STRING COMMENT 'NEW - Intended purpose: TRADING, INVESTMENT, HEDGING, SEGREGATED, FIRM_CAPITAL, CUSTODY_ONLY, CLEARING; drives regulatory segregation and reg-capital treatment',
 firm_designated_id STRING COMMENT 'CAIS FDID - Firm Designated ID reported to CAT for this account (CAT Rule 613)',
 account_name STRING COMMENT 'PII - account name/nickname; mask non-prod',
 account_status STRING NOT NULL COMMENT 'Lifecycle: OPEN, CLOSED, FROZEN, RESTRICTED, DORMANT, LIQUIDATING',
 opening_date DATE COMMENT 'Date account was opened',
 closing_date DATE COMMENT 'Date account was closed (null if still open)',
 base_currency STRING DEFAULT 'USD' COMMENT 'ISO 4217 base currency of account (NEW in SKILL but DEFAULT retained)',
 margin_eligible_flag BOOLEAN DEFAULT false COMMENT 'Whether account can trade on margin (renamed from margin_eligible boolean convention)',
 margin_type STRING COMMENT 'NEW - Margin regime: REG_T (Fed Reg T, 50%), PORTFOLIO_MARGIN (SEC-approved PM, risk-based), PROPRIETARY (firm margin), CASH (no margin), CUSTOMER_PORTFOLIO_MARGIN',
 options_level INT DEFAULT 0 COMMENT 'Options approval: 0=none, 1=covered calls, 2=spreads, 3=puts, 4=uncovered writes, 5=complex spreads',
 custodian_party_id STRING COMMENT 'NEW - FK to party.party_id identifying custodian for this account; NULL for self-custody',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 account_holder_type STRING COMMENT 'CAT accountHolderType - the type of beneficial owner of the account, as the firm classifies it; serves allocations, the sides of a trade and quotes',
 institution_flag BOOLEAN COMMENT 'CAT institutionFlag - TRUE when the account meets the definition of institution under FINRA Rule 4512(c)',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Customer and proprietary accounts - enriched with account_purpose, margin_type (Reg T / Portfolio Margin), and custodian_party_id for tri-party custody linkage'
PARTITIONED BY (account_status)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'pii_columns' = 'account_name,account_number',
 'description' = 'Account dimension (customer, proprietary, firm) with margin regime and custodian linkage',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (account_holder_role_id, account_number)
-- LIQUID CLUSTERING BY (account_type, account_status, margin_type)
-- PII: account_name and account_number should be masked in non-prod

-- ============================================================================
-- END OF FILE - 4 CREATE TABLE statements
-- Verification: grep -c "CREATE TABLE" should return 4
-- ============================================================================
-- ============================================================================
-- File: 01c_party_new_delta.sql
-- Purpose: Enterprise Party Model - NEW Party Entities (5 entities, Delta Lake)
-- Net New: party_contact, party_regulatory_status, party_credit_rating,
-- beneficial_ownership (UBO chain - recursive CTE ready), desk
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 5: party_contact (NEW)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_contact (
 contact_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 party_id STRING NOT NULL COMMENT 'FK to party.party_id',
 contact_type STRING NOT NULL COMMENT 'Contact channel: PHONE_OFFICE, PHONE_MOBILE, FAX, EMAIL_BUSINESS, EMAIL_COMPLIANCE, SWIFT_BIC, TELEX',
 contact_value STRING NOT NULL COMMENT 'Channel-specific value (E.164 phone, RFC 5322 email, 8/11-char SWIFT BIC); PII - mask non-prod',
 is_primary BOOLEAN DEFAULT false COMMENT 'Primary contact flag for this contact_type within the party',
 contact_purpose STRING COMMENT 'Business purpose: TRADING, SETTLEMENT, OPERATIONS, COMPLIANCE, LEGAL, GENERAL',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date (when this contact became active)',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party contact details - phone, email, fax, SWIFT BIC - per contact_type and purpose; PII-sensitive; supports trading/settlement/compliance channel routing'
PARTITIONED BY (contact_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'pii_columns' = 'contact_value',
 'description' = 'Party contact methods with purpose and primary flag',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (party_id, contact_type)

-- ----------------------------------------------------------------------------
-- Entity 2 of 5: party_regulatory_status (NEW)
-- Covers dictionary phantom W-01 (regulatory_id_xref replacement)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_regulatory_status (
 regulatory_status_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 party_id STRING NOT NULL COMMENT 'FK to party.party_id',
 regulator_code STRING NOT NULL COMMENT 'Regulator identifier (FK to ref_regulator): SEC, FINRA, FCA, BaFin, ESMA, MAS, JFSA, CFTC, ASIC, OSC',
 jurisdiction STRING COMMENT 'ISO 3166-1 alpha-2 jurisdiction of registration',
 registration_number STRING NOT NULL COMMENT 'Regulator-assigned registration number (e.g., SEC file number, FINRA CRD, FCA FRN)',
 registration_type STRING COMMENT 'License class: BROKER_DEALER, INVESTMENT_ADVISER, FUTURES_COMMISSION_MERCHANT, MARKET_MAKER, ATS, CLEARING_MEMBER, MTF, OTF, SWAP_DEALER, MSBSP',
 registration_status STRING NOT NULL COMMENT 'Status: ACTIVE, PENDING, SUSPENDED, REVOKED, WITHDRAWN, LAPSED',
 registration_date DATE COMMENT 'Date of original registration / license grant',
 expiry_date DATE COMMENT 'Date license expires (null = indefinite)',
 last_review_date DATE COMMENT 'Date of most recent regulatory review / examination',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date of this status version',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party regulatory registrations per jurisdiction and regulator - supersedes W-01 phantom regulatory_id_xref; drives cross-border gating and license-validity checks'
PARTITIONED BY (regulator_code)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Regulatory registration status per regulator and jurisdiction',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (party_id, regulator_code, registration_status)

-- ----------------------------------------------------------------------------
-- Entity 3 of 5: party_credit_rating (NEW)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS party_credit_rating (
 rating_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 party_id STRING NOT NULL COMMENT 'FK to party.party_id',
 agency STRING NOT NULL COMMENT 'Rating agency: S&P, MOODYS, FITCH, DBRS, KROLL, AM_BEST, JCR, R&I (FK-enforceable against ref_credit_rating_scale.agency)',
 rating_type STRING NOT NULL COMMENT 'Rating category: LT_ISSUER_CREDIT, ST_ISSUER_CREDIT, SENIOR_UNSECURED, SUBORDINATED, COUNTERPARTY, FINANCIAL_STRENGTH',
 rating STRING NOT NULL COMMENT 'Agency-native rating notation (FK to ref_credit_rating_scale): e.g., AAA, AA+, BBB-, Baa2, Ba1',
 rating_numeric INT COMMENT 'Normalized numeric rank for cross-agency comparison (1=AAA..22=D)',
 outlook STRING COMMENT 'Forward outlook: STABLE, POSITIVE, NEGATIVE, DEVELOPING',
 watch_status STRING COMMENT 'Credit watch: NONE, POSITIVE, NEGATIVE, EVOLVING',
 rating_date DATE NOT NULL COMMENT 'Date rating was issued or last affirmed',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date (when rating took effect)',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date (when rating was withdrawn / superseded)',
 source_report_url STRING COMMENT 'URL or document ID of the rating report for evidence linkage',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party credit ratings across NRSROs (S&P/Moody''s/Fitch/DBRS/Kroll/AM Best/JCR/R&I) - supports counterparty limits, capital calc, and credit-event surveillance'
PARTITIONED BY (agency)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Counterparty credit ratings per agency with normalized numeric rank',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (party_id, agency, rating_date)

-- ----------------------------------------------------------------------------
-- Entity 4 of 5: beneficial_ownership (NEW)
-- section 1A Beneficial Ownership Resolution Pattern - recursive CTE ready
-- Self-referencing via owner_party_id and owned_party_id (both FK to party)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS beneficial_ownership (
 ownership_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 owner_party_id STRING NOT NULL COMMENT 'FK to party.party_id - OWNER side (controlling party); self-referencing with owned_party_id',
 owned_party_id STRING NOT NULL COMMENT 'FK to party.party_id - OWNED side (controlled party); self-referencing with owner_party_id',
 ownership_percentage DECIMAL(7,4) NOT NULL COMMENT 'Ownership percentage (0.0000 to 100.0000); used in recursive CTE multiplication for UBO chain',
 control_flag BOOLEAN NOT NULL DEFAULT false COMMENT 'TRUE if owner has de-facto control irrespective of percentage (board/voting/contractual)',
 chain_level INT COMMENT 'Depth in ownership chain (1 = direct, 2 = through one intermediary,...); POPULATED BY RECURSIVE CTE - raw records may leave NULL',
 ultimate_beneficial_owner_flag BOOLEAN NOT NULL DEFAULT false COMMENT 'TRUE when this row represents the terminal UBO (owner has no further owners); resolved by section 1A recursive CTE',
 beneficial_ownership_source STRING COMMENT 'Evidence source: 10-PERCENT-RULE, FORM_13D, FORM_13G, CUSTOMER_KYC, SEC_REGISTRATION, COMPANIES_HOUSE, CORPORATE_REGISTRY',
 declaration_date DATE COMMENT 'Date the ownership was disclosed / declared',
 verification_date DATE COMMENT 'Date of last ownership verification (KYC refresh)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Beneficial ownership chain - self-referencing table designed for recursive CTE traversal per section 1A Beneficial Ownership Resolution Pattern; supports 10-percent rule, 13D/13G, and 5th AMLD UBO disclosure'
PARTITIONED BY (ultimate_beneficial_owner_flag)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'UBO chain - recursive CTE traversal ready (chain_level populated via WITH RECURSIVE)',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'traversal_pattern' = 'RECURSIVE_CTE',
 'source_lineage' = 'pre-trade'
);

-- SELF-REFERENCING FKs (enforced via Unity Catalog constraints in):
-- CONSTRAINT fk_bo_owner FOREIGN KEY (owner_party_id) REFERENCES party(party_id)
-- CONSTRAINT fk_bo_owned FOREIGN KEY (owned_party_id) REFERENCES party(party_id)
-- Z-ORDER BY (owned_party_id, chain_level, effective_date) - optimized for UBO traversal

-- ----------------------------------------------------------------------------
-- Entity 5 of 5: desk (NEW)
-- Trading desk / business unit hierarchy. Covers dictionary phantom "desk" gap.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS desk (
 desk_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 desk_name STRING NOT NULL COMMENT 'Desk / business unit name (e.g., US EQUITIES CASH, FX SPOT, RATES DERIVATIVES)',
 desk_code STRING COMMENT 'Short code / ticker for the desk (uppercase, unique within firm)',
 desk_type STRING NOT NULL COMMENT 'Desk category: SALES, TRADING, RESEARCH, OPERATIONS, COMPLIANCE, MIDDLE_OFFICE, PRIME_SERVICES, MARKET_MAKING',
 asset_class STRING COMMENT 'Primary asset class (EQUITY, FIXED_INCOME, FX, COMMODITY, DERIVATIVES, MULTI_ASSET, CRYPTO)',
 parent_desk_id STRING COMMENT 'FK to desk.desk_id - parent desk for hierarchy; NULL = top-level division',
 legal_entity_id STRING NOT NULL COMMENT 'FK to party.party_id (for the legal_entity subtype) - booking entity for the desk',
 cost_center STRING COMMENT 'Finance cost center code (for P&L allocation)',
 location STRING COMMENT 'Primary office location (e.g., NYC, LDN, HKG, TYO)',
 information_barrier_id STRING COMMENT 'Information-barrier / Chinese-wall group ID - desks sharing an ID may freely communicate; across IDs require escalation',
 desk_status STRING NOT NULL COMMENT 'Status: ACTIVE, DISBANDED, MERGED, REORGANIZED',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Trading desk / business unit hierarchy (self-referencing via parent_desk_id); drives desk attribution, information-barrier enforcement, P&L allocation, and MAR/STOR surveillance partitioning'
PARTITIONED BY (desk_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Desk hierarchy with info-barrier grouping and booking-entity linkage',
 'compression.codec' = 'zstd',
 'subject_area' = 'party',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (legal_entity_id, desk_type)
-- parent_desk_id self-referencing FK enforced in 

-- ============================================================================
-- END OF FILE - 5 CREATE TABLE statements
-- Verification: grep -c "CREATE TABLE" should return 5
-- beneficial_ownership has chain_level column for recursive traversal: CHECK
-- beneficial_ownership self-refs owner_party_id + owned_party_id to party: CHECK
-- ============================================================================
-- @@@ End: 01_party_model_delta.sql

-- @@@ Begin: 02_instrument_model_delta.sql
-- ============================================================================
-- File: 02a_instrument_core_delta.sql
-- Purpose: Enterprise Instrument Model - Core + Cash Subtypes (5 entities, Delta Lake)
-- equity_attributes, option_attributes, fixed_income_attributes enriched;
-- digital_asset_attributes retained.
-- Inheritance: every subtype has instrument_id BIGINT/STRING NOT NULL FK to instrument.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 5: instrument (supertype) - ENHANCED
-- instrument_group (CASH/DERIVATIVE/STRUCTURED),
-- isda_product_type, notional_currency, is_otc
-- (maturity_date already present; retained)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instrument (
 instrument_id STRING NOT NULL COMMENT 'UUID v4 - Instrument supertype primary key',
 instrument_type STRING NOT NULL COMMENT 'Discriminator: instrument type code of ref_instrument_type, for example COMMON_STOCK, ETF, CORPORATE_BOND, GOVERNMENT_BOND, OPTION, FUTURE, FX_SPOT, COMMODITY (FK-enforceable to ref_instrument_type)',
 instrument_group STRING COMMENT 'NEW - High-level group: CASH (spot securities), DERIVATIVE (OTC/listed contracts), STRUCTURED (multi-component products); drives capital treatment and trade reporting routing',
 primary_symbol STRING NOT NULL COMMENT 'Primary trading symbol (e.g., AAPL, SPY, ES= for futures)',
 instrument_name STRING COMMENT 'Full descriptive name (e.g., Apple Inc. Common Stock)',
 instrument_status STRING NOT NULL COMMENT 'Lifecycle: ACTIVE, SUSPENDED, HALTED, DELISTED, MATURED, DEFAULTED, BANKRUPTCY',
 isda_product_type STRING COMMENT 'NEW - ISDA FpML product taxonomy value (e.g., VanillaOption, IRSwap, CreditDefaultSwap, TotalReturnSwap, FXForward); canonical product ID for OTC derivatives',
 is_otc BOOLEAN DEFAULT false COMMENT 'NEW - TRUE if OTC (off-exchange, bilateral); FALSE for exchange-listed',
 issue_date DATE COMMENT 'Original issue date (IPO for equities, issuance for bonds, trade date for OTC derivatives)',
 maturity_date DATE COMMENT 'Maturity / expiration date (null for perpetual equities)',
 primary_currency STRING NOT NULL DEFAULT 'USD' COMMENT 'ISO 4217 primary trading currency',
 notional_currency STRING COMMENT 'NEW - ISO 4217 currency for notional amount (may differ from trading currency for cross-currency swaps, FX forwards)',
 country_of_risk STRING COMMENT 'ISO 3166-1 alpha-2 country code for credit/political risk',
 created_date DATE NOT NULL COMMENT 'Record creation date',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Instrument supertype (ISO 20022 Security) - enriched with instrument_group (CASH/DERIVATIVE/STRUCTURED), ISDA product taxonomy, notional currency, and OTC indicator for enterprise coverage'
PARTITIONED BY (instrument_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Instrument supertype with ISDA/FpML product taxonomy and OTC flag',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (instrument_id, primary_symbol)
-- LIQUID CLUSTERING BY (instrument_group, instrument_status, is_otc)

-- ----------------------------------------------------------------------------
-- Entity 2 of 5: equity_attributes (subtype) - ENHANCED
-- dividend_frequency, voting_rights (already boolean - renamed), free_float_pct, index_membership
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS equity_attributes (
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - PK of 1:1 subtype (inheritance)',
 share_class STRING COMMENT 'Share class: A, B, C, D, COMMON, PREFERRED, TRACKING, CUMULATIVE_PREFERRED, CONVERTIBLE_PREFERRED',
 voting_rights_flag BOOLEAN COMMENT 'Whether shares carry voting rights (renamed from voting_rights_indicator boolean convention)',
 dividend_type STRING COMMENT 'CASH, STOCK, NONE, SPECIAL, SPECIAL_RECURRING',
 dividend_frequency STRING COMMENT 'NEW - Declared cadence: QUARTERLY, SEMI_ANNUAL, ANNUAL, MONTHLY, IRREGULAR, NONE',
 par_value DECIMAL(18,8) COMMENT 'Par / stated value per share',
 shares_outstanding BIGINT COMMENT 'Total shares outstanding (as of reference date)',
 shares_float BIGINT COMMENT 'Public float shares (excludes restricted/insiders)',
 free_float_pct DECIMAL(7,4) COMMENT 'NEW - Free float percentage (0.0000 to 100.0000); drives index eligibility and liquidity assessment',
 market_cap_tier STRING COMMENT 'Category: MEGA (>200B), LARGE (10-200B), MID (2-10B), SMALL (300M-2B), MICRO (50-300M), NANO (<50M)',
 index_membership STRING COMMENT 'NEW - Comma-separated list of major index memberships (SP500, RUSSELL2000, DJIA, NASDAQ100, FTSE100, STOXX50); stored as string due to small, slowly-changing cardinality',
 primary_exchange_mic STRING NOT NULL COMMENT 'ISO 10383 Market Identifier Code (e.g., XNYS for NYSE); FK to ref_mic',
 nms_indicator BOOLEAN NOT NULL DEFAULT true COMMENT 'NMS stock flag; required for CAT reporting (Rule 613)',
 reg_sho_threshold_flag BOOLEAN DEFAULT false COMMENT 'Reg SHO threshold security flag (renamed)',
 adr_flag BOOLEAN DEFAULT false COMMENT 'American Depositary Receipt flag (renamed)',
 etf_flag BOOLEAN DEFAULT false COMMENT 'Exchange-Traded Fund/Product flag (renamed)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Equity-specific attributes (inheritance subtype) - enriched with dividend frequency, free float %, and index membership for liquidity / index attribution'
PARTITIONED BY (primary_exchange_mic)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Equity dimension with dividend frequency, free float, and index membership',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Inheritance FK: CONSTRAINT fk_equity_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id) [enforced in ]
-- Z-ORDER BY (instrument_id, primary_exchange_mic)
-- LIQUID CLUSTERING BY (nms_indicator, market_cap_tier, etf_flag)

-- ----------------------------------------------------------------------------
-- Entity 3 of 5: option_attributes (subtype) - ENHANCED
-- exercise_style (already present), settlement_method (rename settlement_type),
-- contract_multiplier (already present), barrier_type, barrier_level
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS option_attributes (
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - PK of 1:1 subtype',
 underlying_instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - underlying security (self-ref via instrument)',
 strike_price DECIMAL(18,8) NOT NULL COMMENT 'Strike / exercise price (absolute, not adjusted for splits/dividends)',
 expiration_date DATE NOT NULL COMMENT 'Option expiration date',
 put_call_indicator STRING NOT NULL COMMENT 'PUT or CALL',
 exercise_style STRING NOT NULL COMMENT 'AMERICAN (anytime before expiry), EUROPEAN (at expiry only), BERMUDAN (discrete dates)',
 contract_multiplier DECIMAL(18,4) NOT NULL DEFAULT 100 COMMENT 'Contract multiplier (100 for standard equity options, 10 for mini, 1000 for some FX)',
 settlement_method STRING NOT NULL COMMENT 'Renamed from settlement_type per : PHYSICAL (deliver underlying) or CASH (cash settle intrinsic)',
 option_type STRING NOT NULL COMMENT 'STANDARD, NON_STANDARD, FLEX, BINARY, MINI, WEEKLY, QUARTERLY, LEAPS',
 barrier_type STRING COMMENT 'NEW - For exotic/barrier options: KNOCK_IN, KNOCK_OUT, UP_AND_IN, UP_AND_OUT, DOWN_AND_IN, DOWN_AND_OUT, DOUBLE_BARRIER, NONE',
 barrier_level DECIMAL(18,8) COMMENT 'NEW - Barrier trigger level (null for vanilla options); used with barrier_type for exotic pricing',
 occ_symbol STRING COMMENT 'OCC clearing symbol (21-char format: ROOT[6] + YYMMDD[6] + C/P[1] + STRIKE[8])',
 series_name STRING COMMENT 'Full series description with maturity + strike',
 open_interest BIGINT COMMENT 'Current open interest in contracts',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Option-specific attributes (inheritance subtype) - enriched with barrier_type / barrier_level for exotic options (knock-in/out)'
PARTITIONED BY (expiration_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Option dimension with exercise style, settlement method, and barrier features',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Inheritance FK: CONSTRAINT fk_option_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- Self-FK: CONSTRAINT fk_option_underlying FOREIGN KEY (underlying_instrument_id) REFERENCES instrument(instrument_id)
-- Z-ORDER BY (underlying_instrument_id, expiration_date, strike_price, put_call_indicator)

-- ----------------------------------------------------------------------------
-- Entity 4 of 5: fixed_income_attributes (subtype) - ENHANCED
-- day_count_convention (already present), payment_frequency (rename coupon_frequency),
-- accrued_interest_calc, callable_flag (rename), puttable_flag (rename), benchmark_spread (already via spread_bps)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fixed_income_attributes (
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - PK of 1:1 subtype',
 issuer_party_id STRING COMMENT 'FK to party.party_id - bond issuer',
 coupon_rate DECIMAL(10,6) COMMENT 'Annual coupon rate as decimal (e.g., 0.052500 for 5.25%)',
 payment_frequency STRING COMMENT 'Renamed from coupon_frequency per : ANNUAL, SEMI_ANNUAL, QUARTERLY, MONTHLY, ZERO_COUPON, FLOATING, VARIABLE',
 face_value DECIMAL(18,4) COMMENT 'Par / face value per unit (typically 1000 or 100)',
 day_count_convention STRING COMMENT 'ISDA 2006 day count (FK to ref_day_count): 30_360, ACT_360, ACT_365_FIXED, ACT_ACT_ISDA, ACT_365_L, 30E_360, BUS_252',
 accrued_interest_calc STRING COMMENT 'NEW - Method for accrued interest: LINEAR, COMPOUNDED, YIELD_BASED, MARKET_CONVENTION; interacts with day_count for settlement calc',
 credit_rating STRING COMMENT 'Composite credit rating (denormalized snapshot; authoritative data in party_credit_rating/instrument rating)',
 rating_agency STRING COMMENT 'Rating agency for credit_rating snapshot: SP, MOODYS, FITCH, DBRS, JCRA',
 seniority STRING COMMENT 'SENIOR_SECURED, SENIOR_UNSECURED, SUBORDINATED, JUNIOR, MEZZANINE, EQUITY_TRANCHE',
 callable_flag BOOLEAN DEFAULT false COMMENT 'Whether bond is callable by issuer (renamed from callable_indicator)',
 puttable_flag BOOLEAN DEFAULT false COMMENT 'Whether bondholder has put option (renamed from puttable_indicator)',
 convertible_flag BOOLEAN DEFAULT false COMMENT 'Convertible to equity flag (renamed from convertible_indicator)',
 bond_type STRING COMMENT 'TREASURY, AGENCY, CORPORATE, MUNICIPAL, SOVEREIGN, STRUCTURED, COVERED, PERPETUAL, MBS, ABS',
 benchmark_index STRING COMMENT 'Reference rate (for FRN): SOFR, EURIBOR, SONIA, TONA, CDOR, LIBOR (legacy)',
 benchmark_spread DECIMAL(10,4) COMMENT 'NEW - Benchmark spread as decimal (e.g., 0.0150 for +150 bps); supersedes spread_bps naming; spread_bps retained for backward compat',
 spread_bps INT COMMENT 'DEPRECATED - retained for source compat; prefer benchmark_spread (decimal)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Fixed income attributes (inheritance subtype) - enriched with payment_frequency, accrued_interest_calc, and benchmark_spread'
PARTITIONED BY (bond_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Fixed income dimension with day count, payment frequency, and call/put features',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Inheritance FK: CONSTRAINT fk_fi_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- Issuer FK: CONSTRAINT fk_fi_issuer FOREIGN KEY (issuer_party_id) REFERENCES party(party_id)
-- Z-ORDER BY (instrument_id, maturity_date, coupon_rate)

-- ----------------------------------------------------------------------------
-- Entity 5 of 5: digital_asset_attributes (subtype) - UNCHANGED PER 
-- Retained from source with inheritance FK discipline documented
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS digital_asset_attributes (
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - PK of 1:1 subtype',
 blockchain_network STRING NOT NULL COMMENT 'ETHEREUM, BITCOIN, SOLANA, POLYGON, AVALANCHE, CARDANO, NEAR, APTOS, ARBITRUM, OPTIMISM, BASE',
 token_standard STRING COMMENT 'ERC20, ERC721, ERC1155, SPL, BEP20, TRC20, NATIVE',
 contract_address STRING COMMENT 'Smart contract address on-chain (e.g., 0x-prefixed 40-char for EVM)',
 consensus_mechanism STRING COMMENT 'PROOF_OF_STAKE, PROOF_OF_WORK, DELEGATED_POS, HYBRID, BYZANTINE_FAULT_TOLERANT',
 total_supply DECIMAL(38,18) COMMENT 'Maximum token supply (null = uncapped)',
 circulating_supply DECIMAL(38,18) COMMENT 'Current circulating supply',
 security_classification STRING COMMENT 'SEC classification: SECURITY, COMMODITY, UTILITY, MIXED, UNDETERMINED; drives Howey / Reves analysis',
 decimal_precision INT COMMENT 'Token decimals (18 for ETH, 8 for BTC, 6 for USDC on some chains)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Digital asset attributes (inheritance subtype) - unchanged per ; retained for tokens, crypto, NFTs'
PARTITIONED BY (blockchain_network)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Digital asset dimension (tokens, crypto, NFTs)',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Inheritance FK: CONSTRAINT fk_da_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- Z-ORDER BY (blockchain_network, contract_address)

-- ============================================================================
-- END OF FILE - 5 CREATE TABLE statements
-- Inheritance preserved: all 4 subtypes have instrument_id NOT NULL with FK
-- ============================================================================
-- ============================================================================
-- File: 02b_instrument_derivatives_delta.sql
-- Purpose: Enterprise Instrument Model - Derivative + Structured (4 NEW entities, Delta Lake)
-- Net New: derivative_contract, structured_product, instrument_leg, instrument_underlying
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 4: derivative_contract (NEW)
-- OTC derivative master terms (not exchange-listed)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS derivative_contract (
 derivative_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - 1:1 OTC derivative subtype',
 contract_type STRING NOT NULL COMMENT 'OTC derivative type: SWAP, FORWARD, SWAPTION, CDS, TRS, IRS, OIS, CCS, FRA, COMMODITY_FORWARD, FX_FORWARD, VARIANCE_SWAP',
 contract_subtype STRING COMMENT 'Further classification: RECEIVER_SWAP, PAYER_SWAP, SINGLE_NAME_CDS, INDEX_CDS, STANDARDIZED_CDS, BESPOKE_CDS',
 trade_date DATE NOT NULL COMMENT 'Trade execution date (when contract was entered into)',
 effective_date DATE NOT NULL COMMENT 'Effective date (when legs start accruing)',
 termination_date DATE COMMENT 'Termination / maturity date (null for open repo / perpetual)',
 notional_amount DECIMAL(28,6) NOT NULL COMMENT 'Notional principal amount (drives payment calc; not a cash exchange amount)',
 notional_currency STRING NOT NULL COMMENT 'ISO 4217 currency of notional_amount',
 day_count STRING COMMENT 'ISDA day count convention (FK to ref_day_count): ACT_360, ACT_365_FIXED, 30_360, ACT_ACT_ISDA',
 payment_frequency STRING COMMENT 'Fixed leg payment cadence: ANNUAL, SEMI_ANNUAL, QUARTERLY, MONTHLY, AT_MATURITY',
 underlying_instrument_id STRING COMMENT 'FK to instrument.instrument_id - underlying (self-reference via instrument); null for rates products, populated for equity/credit/commodity derivatives',
 fixed_rate DECIMAL(12,8) COMMENT 'Fixed leg rate (e.g., 0.04500000 for 4.5%); null for float-float swaps',
 floating_index STRING COMMENT 'Floating leg reference (SOFR, ESTR, SONIA, TONA, EURIBOR, CDOR)',
 spread DECIMAL(10,6) COMMENT 'Spread over floating index (e.g., 0.002500 for +25 bps)',
 clearing_venue STRING COMMENT 'CCP if centrally cleared (LCH, CME, ICE_CLEAR, JSCC, EUREX); null for bilateral',
 isda_master_agreement_id STRING COMMENT 'FK to agreement.agreement_id for governing ISDA Master; enforces netting set membership',
 effective_start_date DATE NOT NULL COMMENT 'SCD2 effective start',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 effective end',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'OTC derivative master terms - swaps, forwards, CDS, TRS; governed by ISDA Master; supports SA-CCR capital, EMIR/CFTC trade reporting, and SEF/MTF routing decisions'
PARTITIONED BY (contract_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'OTC derivative contract master terms (ISDA taxonomy)',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Inheritance FK: CONSTRAINT fk_deriv_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- Self-reference FK: CONSTRAINT fk_deriv_underlying FOREIGN KEY (underlying_instrument_id) REFERENCES instrument(instrument_id)
-- Agreement FK: CONSTRAINT fk_deriv_isda FOREIGN KEY (isda_master_agreement_id) REFERENCES agreement(agreement_id)
-- Z-ORDER BY (instrument_id, contract_type, trade_date)

-- ----------------------------------------------------------------------------
-- Entity 2 of 4: structured_product (NEW)
-- Multi-component structured notes, CLNs, CDOs
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS structured_product (
 structured_product_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - 1:1 subtype',
 product_structure STRING NOT NULL COMMENT 'Structure type: PRINCIPAL_PROTECTED, REVERSE_CONVERTIBLE, CLN (Credit-Linked Note), CDO, CLO, AUTOCALLABLE, ELN (Equity-Linked Note), RANGE_ACCRUAL, YIELD_ENHANCEMENT, CAPITAL_PROTECTED',
 issue_price DECIMAL(18,8) COMMENT 'Initial issue price per unit',
 issue_date DATE COMMENT 'Product issue date',
 issuer_party_id STRING NOT NULL COMMENT 'FK to party.party_id - issuing entity',
 arranger_party_id STRING COMMENT 'FK to party.party_id - arranger / structurer (may differ from issuer)',
 payoff_formula STRING COMMENT 'Plain-text or formal (e.g., MathML) description of payoff; critical for pricing reproducibility',
 principal_protection_pct DECIMAL(5,2) COMMENT 'Percentage of principal protected at maturity (0.00 to 100.00)',
 barrier_level DECIMAL(18,8) COMMENT 'Barrier level for knock-in/knock-out features',
 coupon_formula STRING COMMENT 'Coupon formula for structured notes (e.g., max(0, ref_return - strike))',
 strike_level DECIMAL(18,8) COMMENT 'Strike for embedded option',
 observation_frequency STRING COMMENT 'Frequency of observation for autocallables: DAILY, WEEKLY, MONTHLY, QUARTERLY, ANNUAL',
 effective_start_date DATE NOT NULL COMMENT 'SCD2 effective start',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 effective end',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Structured products - principal-protected, reverse convertible, CLN, CDO, autocallable; each links to multiple underlyings via instrument_underlying'
PARTITIONED BY (product_structure)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Structured product dimension with issuer and payoff metadata',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- FK: CONSTRAINT fk_sp_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- FK: CONSTRAINT fk_sp_issuer FOREIGN KEY (issuer_party_id) REFERENCES party(party_id)
-- Z-ORDER BY (instrument_id, issue_date)

-- ----------------------------------------------------------------------------
-- Entity 3 of 4: instrument_leg (NEW)
-- Individual legs of multi-leg instruments (IR swap pay/receive legs, spread legs)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instrument_leg (
 leg_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - parent multi-leg instrument',
 leg_number INT NOT NULL COMMENT 'Sequential leg number within parent instrument (1, 2, 3,...)',
 leg_type STRING NOT NULL COMMENT 'Leg role: PAY (outgoing cashflow leg), RECEIVE (incoming cashflow leg), BUY, SELL',
 notional_amount DECIMAL(28,6) COMMENT 'Leg-specific notional (may differ across legs, e.g., amortizing swap)',
 rate_type STRING NOT NULL COMMENT 'Interest rate nature: FIXED, FLOATING, INFLATION_LINKED, ZERO_COUPON, EQUITY_LINKED',
 fixed_rate DECIMAL(12,8) COMMENT 'Fixed rate for FIXED legs (e.g., 0.04500000 for 4.5%)',
 floating_index STRING COMMENT 'Floating rate reference: SOFR, ESTR, SONIA, TONA, EURIBOR (FK-enforceable to ref_benchmark_index)',
 spread DECIMAL(10,6) COMMENT 'Spread over floating index in decimal (0.0025 = +25 bps)',
 currency STRING NOT NULL COMMENT 'ISO 4217 leg currency (may differ across legs for cross-currency swaps)',
 day_count STRING COMMENT 'ISDA day count for this leg (can differ per leg)',
 payment_frequency STRING COMMENT 'Leg payment cadence: ANNUAL, SEMI_ANNUAL, QUARTERLY, MONTHLY',
 side STRING COMMENT 'BUY, SELL - for spread/option legs (option combos)',
 ratio DECIMAL(10,6) COMMENT 'Leg ratio for ratio spreads (e.g., 2 for a 1-by-2 call spread)',
 effective_start_date DATE NOT NULL COMMENT 'SCD2 effective start',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 effective end',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Individual legs of multi-leg instruments - swap pay/receive legs, option spread legs, futures spreads; drives leg-level cashflow projection and leg-level risk decomposition'
PARTITIONED BY (leg_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Instrument leg detail for multi-leg products',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- FK: CONSTRAINT fk_leg_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- Z-ORDER BY (instrument_id, leg_number)

-- ----------------------------------------------------------------------------
-- Entity 4 of 4: instrument_underlying (NEW)
-- Links derivatives / structured products to their underlyings (self-ref via instrument)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instrument_underlying (
 underlying_linkage_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - derivative / structured product (parent)',
 underlying_instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - underlying (self-reference via instrument)',
 underlying_type STRING NOT NULL COMMENT 'Relationship type: SINGLE (single-name), BASKET (weighted basket of components), INDEX (indexed to published index), CORRELATION, WORST_OF, BEST_OF',
 weight DECIMAL(12,8) COMMENT 'Component weight in basket (0.00000000 to 1.00000000); sum across basket should = 1',
 reference_price DECIMAL(18,8) COMMENT 'Reference / initial price used for strike calc or barrier assessment',
 reference_date DATE COMMENT 'Date reference_price was fixed (strike date or inception)',
 observation_source STRING COMMENT 'Source for observed prices: BLOOMBERG, REFINITIV, EXCHANGE_CLOSE, OFFICIAL_FIXING',
 effective_start_date DATE NOT NULL COMMENT 'SCD2 effective start',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 effective end',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Links derivatives and structured products to their underlyings with weight and reference price; supports SINGLE / BASKET / INDEX and WORST_OF / BEST_OF relationships via self-reference to instrument'
PARTITIONED BY (underlying_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Instrument underlying linkage (basket / index / single-name)',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Self-reference FKs to instrument:
-- CONSTRAINT fk_under_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- CONSTRAINT fk_under_underlying FOREIGN KEY (underlying_instrument_id) REFERENCES instrument(instrument_id)
-- Z-ORDER BY (instrument_id, underlying_instrument_id)

-- ============================================================================
-- END OF FILE - 4 CREATE TABLE statements
-- Verification: derivative_contract has underlying_instrument_id (self-ref) ✓
-- Verification: instrument_leg has instrument_id FK ✓
-- Verification: instrument_underlying self-refs via instrument_id + underlying_instrument_id ✓
-- ============================================================================
-- ============================================================================
-- File: 02c_instrument_classification_delta.sql
-- Purpose: Enterprise Instrument Model - Identification + Classification (5 entities, Delta Lake)
-- instrument_listing, corporate_action_linkage - all enhanced)
-- Net New: instrument_risk_classification (FRTB/SA-CCR/CRR risk bucketing)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 5: instrument_identifier (enriched) - ENHANCED
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instrument_identifier (
 identifier_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 id_type STRING NOT NULL COMMENT 'Identifier scheme: CUSIP (ISO 6166 NA), ISIN (ISO 6166 global), SEDOL, FIGI (OpenFIGI), RIC (Refinitiv), OCC_SYMBOL, TICKER, BLOOMBERG_ID, CIK, VALOR, WKN, COMMON_CODE, SWIFT_ISIN, WPK, QUIK',
 id_value STRING NOT NULL COMMENT 'Identifier value (e.g., US0378331005 for AAPL ISIN)',
 id_source STRING COMMENT 'Data source / vendor: S&P, BLOOMBERG, REFINITIV, OCC, ANNA, OPENFIGI, ISO',
 is_primary BOOLEAN DEFAULT false COMMENT 'Primary identifier flag for this id_type within the instrument',
 identifier_status STRING COMMENT 'NEW - Identifier lifecycle status: ACTIVE (current/valid), SUPERSEDED (replaced by a newer one), DELETED (removed/invalid); drives point-in-time cross-reference accuracy',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Instrument identifiers (CUSIP/ISIN/SEDOL/FIGI/RIC/OCC) with identifier_status for lifecycle tracking (ACTIVE/SUPERSEDED/DELETED); supports point-in-time cross-reference and CAT identifier lineage'
PARTITIONED BY (id_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Instrument identifier mapping with status lifecycle',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (instrument_id, id_type)
-- LIQUID CLUSTERING BY (id_type, identifier_status)

-- ----------------------------------------------------------------------------
-- Entity 2 of 5: instrument_classification (enriched) - ENHANCED
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instrument_classification (
 classification_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 classification_scheme STRING NOT NULL COMMENT 'Scheme: ISDA_PRODUCT, CFI_ISO_10962, GICS, SIC, NAICS, BICS, ICB, FIGI_CLASSIFICATION',
 asset_class STRING NOT NULL COMMENT 'Top-level asset class: EQUITY, CREDIT, RATES, FX, COMMODITY, DIGITAL_ASSET, ALTERNATIVE',
 product_type STRING COMMENT 'ISDA product type (e.g., COMMON_STOCK, CORPORATE_BOND, VANILLA_OPTION, EQUITY_OPTION, INTEREST_RATE_SWAP, CDS_SINGLE_NAME)',
 product_subtype STRING COMMENT 'ISDA product subtype (e.g., LARGE_CAP, INVESTMENT_GRADE, WEEKLY_OPTION)',
 cfi_code STRING COMMENT 'NEW - ISO 10962 Classification of Financial Instruments 6-character code (e.g., ESVUFR = Equity Shares Voting Free Registered); FK to ref_cfi_category (first char) in ',
 fisn STRING COMMENT 'NEW - ISO 18774 Financial Instrument Short Name (35-char abbreviation, e.g., "APPLE/COMM STK"); supplements ISIN for instrument identification',
 sector STRING COMMENT 'GICS / SIC sector (e.g., 45 Information Technology)',
 industry_group STRING COMMENT 'GICS / ICB industry group (e.g., 4510 Software & Services)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Instrument classifications with ISO 10962 cfi_code and ISO 18774 fisn; supports ISDA / CFI / GICS taxonomy cross-walks; cfi_code first character FK-enforceable against ref_cfi_category'
PARTITIONED BY (asset_class)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Instrument classification (ISDA FpML, CFI ISO 10962, FISN ISO 18774)',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (instrument_id, classification_scheme)
-- LIQUID CLUSTERING BY (asset_class, cfi_code)

-- ----------------------------------------------------------------------------
-- Entity 3 of 5: instrument_listing (enriched) - ENHANCED
-- primary_listing_flag, listing_date (already present), delisting_date (already present)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instrument_listing (
 listing_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 venue_id STRING NOT NULL COMMENT 'FK to venue.venue_id',
 listing_type STRING NOT NULL COMMENT 'PRIMARY, SECONDARY, UTP (Unlisted Trading Privileges), DUAL_LISTED, CROSS_LISTED, MULTI_LISTED',
 primary_listing_flag BOOLEAN DEFAULT false COMMENT 'NEW - TRUE for the single primary listing of the instrument; exactly one TRUE expected per instrument (enforced by DLT expectation)',
 listing_date DATE COMMENT 'Date listed on venue',
 delisting_date DATE COMMENT 'Date delisted (null if active)',
 trading_currency STRING NOT NULL DEFAULT 'USD' COMMENT 'ISO 4217 trading currency on this venue',
 lot_size INT DEFAULT 1 COMMENT 'Round lot size (shares for equities, contracts for options)',
 tick_size DECIMAL(10,8) COMMENT 'Minimum price increment (e.g., 0.01 for USD cents)',
 trading_hours_profile STRING COMMENT 'REGULAR, EXTENDED, GLOBAL_24H, AUCTION, RFQ, PRE_MARKET_ONLY, CONTINUOUS',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Instrument listing on venues with primary_listing_flag; drives consolidated tape attribution and primary-listing exchange logic (e.g., consolidating opening/closing crosses)'
PARTITIONED BY (listing_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Instrument listing relationships with primary flag',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (instrument_id, venue_id)
-- LIQUID CLUSTERING BY (listing_type, primary_listing_flag)

-- ----------------------------------------------------------------------------
-- Entity 4 of 5: corporate_action_linkage (enriched) - ENHANCED
-- ex_date (present), record_date (present), payment_date, adjustment_factor (present)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS corporate_action_linkage (
 action_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 action_type STRING NOT NULL COMMENT 'Action: DIVIDEND, STOCK_SPLIT, REVERSE_SPLIT, MERGER, ACQUISITION, SPINOFF, RIGHTS_ISSUE, TENDER_OFFER, NAME_CHANGE, SYMBOL_CHANGE, DELISTING, BANKRUPTCY, RECAPITALIZATION, EXCHANGE_OFFER, RETURN_OF_CAPITAL, CASH_DIVIDEND, STOCK_DIVIDEND',
 ex_date DATE COMMENT 'Ex-dividend / ex-action date (cutoff: buyers on or after no longer entitled)',
 record_date DATE COMMENT 'Record date (who is eligible as shareholder)',
 payment_date DATE COMMENT 'NEW - Pay date (when cash/stock is distributed); distinct from effective_date which tracks SCD2',
 effective_date DATE COMMENT 'Corporate-action effective date (when market price adjusts)',
 adjustment_factor DECIMAL(18,10) COMMENT 'Price / quantity adjustment factor (e.g., 0.5 for 2:1 split, 0.9524 for 5% cash div on 100-day high)',
 announcement_date DATE COMMENT 'Date the action was publicly announced',
 description STRING COMMENT 'Action description (e.g., 2:1 stock split, $0.25 quarterly dividend)',
 new_instrument_id STRING COMMENT 'FK to instrument.instrument_id - resulting instrument for splits/mergers/spinoffs (self-ref via instrument)',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Corporate action linkage (dividends, splits, mergers, spinoffs) - enriched with explicit payment_date; drives position adjustments and historical price back-propagation'
PARTITIONED BY (action_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Corporate action linkage with ex/record/payment dates',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- Z-ORDER BY (instrument_id, ex_date, action_type)

-- ----------------------------------------------------------------------------
-- Entity 5 of 5: instrument_risk_classification (NEW)
-- FRTB / SA-CCR / CRR risk bucket classification
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instrument_risk_classification (
 risk_classification_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 risk_framework STRING NOT NULL COMMENT 'Regulatory framework: FRTB (Fundamental Review of the Trading Book - BCBS 352), SA_CCR (Standardised Approach for Counterparty Credit Risk - BCBS 279), CRR (EU Capital Requirements Regulation). CHECK (risk_framework IN (''FRTB'', ''SA_CCR'', ''CRR''))',
 risk_class STRING NOT NULL COMMENT 'Risk class within framework: GIRR (General Interest Rate Risk), CSR (Credit Spread Risk - Non-securitization), CSRS (CSR - Securitization), CSRC (CSR - Correlation Trading), EQUITY, COMMODITY, FX - for FRTB; INTEREST_RATE, EQUITY, CREDIT, FX, COMMODITY - for SA-CCR',
 risk_bucket STRING COMMENT 'Granular bucket within risk_class (e.g., FRTB GIRR bucket 1-10 by currency; SA-CCR equity bucket by market cap and sector)',
 risk_weight DECIMAL(9,6) COMMENT 'Applicable risk weight (decimal; e.g., 0.015000 for 1.5%)',
 correlation_parameter DECIMAL(9,6) COMMENT 'Intra-bucket / cross-bucket correlation (for FRTB-SA aggregation formulas)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Instrument risk classification for Basel FRTB / SA-CCR / CRR capital calculation; one row per (instrument, framework, effective period); drives RWA aggregation and capital floor calc'
PARTITIONED BY (risk_framework)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'FRTB / SA-CCR / CRR risk classification',
 'compression.codec' = 'zstd',
 'subject_area' = 'instrument',
 'source_lineage' = 'pre-trade'
);

-- CHECK: risk_framework restricted to FRTB / SA_CCR / CRR (enforced inline in comment; full CHECK DDL in)
-- FK: CONSTRAINT fk_risk_instrument FOREIGN KEY (instrument_id) REFERENCES instrument(instrument_id)
-- Z-ORDER BY (instrument_id, risk_framework, effective_date)

-- ============================================================================
-- END OF FILE - 5 CREATE TABLE statements
-- Verification: instrument_classification includes cfi_code ✓
-- Verification: instrument_risk_classification has risk_framework FRTB/SA_CCR/CRR ✓
-- ============================================================================
-- @@@ End: 02_instrument_model_delta.sql

-- @@@ Begin: 03_venue_model_delta.sql
-- ============================================================================
-- File: 03_venue_model_delta.sql
-- Purpose: Enterprise Venue Model (4 entities, Delta Lake)
-- Net New: venue_trading_session, venue_connectivity
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 4: venue (enriched) - ENHANCED
-- venue_category, mic_operating, mic_segment, country, timezone
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS venue (
 venue_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 operator_party_id STRING COMMENT 'FK to party.party_id - venue operator (e.g., Intercontinental Exchange for XNYS)',
 mic_code STRING NOT NULL COMMENT 'ISO 10383 Market Identifier Code (FK to ref_mic): e.g., XNYS, XNAS, EDGX, BATS',
 mic_operating STRING COMMENT 'NEW - Operating MIC (parent venue); supersedes operating_mic field; e.g., XNYS is operating MIC for ARCX',
 mic_segment STRING COMMENT 'NEW - Segment MIC (sub-venue segment within an operating MIC)',
 venue_name STRING NOT NULL COMMENT 'Full venue name (e.g., New York Stock Exchange, NASDAQ Stock Market, Cboe EDGX)',
 venue_type STRING NOT NULL COMMENT 'DEPRECATED - retained for source compat; prefer venue_category. Values: EXCHANGE, ATS, DARK_POOL, SDP, ECN, OTC_MARKET, SYSTEMATIC_INTERNALIZER',
 venue_category STRING COMMENT 'NEW - Enterprise categorization: EXCHANGE, ATS, DARK_POOL, SI (Systematic Internalizer), OTC, CCP (Central Counterparty), CSD (Central Securities Depository), SEF, MTF, OTF',
 market_category STRING COMMENT 'Asset class category: NMS (equities), OTC, OPTIONS, FIXED_INCOME, DERIVATIVES, DIGITAL_ASSET, FX',
 country STRING COMMENT 'NEW - ISO 3166-1 alpha-2 country of venue; drives regulator assignment and reporting regime',
 timezone STRING COMMENT 'NEW - IANA timezone for venue-local timestamps (e.g., America/New_York, Europe/London, Asia/Tokyo, Asia/Hong_Kong)',
 regulatory_status STRING COMMENT 'SRO, ATS_REGISTERED, EXEMPT, FOREIGN_RECOGNIZED, FINES_REGULATED',
 ats_form_type STRING COMMENT 'For ATSs: ATS-N (NMS stock), ATS-C (options), ATS-R',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 cat_exchange_id STRING COMMENT 'The identifier CAT uses for this exchange or facility as a route destination or sender (CAT IM Appendix G, destination and senderIMID); a MIC is not that identifier',
 cat_market_center_id STRING COMMENT 'The CAT marketCenterID code of this exchange or trade reporting facility (CAT IM Appendix G)',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Trading venues - exchanges, ATS, dark pools, SIs, OTC markets, CCPs, CSDs - enriched with venue_category taxonomy, operating/segment MICs, country, and IANA timezone'
PARTITIONED BY (venue_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Venue dimension with MIC hierarchy and category taxonomy',
 'compression.codec' = 'zstd',
 'subject_area' = 'venue',
 'source_lineage' = ' Expanded Venue Model'
);

-- Z-ORDER BY (mic_code, venue_category)
-- LIQUID CLUSTERING BY (country, venue_category)

-- ----------------------------------------------------------------------------
-- Entity 2 of 4: venue_asset_class - UNCHANGED PER 
-- Retained from source DDL
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS venue_asset_class (
 venue_id STRING NOT NULL COMMENT 'FK to venue.venue_id',
 asset_class STRING NOT NULL COMMENT 'Asset class supported: EQUITY, OPTION, FIXED_INCOME, FX, COMMODITY, DIGITAL_ASSET, DERIVATIVE',
 trading_protocol STRING COMMENT 'Trading mechanism: CONTINUOUS, AUCTION, RFQ, HYBRID, PERIODIC_AUCTION, DARK_MID, PRICE_IMPROVEMENT',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Venue asset class support matrix - which asset classes trade on which venue and via what protocol (retained unchanged per). Primary key: (venue_id, asset_class, effective_date)'
PARTITIONED BY (asset_class)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Asset classes traded on each venue',
 'compression.codec' = 'zstd',
 'subject_area' = 'venue',
 'source_lineage' = ' Expanded Venue Model (retained)'
);

-- Z-ORDER BY (venue_id, asset_class)

-- ----------------------------------------------------------------------------
-- Entity 3 of 4: venue_trading_session (NEW)
-- Trading hours and session schedules per venue
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS venue_trading_session (
 session_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 venue_id STRING NOT NULL COMMENT 'FK to venue.venue_id',
 session_type STRING NOT NULL COMMENT 'Session phase: PRE_MARKET, OPENING_AUCTION, CONTINUOUS, MIDDAY_AUCTION, CLOSING_AUCTION, AFTER_HOURS, EXTENDED_HOURS, OVERNIGHT',
 open_time STRING NOT NULL COMMENT 'Session open in HH:MM:SS format (venue-local)',
 close_time STRING NOT NULL COMMENT 'Session close in HH:MM:SS format (venue-local)',
 timezone STRING NOT NULL COMMENT 'IANA timezone of open_time/close_time (e.g., America/New_York)',
 day_of_week STRING COMMENT 'Day mask: MON, TUE, WED, THU, FRI, SAT, SUN, or WEEKDAY, WEEKEND, ALL; drives weekday/weekend session schedules',
 applies_from DATE COMMENT 'Session schedule applies from date (for schedule changes)',
 applies_to DATE COMMENT 'Session schedule applies to date (null = indefinite)',
 holiday_schedule_id STRING COMMENT 'FK to holiday calendar identifier (for holiday closures / early closes)',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Trading session schedules per venue - PRE_MARKET / CONTINUOUS / AUCTION / CLOSING / AFTER_HOURS; drives timestamp validation and session attribution for regulatory reporting'
PARTITIONED BY (session_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Trading hours and session schedules per venue',
 'compression.codec' = 'zstd',
 'subject_area' = 'venue',
 'source_lineage' = ' Expanded Venue Model'
);

-- Z-ORDER BY (venue_id, session_type)

-- ----------------------------------------------------------------------------
-- Entity 4 of 4: venue_connectivity (NEW)
-- Firm's connectivity to each venue (DMA, SOR, FIX sessions)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS venue_connectivity (
 connectivity_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 venue_id STRING NOT NULL COMMENT 'FK to venue.venue_id',
 party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - firm or trading entity with the connection',
 connection_type STRING NOT NULL COMMENT 'Wire / protocol: FIX (4.2/4.4/5.0 SP2), BINARY (ITCH/OUCH/OEF), REST_API, WEBSOCKET, PROPRIETARY, CME_MDP, SOUPBINTCP',
 connection_purpose STRING COMMENT 'Purpose: MARKET_DATA, ORDER_ENTRY, DROP_COPY, CLEARING_REPORT, ALLOCATIONS',
 fix_sender_comp_id STRING COMMENT 'FIX tag 49 - SenderCompID for outgoing (firm''s FIX session identifier)',
 fix_target_comp_id STRING COMMENT 'FIX tag 56 - TargetCompID for incoming (venue''s FIX session identifier)',
 fix_version STRING COMMENT 'FIX protocol version (FIX.4.2, FIX.4.4, FIXT.1.1/FIX.5.0SP2)',
 primary_ip STRING COMMENT 'Primary connection IP (infrastructure attribute)',
 backup_ip STRING COMMENT 'Backup IP for failover',
 connection_status STRING NOT NULL COMMENT 'Status: ACTIVE, SUSPENDED, PROVISIONING, DECOMMISSIONED',
 latency_target_ms DECIMAL(10,3) COMMENT 'Target round-trip latency in milliseconds (for low-latency gating)',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Firm-to-venue connectivity matrix - FIX sessions, binary protocols, REST/WebSocket; captures SenderCompID/TargetCompID for session-to-venue reconciliation and latency targets'
PARTITIONED BY (connection_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Firm-to-venue connectivity matrix with FIX session IDs and latency targets',
 'compression.codec' = 'zstd',
 'subject_area' = 'venue',
 'source_lineage' = ' Expanded Venue Model'
);

-- Z-ORDER BY (venue_id, party_role_id, connection_status)

-- ============================================================================
-- END OF FILE - 4 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 03_venue_model_delta.sql

-- @@@ Begin: 04_agreement_model_delta.sql
-- ============================================================================
-- File: 04_agreement_model_delta.sql
-- Purpose: Enterprise Agreement Model (9 entities, Delta Lake)
-- Source: cat-refactor-skill/references/agreement-model.md
-- Scope: ISDA Master, CSA, GMRA, GMSLA, Prime Brokerage legal framework
-- Net New: agreement_schedule, collateral_haircut, repo_transaction, securities_loan
-- Notes: VARCHAR(n) -> STRING; BIGINT IDs normalized to STRING (UUID v4) to
-- preserve FK type integrity with party_role (party model) and
-- instrument (instrument model). Audit columns standardized to
-- _created_at / _updated_at GENERATED ALWAYS AS.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 9: agreement (ENHANCED: 5 -> 18+ cols)
-- Master legal agreement - ISDA Master, CSA, GMRA, GMSLA, PB, Clearing, etc.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agreement (
 agreement_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 agreement_type STRING NOT NULL COMMENT 'ISDA_MASTER, CSA, GMRA, GMSLA, PRIME_BROKERAGE, CLIENT_AGREEMENT, GIVE_UP, CLEARING_AGREEMENT, NDA, MCA',
 agreement_subtype STRING COMMENT 'Version/variant: ISDA_2002, ISDA_1992, GMRA_2011, GMRA_2000, GMSLA_2010, GMSLA_2000',

 -- Parties
 party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - our side of the agreement',
 counterparty_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - counterparty side',

 -- Agreement terms
 governing_law STRING NOT NULL COMMENT 'Governing law jurisdiction: ENGLISH_LAW, NEW_YORK_LAW, GERMAN_LAW, JAPANESE_LAW, SWISS_LAW',
 agreement_date DATE NOT NULL COMMENT 'Date agreement was signed',
 effective_date DATE NOT NULL COMMENT 'Date agreement becomes effective',
 termination_date DATE COMMENT 'Agreement termination date (NULL = evergreen)',
 agreement_status STRING NOT NULL COMMENT 'DRAFT, NEGOTIATING, ACTIVE, SUSPENDED, TERMINATED, EXPIRED',

 -- Legal references
 agreement_reference STRING NOT NULL COMMENT 'Internal agreement reference number (serves as business key for Data Vault hub)',
 external_reference STRING COMMENT 'Counterparty agreement reference (if different)',
 amendment_count INT NOT NULL DEFAULT 0 COMMENT 'Number of amendments executed',
 last_amendment_date DATE COMMENT 'Date of most recent amendment',

 -- Cross-default and termination
 cross_default_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if cross-default clause applies across agreements with this counterparty',
 cross_default_threshold DECIMAL(18,2) COMMENT 'Threshold amount for cross-default trigger',
 automatic_early_termination BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if AET clause is elected (common in ISDA)',

 -- Netting
 close_out_netting_flag BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'TRUE if close-out netting applies (standard in ISDA/GMRA/GMSLA)',
 payment_netting_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if payment netting is elected',

 -- Operational
 primary_contact_id STRING COMMENT 'FK to party_contact.contact_id - primary legal/ops contact',
 document_repository_ref STRING COMMENT 'Link to document management system (e.g., Openlink, Bloomberg TOMS)',

 -- SCD Type 2 audit
 effective_start_date DATE NOT NULL COMMENT 'SCD2 effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date (9999-12-31 = current record)',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Master legal agreements governing trading relationships - ISDA, CSA, GMRA, GMSLA, PB, clearing agreements; enhanced from 5 -> 18+ attributes with netting, cross-default, and SCD2'
PARTITIONED BY (agreement_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Master legal agreements - ISDA/CSA/GMRA/GMSLA/PB framework',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = ' + references/agreement-model.md section agreement'
);

-- Z-ORDER BY (agreement_reference, counterparty_role_id, agreement_status)

-- ----------------------------------------------------------------------------
-- Entity 2 of 9: agreement_schedule (NEW)
-- ISDA Schedule / GMRA Annex I / GMSLA Schedule elections & terms
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agreement_schedule (
 schedule_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 agreement_id STRING NOT NULL COMMENT 'FK to agreement.agreement_id',
 schedule_section STRING NOT NULL COMMENT 'Section reference: PART_1, PART_2, PART_3, PART_4, PART_5, ANNEX_I, ANNEX_II',
 election_name STRING NOT NULL COMMENT 'Election: SPECIFIED_ENTITY, THRESHOLD_AMOUNT, CALCULATION_AGENT, BASE_CURRENCY, TERMINATION_CURRENCY, SET_OFF, AUTO_EARLY_TERM, BUY_SELL_BACK_ELECTION, NET_MARGIN, MANUFACTURED_PAYMENTS, VOTING_RIGHTS, AGENCY_PROVISIONS',
 election_value STRING NOT NULL COMMENT 'Value of the election (free-text; reference catalog in governance layer)',
 applies_to_party STRING NOT NULL COMMENT 'PARTY_A, PARTY_B, BOTH',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Elections and terms from agreement schedules (ISDA Schedule, GMRA Annex I, GMSLA Schedule); captures bespoke contractual elections per counterparty'
PARTITIONED BY (schedule_section)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Schedule elections - ISDA/GMRA/GMSLA bespoke terms',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section agreement_schedule'
);

-- Z-ORDER BY (agreement_id, election_name)

-- ----------------------------------------------------------------------------
-- Entity 3 of 9: agreement_netting_set (ENHANCED)
-- Netting sets for SA-CCR capital calculation
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agreement_netting_set (
 netting_set_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 agreement_id STRING NOT NULL COMMENT 'FK to agreement.agreement_id',
 netting_set_type STRING NOT NULL COMMENT 'PAYMENT, CLOSE_OUT, MARGIN',
 netting_set_name STRING NOT NULL COMMENT 'Descriptive name for the netting set',
 eligible_product_types STRING NOT NULL COMMENT 'Comma-separated product types: IRS,CDS,FX_FORWARD,REPO,SEC_LOAN,OPTION,TRS,EQUITY_DERIV',
 eligible_currencies STRING COMMENT 'Currencies eligible for netting (NULL = all; comma-separated ISO 4217)',
 netting_frequency STRING COMMENT 'DAILY, WEEKLY, MONTHLY, AT_MATURITY',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Netting sets under agreements - critical for SA-CCR capital calculation (Basel III/IV) and close-out netting'
PARTITIONED BY (netting_set_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Netting sets - SA-CCR regulatory capital inputs',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section agreement_netting_set'
);

-- Z-ORDER BY (agreement_id, netting_set_type)

-- ----------------------------------------------------------------------------
-- Entity 4 of 9: collateral_agreement (ENHANCED: 8 -> 25+ cols)
-- CSA under ISDA / GMRA margin / GMSLA collateral / CCP margin
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS collateral_agreement (
 collateral_agreement_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 agreement_id STRING NOT NULL COMMENT 'FK to agreement.agreement_id - parent ISDA / GMRA / GMSLA / PB',
 collateral_type STRING NOT NULL COMMENT 'CSA, VM_CSA, IM_CSA, GMRA_MARGIN, GMSLA_COLLATERAL, CCP_MARGIN',

 -- Thresholds (applicable to CSA and GMRA)
 threshold_amount_party_a DECIMAL(18,2) COMMENT 'Unsecured threshold for Party A before margin call triggered',
 threshold_amount_party_b DECIMAL(18,2) COMMENT 'Unsecured threshold for Party B',
 minimum_transfer_amount DECIMAL(18,2) COMMENT 'Minimum margin transfer (MTA) - reduces operational overhead',
 rounding_amount DECIMAL(18,2) COMMENT 'Rounding increment for margin calls',
 rounding_method STRING COMMENT 'UP, DOWN, NEAREST',

 -- Independent Amount (IA) / Initial Margin
 independent_amount_party_a DECIMAL(18,2) COMMENT 'Party A independent amount (effectively initial margin)',
 independent_amount_party_b DECIMAL(18,2) COMMENT 'Party B independent amount',

 -- Eligible collateral
 eligible_collateral_types STRING NOT NULL COMMENT 'CASH, GOV_BONDS, CORP_BONDS, EQUITIES, LETTERS_OF_CREDIT, GOLD (comma-separated)',
 eligible_currencies STRING NOT NULL COMMENT 'Eligible currencies for cash collateral (comma-separated ISO 4217)',

 -- Haircuts
 haircut_schedule_ref STRING COMMENT 'Reference to haircut schedule (external or FK to collateral_haircut)',

 -- Valuation
 valuation_frequency STRING NOT NULL COMMENT 'DAILY, WEEKLY, MONTHLY, INTRADAY',
 valuation_time STRING COMMENT 'Time of day for valuation (e.g., 16:00 NY)',
 valuation_agent STRING NOT NULL COMMENT 'PARTY_A, PARTY_B, SHARED, CCP',

 -- Dispute resolution
 dispute_resolution_method STRING NOT NULL COMMENT 'RECALCULATION, MARKET_QUOTATION, LOSS',
 dispute_resolution_period INT NOT NULL COMMENT 'Days to resolve dispute (typically 2-5 business days)',

 -- Rehypothecation / Right of use
 rehypothecation_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if receiving party can re-use pledged collateral (common in PB, not in bilateral CSA)',

 -- Substitution
 substitution_rights STRING NOT NULL DEFAULT 'NONE' COMMENT 'NONE, WITH_CONSENT, WITHOUT_CONSENT',

 -- Regulatory
 regulatory_im_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if subject to UMR (Uncleared Margin Rules) / BCBS-IOSCO Phase 6',

 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Collateral and margin terms - CSA, GMRA margin, GMSLA collateral, CCP margin; covers thresholds, IA, eligible collateral, rehypothecation, and UMR regulatory IM'
PARTITIONED BY (collateral_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Collateral agreement - CSA/GMRA margin/GMSLA collateral',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section collateral_agreement'
);

-- Z-ORDER BY (agreement_id, collateral_type)

-- ----------------------------------------------------------------------------
-- Entity 5 of 9: collateral_haircut (NEW)
-- Haircut schedule for eligible collateral types per agreement
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS collateral_haircut (
 haircut_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 collateral_agreement_id STRING NOT NULL COMMENT 'FK to collateral_agreement.collateral_agreement_id',
 collateral_category STRING NOT NULL COMMENT 'CASH, UST_LESS_1Y, UST_1_5Y, UST_5_10Y, UST_10Y_PLUS, AGENCY_MBS, CORP_IG, CORP_HY, EQUITY_DEVELOPED, EQUITY_EM, GOLD',
 currency STRING COMMENT 'ISO 4217 code - NULL means all currencies',
 haircut_percentage DECIMAL(8,4) NOT NULL COMMENT 'Haircut as decimal (e.g., 0.02 = 2%); market_value × (1 - haircut) = collateral value',
 fx_haircut_percentage DECIMAL(8,4) COMMENT 'Additional FX haircut if collateral currency differs from exposure currency',
 concentration_limit_pct DECIMAL(8,4) COMMENT 'Maximum % of total collateral pool from this category',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Haircut schedules for collateral categories - drives collateral valuation under CSA/GMRA/GMSLA; supports FX haircuts and concentration limits'
PARTITIONED BY (collateral_category)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Collateral haircut schedules',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section collateral_haircut'
);

-- Z-ORDER BY (collateral_agreement_id, collateral_category)

-- ----------------------------------------------------------------------------
-- Entity 6 of 9: margin_call (ENHANCED: 10 -> 22+ cols)
-- Daily margin call records - VM, IM, regulatory, intraday
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS margin_call (
 margin_call_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 collateral_agreement_id STRING NOT NULL COMMENT 'FK to collateral_agreement.collateral_agreement_id',

 -- Call details
 call_date DATE NOT NULL COMMENT 'Business date of margin call',
 call_type STRING NOT NULL COMMENT 'VARIATION, INITIAL, REGULATORY_IM, INTRADAY, RETURN',
 call_direction STRING NOT NULL COMMENT 'DELIVER (we owe) or RECEIVE (they owe)',

 -- Amounts
 exposure_amount DECIMAL(18,2) NOT NULL COMMENT 'Gross exposure before collateral',
 collateral_held DECIMAL(18,2) NOT NULL COMMENT 'Current collateral value held',
 threshold_amount DECIMAL(18,2) NOT NULL COMMENT 'Applicable threshold',
 call_amount DECIMAL(18,2) NOT NULL COMMENT 'Net margin call amount',
 call_currency STRING NOT NULL COMMENT 'ISO 4217 currency code',
 agreed_amount DECIMAL(18,2) COMMENT 'Amount agreed after dispute resolution (if different from call_amount)',

 -- Status and timeline
 call_status STRING NOT NULL COMMENT 'CALCULATED, ISSUED, AGREED, DISPUTED, PARTIALLY_SETTLED, SETTLED, CANCELLED',
 issued_timestamp TIMESTAMP COMMENT 'When margin call was issued to counterparty',
 response_deadline TIMESTAMP COMMENT 'Deadline for counterparty response',
 agreed_timestamp TIMESTAMP COMMENT 'When counterparty agreed to the call',
 settled_timestamp TIMESTAMP COMMENT 'When collateral was actually delivered/received',

 -- Collateral movement
 collateral_delivered_amount DECIMAL(18,2) COMMENT 'Actual collateral delivered',
 collateral_type_delivered STRING COMMENT 'What was delivered: CASH_USD, UST_10Y, EQUITY_INDEX, etc.',

 -- Dispute
 dispute_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if call was disputed',
 dispute_amount DECIMAL(18,2) COMMENT 'Amount in dispute',
 dispute_resolution_date DATE COMMENT 'Date dispute was resolved',

 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Daily margin call records - VM, IM, regulatory margin, intraday calls; covers ISDA/CSA, GMRA, GMSLA, and CCP margin lifecycle'
PARTITIONED BY (call_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Margin call lifecycle - VM/IM/regulatory/intraday',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section margin_call'
);

-- Z-ORDER BY (collateral_agreement_id, call_status)

-- ----------------------------------------------------------------------------
-- Entity 7 of 9: repo_transaction (NEW - GMRA-specific)
-- Classic repo, buy/sell back, open repo, term repo, tri-party
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS repo_transaction (
 repo_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 agreement_id STRING NOT NULL COMMENT 'FK to agreement.agreement_id (agreement_type = GMRA)',

 -- Transaction type
 repo_type STRING NOT NULL COMMENT 'CLASSIC_REPO, BUY_SELL_BACK, OPEN_REPO, TERM_REPO, TRI_PARTY',
 repo_direction STRING NOT NULL COMMENT 'REPO (we sell & agree to repurchase) or REVERSE (we buy & agree to resell)',

 -- Parties
 seller_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - seller (cash borrower)',
 buyer_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - buyer (cash lender)',

 -- Collateral (purchased securities)
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - purchased security',
 nominal_quantity DECIMAL(18,4) NOT NULL COMMENT 'Face/nominal amount of securities',
 purchase_price DECIMAL(18,6) NOT NULL COMMENT 'Purchase price (clean price)',
 purchase_date DATE NOT NULL COMMENT 'Settlement date of near leg (purchase)',
 repurchase_date DATE COMMENT 'Settlement date of far leg (repurchase); NULL for open repo',
 repurchase_price DECIMAL(18,6) COMMENT 'Repurchase price; NULL for open repo',

 -- Economics
 repo_rate DECIMAL(8,6) NOT NULL COMMENT 'Repo rate (annualized)',
 repo_interest DECIMAL(18,2) COMMENT 'Repo interest = purchase_price × repo_rate × term / day_count',
 day_count_convention STRING NOT NULL COMMENT 'ACT_360, ACT_365, 30_360',
 cash_currency STRING NOT NULL COMMENT 'ISO 4217 currency of cash leg',

 -- Margin
 initial_margin_pct DECIMAL(8,4) COMMENT 'Initial margin / haircut (e.g., 1.02 = 2% over-collateralization)',
 margin_maintenance_pct DECIMAL(8,4) COMMENT 'Maintenance margin level',

 -- Status
 repo_status STRING NOT NULL COMMENT 'OPEN, SETTLED_NEAR, SETTLED_FAR, ROLLED, TERMINATED_EARLY, DEFAULTED',

 -- Substitution
 substitution_allowed BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if seller can substitute collateral securities',

 -- Tri-party
 tri_party_agent_id STRING COMMENT 'FK to party.party_id - tri-party agent (BNY Mellon, JP Morgan, Euroclear)',

 event_date DATE NOT NULL COMMENT 'Partition date - typically purchase_date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Repo and reverse repo transactions under GMRA framework - classic repo, buy/sell back, open repo, term repo, tri-party'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'GMRA repo transactions',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section repo_transaction'
);

-- Z-ORDER BY (agreement_id, instrument_id, repo_status)

-- ----------------------------------------------------------------------------
-- Entity 8 of 9: securities_loan (NEW - GMSLA-specific)
-- Securities lending & borrowing - open loans, term loans, recalls, buy-ins
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS securities_loan (
 loan_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 agreement_id STRING NOT NULL COMMENT 'FK to agreement.agreement_id (agreement_type = GMSLA)',

 -- Transaction type
 loan_type STRING NOT NULL COMMENT 'OPEN_LOAN, TERM_LOAN, EXCLUSIVE_LOAN',
 our_role STRING NOT NULL COMMENT 'LENDER or BORROWER',

 -- Parties
 lender_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - securities lender',
 borrower_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - securities borrower',
 lending_agent_party_id STRING COMMENT 'FK to party.party_id - agent lender (e.g., BlackRock, State Street)',

 -- Loaned securities
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - loaned security',
 loan_quantity DECIMAL(18,4) NOT NULL COMMENT 'Quantity of securities on loan',
 loan_value DECIMAL(18,2) NOT NULL COMMENT 'Market value of loaned securities at inception',

 -- Dates
 loan_date DATE NOT NULL COMMENT 'Date loan was initiated (settlement date of delivery)',
 return_date DATE COMMENT 'Agreed return date; NULL for open loans (recallable on demand)',
 actual_return_date DATE COMMENT 'Actual date securities were returned',
 recall_date DATE COMMENT 'Date lender issued recall notice',
 recall_notice_period INT COMMENT 'Standard notice period for recall (business days)',

 -- Economics
 fee_rate DECIMAL(8,6) NOT NULL COMMENT 'Securities lending fee rate (annualized); paid by borrower to lender',
 rebate_rate DECIMAL(8,6) COMMENT 'Rebate rate on cash collateral (= benchmark rate - fee); NULL for non-cash collateral',
 fee_accrued DECIMAL(18,2) COMMENT 'Accrued fee to date',

 -- Collateral
 collateral_type STRING NOT NULL COMMENT 'CASH, NON_CASH, LETTERS_OF_CREDIT, TRI_PARTY',
 collateral_currency STRING COMMENT 'ISO 4217 currency of cash collateral (NULL for non-cash)',
 collateral_margin_pct DECIMAL(8,4) NOT NULL COMMENT 'Required collateral margin (e.g., 1.02 for domestic equities, 1.05 for international)',
 collateral_value DECIMAL(18,2) NOT NULL COMMENT 'Current collateral value held against this loan',

 -- Manufactured payments
 manufactured_payment_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if dividends/coupons on loaned securities are owed as manufactured payments from borrower to lender',

 -- Voting
 voting_rights_retained BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if lender retains voting rights (requires recall before record date)',

 -- Status
 loan_status STRING NOT NULL COMMENT 'OPEN, ON_LOAN, RECALLED, PARTIALLY_RETURNED, RETURNED, BUY_IN, DEFAULTED',

 -- Buy-in (failure to return)
 buy_in_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if buy-in was executed due to borrower failure to return',
 buy_in_date DATE COMMENT 'Date of buy-in execution',
 buy_in_price DECIMAL(18,6) COMMENT 'Price at which buy-in was executed',

 event_date DATE NOT NULL COMMENT 'Partition date - typically loan_date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Securities lending and borrowing transactions under GMSLA framework - open loans, term loans, recalls, returns, and buy-ins'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'GMSLA securities loans',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section securities_loan'
);

-- Z-ORDER BY (agreement_id, instrument_id, loan_status)

-- ----------------------------------------------------------------------------
-- Entity 9 of 9: commission_schedule (ENHANCED: 8 -> 16+ cols)
-- Commission and fee schedules - per-share, BPS, flat, tiered
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS commission_schedule (
 schedule_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 agreement_id STRING COMMENT 'FK to agreement.agreement_id - NULL if firm-wide default',
 account_id STRING COMMENT 'FK to account.account_id - NULL if agreement-level',

 -- Scope
 instrument_type STRING NOT NULL COMMENT 'EQUITY, OPTION, FIXED_INCOME, FX, REPO, SEC_LOAN, ALL',
 asset_class STRING COMMENT 'Filter by asset class (NULL = all within instrument_type)',
 venue_type STRING COMMENT 'EXCHANGE, ATS, OTC - NULL means all',

 -- Rate
 rate_type STRING NOT NULL COMMENT 'PER_SHARE, BPS, FLAT, PERCENTAGE, TIERED',
 rate_value DECIMAL(12,6) NOT NULL COMMENT 'Rate value (e.g., 0.005 = $0.005/share, or 0.0003 = 3 bps)',
 min_commission DECIMAL(18,2) COMMENT 'Minimum commission per trade',
 max_commission DECIMAL(18,2) COMMENT 'Maximum commission per trade',

 -- Tiered pricing
 tier_threshold DECIMAL(18,2) COMMENT 'Quantity/volume threshold for tier transition',
 tier_rate_above DECIMAL(12,6) COMMENT 'Rate above threshold',

 -- Soft dollar / CSA (Commission Sharing Agreement - distinct from Credit Support Annex)
 soft_dollar_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if part of a commission sharing arrangement',
 soft_dollar_pct DECIMAL(8,4) COMMENT 'Percentage of commission allocated to soft dollar/research',

 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Commission and fee schedules by agreement / account / instrument type - per-share, BPS, flat, tiered pricing plus soft-dollar (Commission Sharing Agreement)'
PARTITIONED BY (instrument_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Commission schedules - per-share/BPS/flat/tiered',
 'compression.codec' = 'zstd',
 'subject_area' = 'agreement',
 'source_lineage' = 'references/agreement-model.md section commission_schedule'
);

-- Z-ORDER BY (agreement_id, account_id, instrument_type)

-- ============================================================================
-- END OF FILE - 9 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 04_agreement_model_delta.sql

-- @@@ Begin: 05_pretrade_model_delta.sql
-- ============================================================================
-- File: 05_pretrade_model_delta.sql
-- Purpose: Enterprise Pre-Trade Stage Model (5 entities, Delta Lake)
-- Scope: RFQ lifecycle, quote publication, RFE, IOI
-- CAT Events Covered: MEQR (quote_request), MEQS (quote_event)
-- FIX Messages: 35=R (QuoteRequest), 35=S (Quote), 35=6 (IOI)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 5: quote_request (NEW - CAT event MEQR)
-- Request for Quote (RFQ) - FIX QuoteRequest 35=R
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quote_request (
 quote_request_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL DEFAULT 'MEQR' COMMENT 'CAT event taxonomy - fixed to MEQR (Quote Received)',
 quote_req_id STRING NOT NULL COMMENT 'FIX tag 131 QuoteReqID - business key for hub_quote_request in DV2',
 requesting_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - client / buy-side requesting the quote',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - subject of the RFQ',
 side STRING NOT NULL COMMENT 'BUY, SELL, TWO_WAY (client requesting both bid and ask)',
 quantity DECIMAL(18,4) NOT NULL COMMENT 'Requested quantity (may be indicative)',
 quote_type STRING NOT NULL COMMENT 'INDICATIVE, TRADEABLE, RESTRICTED_TRADEABLE (FIX tag 537)',
 expire_timestamp TIMESTAMP COMMENT 'RFQ expiration - quotes received after this time are void (FIX tag 126)',
 received_timestamp TIMESTAMP NOT NULL COMMENT 'When RFQ was received (CAT receivedTimestamp)',
 solicited_dealers STRING COMMENT 'JSON array of dealer party_role_ids solicited for quotes (supports one-to-many RFQ)',
 request_status STRING NOT NULL COMMENT 'OPEN, ANSWERED, PARTIALLY_ANSWERED, EXPIRED, CANCELLED, REJECTED',
 venue_id STRING COMMENT 'FK to venue.venue_id - RFQ platform (e.g., MarketAxess, Tradeweb) or NULL for bilateral',
 currency STRING COMMENT 'ISO 4217 currency code (for fixed income / FX RFQs)',
 settlement_date DATE COMMENT 'Requested settlement date',
 event_date DATE NOT NULL COMMENT 'Partition date - typically received_timestamp::DATE',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Request for Quote (RFQ) - CAT event MEQR / FIX 35=R; dominant in fixed income, OTC derivatives, FX, structured products; one RFQ can solicit quotes from multiple dealers'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'RFQ - MEQR / FIX 35=R',
 'compression.codec' = 'zstd',
 'subject_area' = 'pretrade',
 'source_lineage' = ' section Pre-Trade Stage - quote_request'
);

-- Z-ORDER BY (quote_req_id, requesting_party_role_id, instrument_id, request_status)

-- ----------------------------------------------------------------------------
-- Entity 2 of 5: quote_event (NEW - CAT event MEQS)
-- Two-way quote published - FIX Quote 35=S
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quote_event (
 quote_event_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL DEFAULT 'MEQS' COMMENT 'CAT event taxonomy - fixed to MEQS (Quote Sent)',
 quote_id STRING NOT NULL COMMENT 'FIX tag 117 QuoteID - business key for hub_quote in DV2',
 quote_request_id STRING COMMENT 'FK to quote_request.quote_request_id - NULL if unsolicited streaming quote',
 quoting_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - market maker / dealer publishing the quote',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - subject of the quote',
 bid_price DECIMAL(18,6) COMMENT 'Bid price (dealer willing to buy at)',
 ask_price DECIMAL(18,6) COMMENT 'Ask price (dealer willing to sell at)',
 bid_quantity DECIMAL(18,4) COMMENT 'Bid size',
 ask_quantity DECIMAL(18,4) COMMENT 'Ask size',
 quote_condition STRING NOT NULL COMMENT 'FIRM (binding), INDICATIVE (non-binding), SUBJECT (subject to last look) - FIX tag 276',
 validity_start TIMESTAMP COMMENT 'Quote validity begins (FIX tag 62 ValidUntilTime - start component)',
 validity_end TIMESTAMP COMMENT 'Quote validity ends (FIX tag 62 ValidUntilTime)',
 published_timestamp TIMESTAMP NOT NULL COMMENT 'When quote was published (CAT publishedTimestamp)',
 quote_type STRING NOT NULL COMMENT 'TRADEABLE, INDICATIVE, RESTRICTED (FIX tag 537)',
 quote_status STRING NOT NULL COMMENT 'ACTIVE, EXECUTED, CANCELLED, EXPIRED, SUPERSEDED',
 prior_quote_id STRING COMMENT 'Self-FK to quote_event.quote_event_id - prior version when quote is updated/superseded',
 venue_id STRING COMMENT 'FK to venue.venue_id - publication venue (RFQ platform, streaming venue)',
 quoting_idqs STRING COMMENT 'CAT IDQS - identifier of quote source system (CAT-specific field)',
 currency STRING COMMENT 'ISO 4217 currency code of bid/ask prices',
 event_date DATE NOT NULL COMMENT 'Partition date - typically published_timestamp::DATE',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 quote_key_date TIMESTAMP COMMENT 'Date and time the quote ID (quote_id) was assigned - CAT quoteKeyDate',
 sequence_number STRING COMMENT 'CAT seqNum - orders events that share a timestamp',
 only_one_quote_flag BOOLEAN COMMENT 'CAT onlyOneQuoteFlag - TRUE when the quoting system allows one active quote at a time for the market maker',
 unsolicited_ind STRING COMMENT 'CAT unsolicitedInd - which side of the quote is unsolicited, as the order system holds it',
 unpriced_flag BOOLEAN COMMENT 'CAT unpricedInd - TRUE when the quote is unpriced',
 manual_flag BOOLEAN COMMENT 'CAT manualFlag - TRUE when the quote event was handled manually',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp - when a manual quote was entered into an electronic system',
 quote_wanted_ind STRING COMMENT 'CAT quoteWantedInd - whether a quote message received is a request for a bid or for an ask',
 initiator STRING COMMENT 'CAT initiator - who initiated the cancel of the quote, as the order system holds it',
 mp_status_code STRING COMMENT 'CAT mpStatusCode - whether the market maker quote was open or closed',
 reporter_party_role_id STRING COMMENT 'FK to party_role.party_role_id - the firm reporting this quote event to CAT, which for a quote received is not the quoting party; gives CAT CATReporterIMID',
 account_id STRING COMMENT 'FK to account.account_id - the account that originates the quote; gives CAT firmDesignatedID and accountHolderType',
 originating_party_role_id STRING COMMENT 'FK to party_role.party_role_id - the firm that first reported the quote, where a merger or acquisition moved it; gives CAT originatingIMID',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Two-way quote - CAT event MEQS / FIX 35=S; market-maker bid/ask with validity window; critical for best-execution audit and CAT quote linkage on resulting trades via execution.quote_event_id'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Quote event - MEQS / FIX 35=S',
 'compression.codec' = 'zstd',
 'subject_area' = 'pretrade',
 'source_lineage' = ' section Pre-Trade Stage - quote_event'
);

-- Z-ORDER BY (quote_id, quote_request_id, quoting_party_role_id, quote_status)

-- ----------------------------------------------------------------------------
-- Entity 3 of 5: quote_response (NEW)
-- Junction: RFQ ↔ Quote - many-to-many linkage
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quote_response (
 quote_response_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 quote_request_id STRING NOT NULL COMMENT 'FK to quote_request.quote_request_id',
 quote_event_id STRING NOT NULL COMMENT 'FK to quote_event.quote_event_id - the quote sent in response',
 responding_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - dealer that responded',
 response_timestamp TIMESTAMP NOT NULL COMMENT 'When response was received by requester',
 response_rank INT COMMENT 'Best-price ranking among responses (1 = best) - computed at RFQ close',
 selected_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if this quote was hit / selected by the requester',
 selection_timestamp TIMESTAMP COMMENT 'When requester selected this quote (NULL if not selected)',
 rejection_reason STRING COMMENT 'PRICE, SIZE, STALE, COMPLIANCE, OTHER - populated when selected_flag = FALSE and rejected explicitly',
 event_date DATE NOT NULL COMMENT 'Partition date',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Junction tracking which quote(s) were sent in response to which RFQ - supports many-to-many: one RFQ ↔ many quotes, one streaming quote ↔ many RFQs'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Quote response junction - RFQ ↔ quote',
 'compression.codec' = 'zstd',
 'subject_area' = 'pretrade',
 'source_lineage' = ' section Pre-Trade Stage - quote_response'
);

-- Z-ORDER BY (quote_request_id, quote_event_id, selected_flag)


-- ----------------------------------------------------------------------------
-- Entity: quote_route (added 2026-12-31)
-- Routes of a quote between firms
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quote_route (
 quote_route_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 quote_event_id STRING NOT NULL COMMENT 'FK to quote_event.quote_event_id - the quote routed or received',
 route_direction STRING NOT NULL COMMENT 'SENT or RECEIVED, from the firm point of view',
 sender_party_role_id STRING COMMENT 'FK to party_role.party_role_id - the firm that sent the quote; gives CAT senderIMID',
 receiver_party_role_id STRING COMMENT 'FK to party_role.party_role_id - the firm that received the quote; gives CAT receiverIMID or destination',
 destination_venue_id STRING COMMENT 'FK to venue.venue_id - the quotation system or venue the quote was sent to',
 destination_type STRING COMMENT 'CAT destinationType of the quote route, as the order system holds it',
 routed_quote_id STRING COMMENT 'CAT routedQuoteID - the ID the quote was sent under',
 received_quote_id STRING COMMENT 'CAT receivedQuoteID - the ID the quote was received under',
 quote_rejected_flag BOOLEAN COMMENT 'CAT quoteRejectedFlag - TRUE when the destination did not accept the quote',
 dup_roid_cond BOOLEAN COMMENT 'CAT dupROIDCond on a quote route',
 session_id STRING COMMENT 'CAT session - the session used when routing the quote',
 route_timestamp TIMESTAMP NOT NULL COMMENT 'When the quote was sent or received',
 event_date DATE NOT NULL COMMENT 'Partition key - derived from route_timestamp',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'One row each time a quote is sent to, or received from, another firm or a quotation system - the sender, receiver, destination and routed IDs of the CAT quote events that travel'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Routes of a quote between firms',
 'compression.codec' = 'zstd',
 'subject_area' = 'pretrade',
 'source_lineage' = ' section Pre-Trade Stage - quote_route'
);


-- ----------------------------------------------------------------------------
-- Entity 4 of 5: request_for_execution (NEW)
-- Client request to execute (distinct from RFQ) - agency execution flow
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS request_for_execution (
 rfe_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 requesting_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - client sending the RFE',
 receiving_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - broker/dealer receiving the RFE',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 side STRING NOT NULL COMMENT 'BUY, SELL',
 requested_quantity DECIMAL(18,4) NOT NULL COMMENT 'Quantity requested for execution',
 price_type STRING NOT NULL COMMENT 'MARKET, LIMIT, VWAP, TWAP, CLOSE, POV (percentage of volume)',
 limit_price DECIMAL(18,6) COMMENT 'Limit price when price_type = LIMIT',
 urgency STRING COMMENT 'NORMAL, URGENT, FLASH - drives routing prioritization',
 instruction_text STRING COMMENT 'Free-text special instructions from client',
 rfe_status STRING NOT NULL COMMENT 'RECEIVED, ACCEPTED, REJECTED, EXPIRED, CANCELLED',
 rejection_reason STRING COMMENT 'Reason code when rfe_status = REJECTED',
 received_timestamp TIMESTAMP NOT NULL COMMENT 'When broker received the RFE',
 response_timestamp TIMESTAMP COMMENT 'When broker accepted/rejected the RFE',
 currency STRING COMMENT 'ISO 4217 currency code',
 venue_hint STRING COMMENT 'Preferred execution venue MIC (client hint, not binding)',
 event_date DATE NOT NULL COMMENT 'Partition date - typically received_timestamp::DATE',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Request for Execution (RFE) - client asks broker to execute a trade (cash equities/agency flow); distinct from RFQ (RFE = execute this; RFQ = price this); precedes order creation'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Request for Execution - agency execution intent',
 'compression.codec' = 'zstd',
 'subject_area' = 'pretrade',
 'source_lineage' = ' section Pre-Trade Stage - request_for_execution'
);

-- Z-ORDER BY (requesting_party_role_id, instrument_id, rfe_status)

-- ----------------------------------------------------------------------------
-- Entity 5 of 5: indication_of_interest (NEW - FIX IOI 35=6)
-- Broker-initiated non-binding indication to buy/sell
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS indication_of_interest (
 ioi_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 ioi_ref_id STRING NOT NULL COMMENT 'FIX tag 23 IOIID - broker-assigned IOI reference',
 originator_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - broker/dealer publishing the IOI',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 side STRING NOT NULL COMMENT 'BUY, SELL, UNDISCLOSED',
 quantity_type STRING NOT NULL COMMENT 'EXACT, RANGE, UNDISCLOSED (FIX tag 27 IOIQty)',
 min_quantity DECIMAL(18,4) COMMENT 'Minimum quantity (when quantity_type = RANGE)',
 max_quantity DECIMAL(18,4) COMMENT 'Maximum quantity (when quantity_type = RANGE or EXACT)',
 price_indication DECIMAL(18,6) COMMENT 'Indicative price level',
 ioi_type STRING NOT NULL COMMENT 'NATURAL (client-originated), FACILITATION (broker capital), CROSSING (internal cross opportunity)',
 ioi_qualifier STRING COMMENT 'FIX tag 130 IOIQualifier: AON (All-or-None), AT_CLOSE, VWAP, CROSS, FACILITATION, MARKET_CLOSE',
 ioi_natural_flag BOOLEAN COMMENT 'FIX tag 25 IOINaturalFlag - TRUE if IOI represents natural client-side interest',
 validity STRING NOT NULL COMMENT 'DAY, GTC (Good-Till-Cancel), IOC (Immediate-or-Cancel)',
 ioi_status STRING NOT NULL COMMENT 'ACTIVE, WITHDRAWN, EXPIRED, CANCELLED, CONVERTED (to order)',
 published_timestamp TIMESTAMP NOT NULL COMMENT 'When IOI was published',
 withdrawn_timestamp TIMESTAMP COMMENT 'When IOI was withdrawn (NULL if active)',
 venue_id STRING COMMENT 'FK to venue.venue_id - publication venue (IOI network, Bloomberg, direct FIX)',
 currency STRING COMMENT 'ISO 4217 currency code',
 event_date DATE NOT NULL COMMENT 'Partition date - typically published_timestamp::DATE',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Indication of Interest (IOI) - FIX 35=6; broker-initiated non-binding advertising of inventory or natural client interest; can trigger RFEs, RFQs, or direct orders'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Indication of Interest - FIX 35=6',
 'compression.codec' = 'zstd',
 'subject_area' = 'pretrade',
 'source_lineage' = ' section Pre-Trade Stage - indication_of_interest'
);

-- Z-ORDER BY (originator_party_role_id, instrument_id, ioi_status)

-- ============================================================================
-- END OF FILE - 6 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 05_pretrade_model_delta.sql

-- @@@ Begin: 06_order_request_model_delta.sql
-- ============================================================================
-- File: 06_order_request_model_delta.sql
-- Purpose: Enterprise Order Request Model (1 entity, Delta Lake)
-- Source: cat-refactor-skill/references/cat-order-request.md
-- Scope: MEIR / MOIR - initial receipt of customer order intent
-- CAT Events Covered: MEIR (Electronic Internal Route Accepted),
-- MOIR (Manual Internal Route Accepted)
-- Notes: VARCHAR(n) -> STRING; BIGINT IDs normalized to STRING (UUID v4) to
-- preserve FK type integrity across subject areas. Audit columns
-- standardized to _created_at / _updated_at GENERATED ALWAYS AS.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 1: order_request (NEW - CAT MEIR / MOIR)
-- First touchpoint in CAT audit trail - captures receipt of customer intent
-- BEFORE the order is systematized into the OMS
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_request (
 order_request_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL COMMENT 'CAT event: MEIR (electronic) or MOIR (manual)',

 -- Timestamps (critical for CAT - receipt vs. systematization)
 received_timestamp TIMESTAMP NOT NULL COMMENT 'When firm first received the order from customer (CAT: orderReceivedTimestamp). Electronic = FIX message arrival; Manual = time of phone/chat/verbal instruction',
 systematized_timestamp TIMESTAMP COMMENT 'When order was entered into electronic system (CAT: electronicTimestamp). NULL if order remains manual throughout',
 event_timestamp TIMESTAMP NOT NULL COMMENT 'CAT eventTimestamp - the reportable time for this event',

 -- Request origin
 receipt_method STRING NOT NULL COMMENT 'How order was received: FIX, API, PHONE, CHAT, FAX, WALK_IN, ALGORITHMIC',
 manual_flag BOOLEAN NOT NULL COMMENT 'TRUE = manual event (MOIR), subject to 1-second clock sync; FALSE = electronic (MEIR), subject to 50ms clock sync',
 manual_order_id STRING COMMENT 'For manual orders: links MOIR to the subsequent MONO event. CAT field: manualOrderID',
 dept_type STRING NOT NULL COMMENT 'Receiving department: T=Trading, A=Algorithm, O=Other, S=Sales, X=External (customer DMA)',

 -- Parties
 requesting_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - the customer/client who initiated the request',
 receiving_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - the sales trader / desk / system that received the request',
 reporter_imid STRING NOT NULL COMMENT 'CAT Reporter IMID (Industry Member ID) - CRD number or exchange code',

 -- Instrument
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - what the customer wants to trade',

 -- Request details
 side STRING NOT NULL COMMENT 'BUY, SELL, SELL_SHORT, SELL_SHORT_EXEMPT, CROSS',
 requested_quantity DECIMAL(18,4) NOT NULL COMMENT 'Quantity requested by customer',
 price_type STRING COMMENT 'MARKET, LIMIT, STOP, VWAP, TWAP, NOT_HELD, CARE',
 limit_price DECIMAL(18,6) COMMENT 'Limit price if specified',
 time_in_force STRING COMMENT 'DAY, GTC, IOC, FOK, GTD, OPG, CLO',
 handling_instruction STRING COMMENT 'CAT handlingInstructions: ALG, DIR, DMA, RAO, CMPX, etc.',

 -- Request instructions
 instruction_text STRING COMMENT 'Free-form customer instructions (e.g., "work the order over 2 hours")',
 algo_strategy STRING COMMENT 'If algorithmic: VWAP, TWAP, IS, POV, PAIRS, CUSTOM',
 urgency STRING COMMENT 'NORMAL, URGENT, FLASH',

 -- Solicitation
 solicitation_flag BOOLEAN NOT NULL COMMENT 'TRUE if order resulted from broker solicitation (CAT: solicitationFlag)',

 -- Customer identification (CAIS)
 firm_designated_id STRING NOT NULL COMMENT 'CAT FDID - Firm Designated ID for the customer; links to CAIS customer record',
 account_holder_type STRING NOT NULL COMMENT 'CAT accountHolderType: A=Individual, J=Joint, O=Org, P=Plan, T=Trust, F=FDID',

 -- Linkage
 order_event_id STRING COMMENT 'FK to order_event.order_event_id - resulting order created from this request; NULL if still pending or rejected',
 rfe_id STRING COMMENT 'FK to request_for_execution.rfe_id - if this order request was triggered by an RFE',
 ioi_id STRING COMMENT 'FK to indication_of_interest.ioi_id - if this request was triggered by an IOI',
 quote_event_id STRING COMMENT 'FK to quote_event.quote_event_id - if this order request was created from a selected quote (RFQ -> Quote -> Order)',
 prior_order_request_id STRING COMMENT 'Self-FK to order_request.order_request_id - for aggregated/disaggregated order chains (CAT: priorOrderID)',

 -- Status
 request_status STRING NOT NULL COMMENT 'RECEIVED, ACCEPTED, REJECTED, ORDER_CREATED, EXPIRED',
 rejection_reason STRING COMMENT 'Reason for rejection if applicable',

 -- CAT-specific fields
 firm_roe_id STRING NOT NULL COMMENT 'Firm Reportable Order Event ID - unique within the reporting firm for this event',
 order_key_date DATE NOT NULL COMMENT 'CAT orderKeyDate - date component of the order identifier',

 -- Audit
 event_date DATE NOT NULL COMMENT 'Business date (partition key)',
 record_source STRING NOT NULL COMMENT 'Source system: OMS_FIDESSA, OMS_LSEG, FIX_GATEWAY, MANUAL_ENTRY',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Initial receipt of customer order intent - first event in CAT audit trail. Maps to MEIR (electronic) / MOIR (manual). Immutable - append-only. Receipt timestamp vs. systematized timestamp gap is auditable per SEC Rule 613'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Order Request - MEIR/MOIR first touchpoint',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = 'references/cat-order-request.md section order_request'
);

-- Z-ORDER BY (firm_roe_id, requesting_party_role_id, instrument_id, request_status)

-- ============================================================================
-- END OF FILE - 1 CREATE TABLE statement
-- ============================================================================
-- @@@ End: 06_order_request_model_delta.sql

-- @@@ Begin: 07_order_stage_model_delta.sql
-- ============================================================================
-- File: 07_order_stage_model_delta.sql
-- Purpose: Enterprise Order Stage Model (4 entities, Delta Lake)
-- order_modification)
-- Enhanced: order_event, order_route, order_modification - new columns
-- Net New: order_leg (multi-leg spread/combo orders)
-- CAT Events: MENO, MEOA, MEOJ, MECO, MECOC, MEOC, MEOCR, MENOS, MLNO,
-- MLOA, MLOC, MLCO, MONO, MOOA, MOOC, MONOS, MOCO, MOCOC, MOCOM,
-- MEOR, MEIR, MEIC, MEIM, MLOR, MOOR, MOFA, MEOM, MEOMR, MECOM,
-- MLOM, MLICR, MOOM, MOCOM
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 4: order_event (ENHANCED)
-- Source: existing in baseline DDL; enhancements per Line 297
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_event (
 -- === BASELINE (retained) ===
 order_event_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL COMMENT 'CAT event type: MENO, MEOA, MEOJ, MECO, MECOC, MEOC, MEOCR, MENOS, MLNO, MLOA, MLOC, MLCO, MONO, MOOA, MOOC, MONOS, MOCO, MOCOC, MOCOM, EOA, EOC (see references/fix-protocol-mappings.md)',
 event_timestamp TIMESTAMP NOT NULL COMMENT 'Event time - microsecond precision per CAT (50ms for electronic, 1s for manual)',
 event_date DATE NOT NULL COMMENT 'Partition key - derived from event_timestamp at Eastern time',
 cat_order_id STRING NOT NULL COMMENT 'CAT-assigned unique order lifecycle ID (persistent across modifications)',
 original_order_id STRING COMMENT 'Prior order ID when modifying/cancelling existing order',
 parent_order_id STRING COMMENT 'ENHANCED - FK to order_event.order_event_id; populated for MECO/MLCO combined and child algorithmic orders',
 reporter_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - the firm reporting this event to CAT',
 customer_account_id STRING COMMENT 'FK to account.account_id - customer account (null for proprietary/market-making)',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - the security being ordered',
 symbol STRING NOT NULL COMMENT 'Denormalized trading symbol for query efficiency',
 security_id STRING COMMENT 'CUSIP, ISIN, or OCC symbol',
 security_id_type STRING COMMENT 'Type of security_id: CUSIP, ISIN, OCC',
 asset_class STRING NOT NULL COMMENT 'Denormalized asset class (from instrument): EQUITY, OPTION, FIXED_INCOME, DIGITAL_ASSET, DERIVATIVE, STRUCTURED',
 side STRING NOT NULL COMMENT 'BUY, SELL, SELL_SHORT, SELL_SHORT_EXEMPT, CROSS, CROSS_SELL, BUY_MINUS, SELL_PLUS',
 order_type STRING NOT NULL COMMENT 'Order type code of ref_order_type: MARKET, LIMIT, STOP, STOP_LIMIT, PEGGED, MARKET_ON_CLOSE, LIMIT_ON_CLOSE, ALGO',
 price DECIMAL(18,8) COMMENT 'Limit/stop price (null for market orders)',
 stop_price DECIMAL(18,8) COMMENT 'Stop trigger price (for stop/stop-limit orders)',
 quantity DECIMAL(18,4) NOT NULL COMMENT 'Order quantity in shares/contracts/units',
 min_quantity DECIMAL(18,4) COMMENT 'Minimum execution quantity (all-or-none)',
 display_quantity DECIMAL(18,4) COMMENT 'Displayed quantity for iceberg/reserve orders',
 leaves_qty DECIMAL(18,4) COMMENT 'Remaining open quantity after executions',
 time_in_force STRING NOT NULL COMMENT 'DAY, GTC, IOC, FOK, GTD, OPG, CLO, GTX',
 expire_timestamp TIMESTAMP COMMENT 'Expiration timestamp for GTD orders',
 handling_instructions STRING COMMENT 'ENHANCED - CAT handlingInstructions (FIX tag 21): ALG, DIR, DMA, RAO, CMPX; also pipe-delimited: DNR, AON, NH, ISO, DIR, STP, PNP, ADD',
 desk_type STRING COMMENT 'AGENCY, PRINCIPAL, MARKET_MAKING, ALGO, PROGRAM, ELECTRONIC, SYSTEMATIC_INTERNALIZER',
 capacity STRING NOT NULL COMMENT 'A=Agent, P=Principal, R=Riskless_Principal, M=Mixed (CAT + FIX tag 528)',
 account_type STRING COMMENT 'C=Customer, F=Firm/Proprietary, M=Market_Maker, E=Error, A=Average_Price',
 sender_party_role_id STRING COMMENT 'FK to party_role.party_role_id - sending broker (for routed orders)',
 destination_venue_id STRING COMMENT 'FK to venue.venue_id - destination for routed orders',
 destination_type STRING COMMENT 'EXCHANGE, ATS, BROKER_DEALER, FOREIGN, INTERNAL, OTC_MARKET',
 ats_display_ind STRING COMMENT 'Y/N - required when destination is ATS (shows intent to display)',
 manual_order_ind STRING NOT NULL COMMENT 'Y/N - indicates manual entry; affects timestamp precision (CAT requires 50ms electronic / 1s manual)',
 electronic_timestamp TIMESTAMP COMMENT 'Electronic entry time for manual orders (user pressed submit)',
 routed_order_id STRING COMMENT 'Order ID at destination firm for cross-firm order linkage',
 aggregated_orders STRING COMMENT 'JSON array of constituent order IDs (e.g., for block orders, MECO)',
 special_price_condition STRING COMMENT 'VWAP, TWAP, BENCHMARK, AVG_PRC',
 algo_id STRING COMMENT 'Algorithm identifier for algorithmic orders (internal)',
 strategy_code STRING COMMENT 'Trading strategy code (internal classification)',

 -- === NEW ENHANCEMENTS (per) ===
 order_request_id STRING COMMENT 'NEW - FK to order_request.order_request_id; links MENO/MONO back to originating MEIR/MOIR',
 rfe_id STRING COMMENT 'NEW - FK to request_for_execution.rfe_id; populated when order originated from an RFE',
 order_handling_instruction STRING COMMENT 'NEW - FIX tag 21 OrderHandlingInstructions (distinct from legacy handling_instructions free-text)',
 algo_strategy STRING COMMENT 'NEW - VWAP, TWAP, IS (Implementation Shortfall), POV, PAIRS, CUSTOM (complements algo_id)',
 manual_flag BOOLEAN COMMENT 'NEW - Boolean mirror of manual_order_ind for downstream analytics',
 affiliate_flag BOOLEAN COMMENT 'NEW - CAT affiliateFlag: TRUE if counterparty is an affiliate of the reporter',
 solicitation_flag BOOLEAN COMMENT 'NEW - CAT solicitationFlag: TRUE if order resulted from broker solicitation',
 multi_leg_flag BOOLEAN COMMENT 'NEW - TRUE for MLNO/MLOA/MLOC/MLCO multi-leg orders (-> join order_leg)',
 info_barrier_id STRING COMMENT 'NEW - CAT information-barrier identifier (supports MAR surveillance and info-barrier compliance)',

 -- === Audit ===
 record_id STRING NOT NULL COMMENT 'Physical record ID for CAT error correction and linkage',
 ingestion_timestamp TIMESTAMP NOT NULL COMMENT 'Platform ingestion timestamp - UTC, when record entered data lake (renamed from ingestion_ts)',
 source_system STRING NOT NULL COMMENT 'Originating system identifier (e.g., OMS-PROD-01, FIX-GATEWAY-NYSE)',
 batch_id STRING COMMENT 'FK to reporting_submission.submission_id - links to CAT batch submission',
 data_quality_score DECIMAL(5,2) COMMENT 'DQ validation score 0-100 from platform validation pipeline',
 order_key_date TIMESTAMP COMMENT 'Date and time the order ID (cat_order_id) was assigned - CAT orderKeyDate; with the reporter, the symbol and the order ID it makes the Order Key',
 prior_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the order this one replaces when a new order ID was assigned; gives CAT priorOrderID and priorOrderKeyDate',
 manual_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the manual order that this electronic message repeats; gives CAT manualOrderID and manualOrderKeyDate',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag - TRUE when the event is a duplicative electronic message of a manual event',
 trading_session STRING COMMENT 'CAT tradingSession - the trading session(s) during which the order is eligible to trade, as the order system holds it',
 cust_dsp_intr_flag BOOLEAN COMMENT 'CAT custDspIntrFlag - TRUE when the customer instructed that a limit order not be displayed, or that a block size order be displayed',
 negotiated_trade_flag BOOLEAN COMMENT 'CAT negotiatedTradeFlag - TRUE when the order is the result of a negotiated trade between two parties',
 net_price DECIMAL(18,8) COMMENT 'CAT netPrice - the net price of the order when it is traded at a net price as part of a strategy',
 bfmm_flag BOOLEAN COMMENT 'CAT BFMMFlag - TRUE when a short sale relies on the bona fide market making exception of Regulation SHO',
 paired_order_id STRING COMMENT 'CAT pairedOrderID - internal identifier shared by the orders of a paired route',
 cancel_quantity DECIMAL(18,4) COMMENT 'CAT cancelQty - the quantity cancelled, on a cancel event; zero means the full remaining quantity',
 initiator STRING COMMENT 'CAT initiator - who initiated the cancel, as the order system holds it',
 request_timestamp TIMESTAMP COMMENT 'CAT requestTimestamp - when the cancel request was received, where no separate request event is kept',
 trigger_price DECIMAL(18,8) COMMENT 'CAT triggerPrice - the price at which the order became effective; differs from stop_price for a trailing stop or a stop formula',
 open_close_indicator STRING COMMENT 'CAT openCloseIndicator - whether the order opens or closes a position in the originator account, as the order system holds it; options',
 multi_leg_price_type STRING COMMENT 'CAT priceType - how the net price of a multi-leg order is represented, as the order system holds it',
 underlying_symbol STRING COMMENT 'CAT underlying - the symbol of the underlying instrument for one or more option legs of a multi-leg order (CAT IM Section 2.4.5)',
 originating_party_role_id STRING COMMENT 'FK to party_role.party_role_id - the firm that first reported the order, where a merger or acquisition moved it to this reporter; gives CAT originatingIMID',
 sender_type STRING COMMENT 'CAT senderType - the kind of party the order was received from, as the order system holds it',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Order events - core CAT pre-trade reporting (MENO/MONO/MEOA/MEOC/MLNO/MECO etc.); enhanced with order_request_id linkage, CAT flags (manual/affiliate/solicitation), multi-leg flag, and info-barrier'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'delta.logRetentionDuration' = 'interval 365 days',
 'delta.deletedFileRetentionDuration' = 'interval 90 days',
 'description' = 'Order events - CAT MENO/MEOA/MEOC/MEOJ + multi-leg + manual variants',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = 'baseline + section Order Stage'
);

-- Z-ORDER BY (cat_event_type, cat_order_id, event_timestamp)
-- LIQUID CLUSTERING BY (cat_event_type, asset_class, reporter_party_role_id)

-- ----------------------------------------------------------------------------
-- Entity 2 of 4: order_route (ENHANCED)
-- Source: existing in baseline; enhancements per Line 298
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_route (
 -- === BASELINE (retained) ===
 route_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id',
 sender_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - sending/originating firm',
 receiver_party_role_id STRING COMMENT 'FK to party_role.party_role_id - receiving firm (null if routed to venue)',
 destination_venue_id STRING COMMENT 'FK to venue.venue_id - destination exchange/ATS',
 destination_type STRING NOT NULL COMMENT 'EXCHANGE, ATS, BROKER_DEALER, FOREIGN, INTERNAL',
 routed_order_id STRING NOT NULL COMMENT 'Order ID at receiving firm for cross-firm order linkage',
 route_timestamp TIMESTAMP NOT NULL COMMENT 'Time of route with microsecond precision',
 route_reason STRING COMMENT 'Reason for route: BEST_EX, DIRECTED, INTERNALIZED, MAKER_TAKER, CLIENT_INSTRUCTION, ALGORITHMIC',
 session_id STRING COMMENT 'FIX session identifier (links to venue_connectivity.fix_sender_comp_id)',

 -- === NEW ENHANCEMENTS (per) ===
 cat_event_type STRING NOT NULL COMMENT 'NEW - CAT event: MEOR (external route), MEIR (internal desk-to-desk), MEIC (internal cancel), MEIM (internal modify), MLOR (multi-leg route), MOOR (manual route), MOFA (manual fulfillment)',
 routing_strategy STRING COMMENT 'NEW - SOR (Smart Order Router), DMA (Direct Market Access), ALGO, INTERNAL, DIRECTED',
 latency_ms DECIMAL(10,3) COMMENT 'NEW - Outbound latency in milliseconds (route_timestamp to destination acknowledgement)',
 route_status STRING COMMENT 'NEW - SENT, ACKNOWLEDGED, REJECTED, MODIFIED, CANCELLED',
 manual_flag BOOLEAN COMMENT 'NEW - TRUE for MOOR/MOFA manual routes',
 affiliate_flag BOOLEAN COMMENT 'NEW - CAT affiliateFlag on route',
 prior_routed_order_id STRING COMMENT 'NEW - CAT linkage: prior routed_order_id (for modified / re-routed orders)',
 iso_indicator BOOLEAN COMMENT 'NEW - Intermarket Sweep Order flag (ISO) - TRUE if route is an ISO per Rule 611',
 info_barrier_id STRING COMMENT 'NEW - CAT information-barrier identifier',

 -- === Audit ===
 event_date DATE NOT NULL COMMENT 'Partition key - derived from route_timestamp',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp - when a manual route was entered into an electronic system',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag - TRUE when the event is a duplicative electronic message of a manual event',
 trading_session STRING COMMENT 'CAT tradingSession - the trading session(s) the routed order is eligible for',
 net_price DECIMAL(18,8) COMMENT 'CAT netPrice of the routed order',
 dup_roid_cond BOOLEAN COMMENT 'CAT dupROIDCond - TRUE when a change to an order already routed to an exchange has to reuse the original routed order ID',
 paired_order_id STRING COMMENT 'CAT pairedOrderID - internal identifier shared by the orders of a paired route',
 cancel_quantity DECIMAL(18,4) COMMENT 'CAT cancelQty - the quantity cancelled, on a route cancel; zero means the full remaining quantity',
 initiator STRING COMMENT 'CAT initiator - who initiated the cancel or modification of the route, as the order system holds it',
 request_timestamp TIMESTAMP COMMENT 'CAT requestTimestamp - when the request to cancel or modify was received',
 receiving_desk_type STRING COMMENT 'CAT receivingDeskType - the kind of desk that received an internal route, as the order system holds it',
 desk_order_id STRING COMMENT 'CAT deskOrderID - identifier the desk assigned to an internal route',
 prior_desk_order_id STRING COMMENT 'CAT priorDeskOrderID - the desk order ID before an internal route was modified',
 exch_origin_code STRING COMMENT 'CAT exchOriginCode - the code for the origin of the account exactly as sent to an options exchange',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Order routes - CAT MEOR/MEIR/MEIC/MEIM/MLOR/MOOR; tracks orders routed between firms and to venues; enhanced with routing_strategy, latency, ISO indicator, and info-barrier'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Order routing events - MEOR/MEIR + multi-leg + manual',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = 'baseline + section Order Stage'
);

-- Z-ORDER BY (order_event_id, cat_event_type, route_status)

-- ----------------------------------------------------------------------------
-- Entity 3 of 4: order_modification (ENHANCED)
-- Source: existing in baseline; enhancements per Line 299
-- Phase 2d: Separate capture of customer request timestamp (MEOMR)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_modification (
 -- === BASELINE (retained) ===
 modification_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id',
 modified_field STRING NOT NULL COMMENT 'Field name that was changed (e.g., quantity, price, time_in_force)',
 prior_value STRING NOT NULL COMMENT 'Value before modification (stringified)',
 new_value STRING NOT NULL COMMENT 'Value after modification (stringified)',
 modification_timestamp TIMESTAMP NOT NULL COMMENT 'Timestamp of modification (broker accepted - CAT eventTimestamp)',
 modification_reason STRING COMMENT 'Reason: CLIENT_REQUEST, SYSTEM, REGULATORY, RISK, PARTIAL_FILL',

 -- === NEW ENHANCEMENTS (per) ===
 cat_event_type STRING NOT NULL COMMENT 'NEW - CAT event: MEOM (accepted mod), MEOMR (customer request - Phase 2d), MECOM (combined mod), MLOM (multi-leg mod), MLICR (multi-leg internal cancel request), MOOM (manual mod), MOCOM (manual combined mod)',
 modification_source STRING COMMENT 'NEW - CLIENT, ALGO, COMPLIANCE, MARKET (market-driven, e.g., limit up/down)',
 request_timestamp TIMESTAMP COMMENT 'NEW - CAT requestTimestamp: when customer requested the modification (Phase 2d field, for MEOMR)',
 event_timestamp TIMESTAMP COMMENT 'NEW - CAT eventTimestamp when broker accepted the modification (mirrors modification_timestamp; retained for schema symmetry with order_event)',
 prior_order_id STRING COMMENT 'NEW - CAT linkage: prior order_event_id before modification',
 manual_order_id STRING COMMENT 'NEW - For MOOM: manualOrderID linkage across manual mod events',
 manual_flag BOOLEAN COMMENT 'NEW - TRUE for MOOM/MOCOM manual modifications',

 -- === Audit ===
 event_date DATE COMMENT 'Partition key - derived from modification_timestamp',
 price DECIMAL(18,8) COMMENT 'The order price as it stands after this modification - CAT price on the modification event',
 quantity DECIMAL(18,4) COMMENT 'The order quantity as it stands after this modification - CAT quantity',
 min_quantity DECIMAL(18,4) COMMENT 'The minimum quantity as it stands after this modification - CAT minQty',
 leaves_qty DECIMAL(18,4) COMMENT 'The open quantity at the time of this modification - CAT leavesQty',
 trading_session STRING COMMENT 'CAT tradingSession as it stands after this modification',
 net_price DECIMAL(18,8) COMMENT 'CAT netPrice as it stands after this modification',
 cust_dsp_intr_flag BOOLEAN COMMENT 'CAT custDspIntrFlag as it stands after this modification',
 bfmm_flag BOOLEAN COMMENT 'CAT BFMMFlag as it stands after this modification',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp - when a manual modification was entered into an electronic system',
 electronic_dup_flag BOOLEAN COMMENT 'CAT electronicDupFlag - TRUE when the event is a duplicative electronic message of a manual event',
 manual_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the manual order that this electronic message repeats; gives CAT manualOrderKeyDate',
 open_close_indicator STRING COMMENT 'CAT openCloseIndicator as it stands after this modification',
 multi_leg_price_type STRING COMMENT 'CAT priceType as it stands after this modification',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Order modifications - CAT MEOM/MEOMR/MECOM/MLOM/MOOM; audit trail of order changes with Phase 2d customer request timestamp separation'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Order modifications - MEOM/MEOMR + multi-leg + manual',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = 'baseline + section Order Stage'
);

-- Z-ORDER BY (order_event_id, cat_event_type, modification_timestamp)

-- ----------------------------------------------------------------------------
-- Entity 4 of 4: order_leg (NEW)
-- Multi-leg order legs - spreads, combos, butterflies, straddles
-- Associated CAT events: MLNO, MLOA, MLOC, MLCO, MLOM, MLOR
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_leg (
 order_leg_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id (multi_leg_flag = TRUE)',
 leg_number INT NOT NULL COMMENT 'Sequential leg number (1, 2, 3...) within the order',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - instrument on this leg',
 leg_side STRING NOT NULL COMMENT 'BUY, SELL, SELL_SHORT (leg-specific side; may differ per leg in spreads)',
 leg_quantity DECIMAL(18,4) NOT NULL COMMENT 'Leg quantity (usually same units as order.quantity × leg_ratio)',
 leg_ratio DECIMAL(10,4) COMMENT 'Leg ratio (e.g., 1:1 for vertical spread, 1:2:1 for butterfly); signed for buy/sell directionality',
 leg_price DECIMAL(18,8) COMMENT 'Leg-specific price (null for market legs)',
 leg_order_type STRING COMMENT 'Order type code of ref_order_type: MARKET, LIMIT, STOP (typically inherits from parent but can override)',
 leg_reference_id STRING COMMENT 'FIX tag 654 LegRefID - reference ID from FIX leg definitions',
 settlement_currency STRING COMMENT 'ISO 4217 settlement currency for this leg (may differ in FX legs)',
 strategy_code STRING COMMENT 'SPREAD, BUTTERFLY, STRADDLE, STRANGLE, CONDOR, CALENDAR, COLLAR, RISK_REVERSAL, CUSTOM',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 open_close_indicator STRING COMMENT 'CAT openCloseIndicator of the leg - whether the leg opens or closes a position, as the order system holds it',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Multi-leg order legs - spreads, combos, butterflies, straddles; associated with MLNO/MLOA/MLOC/MLCO CAT events and FIX NewOrderMultileg (35=AB)'
PARTITIONED BY (strategy_code)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Multi-leg order legs',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = ' section Order Stage (multi-leg support)'
);

-- Z-ORDER BY (order_event_id, leg_number)


-- ----------------------------------------------------------------------------
-- Entity: order_aggregation (added 2026-12-31)
-- Orders represented by an order or a quote
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS order_aggregation (
 order_aggregation_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 representative_order_event_id STRING COMMENT 'FK to order_event.order_event_id - the order that stands for others; empty on a row that belongs to a quote',
 order_modification_id STRING COMMENT 'FK to order_modification.modification_id - set when the row is the list as restated by a modification',
 quote_event_id STRING COMMENT 'FK to quote_event.quote_event_id - the quote that stands for orders; empty on a row that belongs to an order',
 quote_side STRING COMMENT 'ASK or BID - which side of the quote the represented order is on; empty on a row that belongs to an order',
 represented_order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id - the order represented; gives CAT orderID and orderKeyDate of the entry',
 represented_quantity DECIMAL(18,4) COMMENT 'Quantity of the represented order that is included - CAT quantity of the entry',
 event_date DATE NOT NULL COMMENT 'Partition key - the event date of the order or quote',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'One row for each order that a representative order, a modification of one, or a quote stands for - CAT aggregatedOrders, askAggregatedOrders and bidAggregatedOrders; replaces the list of IDs in order_event.aggregated_orders'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Orders represented by an order or a quote',
 'compression.codec' = 'zstd',
 'subject_area' = 'order',
 'source_lineage' = ' section Order Stage - order_aggregation'
);


-- ============================================================================
-- END OF FILE - 5 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 07_order_stage_model_delta.sql

-- @@@ Begin: 08_execution_model_delta.sql
-- ============================================================================
-- File: 08_execution_model_delta.sql
-- Purpose: Enterprise Execution Stage Model (2 entities, Delta Lake)
-- Scope: Fill lifecycle (partial, full, bust, correct) + multi-leg fills
-- CAT Events Covered: MEOT, MEOTS, MEOF, MOOT (and Section 5.2 multi-leg events MLOR/MLOC/...)
-- FIX Messages: 35=8 (ExecutionReport)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 2: execution (NEW)
-- Individual fill/execution against an order
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS execution (
 execution_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL COMMENT 'CAT event: MEOT (standard fill), MEOTS (trade linked to quote), MEOTS (trade with symbol - split routes), MEOF (order fulfillment - riskless principal), MOOT (manual trade), Section 5.2 multi-leg events (multi-leg trade)',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id',
 cat_execution_id STRING NOT NULL COMMENT 'CAT-assigned execution identifier',
 quote_event_id STRING COMMENT 'FK to quote_event.quote_event_id - populated for MEOTS (CAT quote linkage)',
 execution_timestamp TIMESTAMP NOT NULL COMMENT 'Execution time - microsecond precision per CAT',
 execution_venue_id STRING COMMENT 'FK to venue.venue_id - venue where fill occurred',
 execution_price DECIMAL(18,8) NOT NULL COMMENT 'Fill price',
 execution_quantity DECIMAL(18,4) NOT NULL COMMENT 'Fill quantity',
 remaining_quantity DECIMAL(18,4) COMMENT 'Remaining open quantity after this fill (LeavesQty - FIX tag 151)',
 execution_type STRING NOT NULL COMMENT 'FIX tag 150 ExecType: NEW, PARTIAL (partial fill), FULL (filled), BUST, CORRECT, CANCEL, REPLACE, REJECT',
 contra_party_role_id STRING COMMENT 'FK to party_role.party_role_id - contra party on the fill',
 contra_side STRING COMMENT 'BUY, SELL (opposite of order.side)',
 capacity STRING NOT NULL COMMENT 'PRINCIPAL, AGENCY, RISKLESS_PRINCIPAL, MIXED (FIX tag 528 OrderCapacity)',
 last_market STRING COMMENT 'ISO 10383 MIC code of execution venue (FIX tag 30 LastMkt)',
 liquidity_indicator STRING COMMENT 'FIX tag 851: ADDED (maker), REMOVED (taker), ROUTED, AUCTION, HALT',
 commission DECIMAL(18,4) COMMENT 'Commission charged',
 commission_type STRING COMMENT 'PER_SHARE, FLAT, BPS, PERCENTAGE',
 regulatory_fee DECIMAL(18,4) COMMENT 'Regulatory fees (SEC Section 31, FINRA TAF, ORF, OCC)',
 manual_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE for MOOT manual fills',
 affiliate_flag BOOLEAN COMMENT 'CAT affiliateFlag',
 cancel_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE if this fill was cancelled (BUST)',
 cancel_timestamp TIMESTAMP COMMENT 'When cancellation was recorded',
 info_barrier_id STRING COMMENT 'CAT information-barrier identifier',
 settlement_date DATE COMMENT 'Contractual settlement date (T+1/T+2/T+3)',
 settlement_currency STRING COMMENT 'ISO 4217 settlement currency',
 event_date DATE NOT NULL COMMENT 'Partition key - derived from execution_timestamp',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 key_date TIMESTAMP COMMENT 'Date and time the trade or fulfillment ID (cat_execution_id) was assigned - CAT tradeKeyDate on a trade, fillKeyDate on a fulfillment',
 electronic_timestamp TIMESTAMP COMMENT 'CAT electronicTimestamp - when a manual trade or fulfillment was entered into an electronic system',
 tape_trade_id STRING COMMENT 'CAT tapeTradeID - the identifier the firm gave the trade reporting facility for this trade',
 prior_execution_id STRING COMMENT 'FK to execution.execution_id - the fulfillment this one amends; gives CAT priorFulfillmentID and priorFillKeyDate',
 trade_report_venue_id STRING COMMENT 'FK to venue.venue_id - the exchange or trade reporting facility the trade was reported to; gives CAT marketCenterID for an equity trade',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Individual fills/executions - CAT MEOT/MEOTS/MEOF/MOOT + FIX ExecutionReport 35=8; separates fill grain from order grain (one order -> many executions); MEOTS populates quote_event_id for CAT quote linkage'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Executions - MEOT/MEOTS/MEOF/MOOT',
 'compression.codec' = 'zstd',
 'subject_area' = 'execution',
 'source_lineage' = ' section Execution Stage - execution'
);

-- Z-ORDER BY (order_event_id, cat_event_type, execution_timestamp)

-- ----------------------------------------------------------------------------
-- Entity 2 of 2: execution_leg (NEW)
-- Multi-leg execution legs - spreads, combos, swaps
-- Associated CAT events: Section 5.2 multi-leg events
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS execution_leg (
 execution_leg_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL COMMENT 'CAT event: Section 5.2 multi-leg events (Multi-Leg Order Trade)',
 execution_id STRING NOT NULL COMMENT 'FK to execution.execution_id',
 leg_number INT NOT NULL COMMENT 'Sequential leg number (1, 2, 3...) matching order_leg.leg_number',
 instrument_leg_id STRING COMMENT 'FK to instrument_leg.leg_id - canonical leg reference',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id - instrument traded on this leg',
 leg_price DECIMAL(18,8) NOT NULL COMMENT 'Fill price for this leg',
 leg_quantity DECIMAL(18,4) NOT NULL COMMENT 'Fill quantity for this leg',
 leg_side STRING NOT NULL COMMENT 'BUY, SELL - leg-specific side',
 leg_venue_id STRING COMMENT 'FK to venue.venue_id - venue for this leg (may differ per leg on multi-venue legs)',
 leg_capacity STRING COMMENT 'PRINCIPAL, AGENCY, RISKLESS_PRINCIPAL (FIX tag 528 per-leg override)',
 leg_commission DECIMAL(18,4) COMMENT 'Leg-specific commission allocation',
 settlement_currency STRING COMMENT 'ISO 4217 settlement currency for this leg',
 event_date DATE NOT NULL COMMENT 'Partition key',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Multi-leg execution legs - CAT event Section 5.2 multi-leg events; spreads, combos, swaps, butterflies; links to order_leg via leg_number, to instrument_leg via instrument_leg_id'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Multi-leg execution legs - Section 5.2 multi-leg events',
 'compression.codec' = 'zstd',
 'subject_area' = 'execution',
 'source_lineage' = ' section Execution Stage - execution_leg'
);

-- Z-ORDER BY (execution_id, leg_number)


-- ----------------------------------------------------------------------------
-- Entity: execution_side (added 2026-12-31)
-- Sides of a trade or fulfillment
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS execution_side (
 execution_side_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 execution_id STRING NOT NULL COMMENT 'FK to execution.execution_id',
 side_role STRING NOT NULL COMMENT 'BUY or SELL for a trade side; CLIENT or FIRM for a fulfillment side',
 order_event_id STRING COMMENT 'FK to order_event.order_event_id - the order on this side; gives CAT orderID and orderKeyDate of the side',
 side STRING NOT NULL COMMENT 'Side of the order on this side of the trade, in the words of order_event.side',
 quantity DECIMAL(18,4) COMMENT 'Quantity of this order in the trade or fulfillment - CAT quantity of the side',
 account_id STRING COMMENT 'FK to account.account_id - the account on this side; gives CAT firmDesignatedID',
 bfmm_flag BOOLEAN COMMENT 'CAT BFMMFlag of the side - TRUE when a short sale relies on the bona fide market making exception',
 event_date DATE NOT NULL COMMENT 'Partition key - the event date of the execution',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'One row for each side of a trade or fulfillment that the firm holds - CAT buyDetails and sellDetails on a trade, clientDetails and firmDetails on a fulfillment; a trade between two of the firm orders has two rows'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Sides of a trade or fulfillment',
 'compression.codec' = 'zstd',
 'subject_area' = 'execution',
 'source_lineage' = ' section Execution Stage - execution_side'
);


-- ============================================================================
-- END OF FILE - 3 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 08_execution_model_delta.sql

-- @@@ Begin: 09_allocation_model_delta.sql
-- ============================================================================
-- File: 09_allocation_model_delta.sql
-- Purpose: Enterprise Allocation Stage Model (2 entities, Delta Lake)
-- Scope: Post-execution block allocation to customer accounts
-- CAT Events Covered: MEPA, MEAA, MOFA
-- FIX Messages: 35=J (AllocationInstruction), 35=P (AllocationInstructionAck)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 2: allocation (NEW)
-- Post-execution allocation of fills to client accounts
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS allocation (
 allocation_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 cat_event_type STRING NOT NULL COMMENT 'CAT event: MEPA (Post-Trade Allocation), MEAA (Allocation Accepted), MOFA (Manual Order Fulfillment Allocation)',
 execution_id STRING NOT NULL COMMENT 'FK to execution.execution_id - the block fill being allocated',
 order_event_id STRING NOT NULL COMMENT 'FK to order_event.order_event_id - the parent order',
 allocated_account_id STRING NOT NULL COMMENT 'FK to account.account_id - customer account receiving the allocation',
 allocated_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - party associated with the allocated account',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 allocated_quantity DECIMAL(18,4) NOT NULL COMMENT 'Quantity allocated to this account',
 allocated_price DECIMAL(18,8) NOT NULL COMMENT 'Allocation price (typically execution_price, sometimes average)',
 allocation_method STRING NOT NULL COMMENT 'PRO_RATA, MANUAL, ROUND_ROBIN, FILL_ORDER, PCT_BASED, QTY_BASED, EQUAL',
 allocation_status STRING NOT NULL COMMENT 'PENDING, CONFIRMED, REJECTED, AMENDED, CANCELLED',
 allocation_timestamp TIMESTAMP NOT NULL COMMENT 'When allocation was booked',
 settlement_date DATE COMMENT 'Contractual settlement date for this allocation (T+1 / T+2)',
 net_amount DECIMAL(18,4) COMMENT 'Net amount for this allocation (price × qty ± commission ± fees)',
 accrued_interest DECIMAL(18,4) COMMENT 'Accrued interest (for fixed income allocations)',
 commission_allocated DECIMAL(18,4) COMMENT 'Commission allocated to this account',
 regulatory_fee_allocated DECIMAL(18,4) COMMENT 'Regulatory fees allocated to this account',
 tid_type STRING COMMENT 'CAT TIDType field (Phase 2d): Trader / Investment Manager identifier',
 correspondent_crd STRING COMMENT 'CRD number of correspondent firm (for correspondent allocations)',
 new_order_fdid STRING COMMENT 'CAT newOrderFDID - FDID of the allocated account for CAIS linkage',
 allocation_instruction_id STRING COMMENT 'FK to allocation_instruction.instruction_id - which standing instruction drove this allocation (NULL for ad-hoc)',
 manual_flag BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'TRUE for MOFA manual allocations',
 affiliate_flag BOOLEAN COMMENT 'CAT affiliateFlag - TRUE if allocated account is an affiliate',
 event_date DATE NOT NULL COMMENT 'Partition key - derived from allocation_timestamp',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 allocation_key_date TIMESTAMP COMMENT 'Date and time the allocation ID was assigned - CAT allocationKeyDate',
 trade_date DATE COMMENT 'CAT tradeDate - the Trade Date of the orders being allocated (CAT IM Appendix D)',
 allocation_type STRING COMMENT 'CAT allocationType - the kind of account allocated to, as the order system holds it; allocation_method is how the split was worked out',
 allocation_instruction_time TIMESTAMP COMMENT 'CAT allocationInstructionTime - when the allocation instruction was received',
 cancel_timestamp TIMESTAMP COMMENT 'CAT cancelTimestamp - when the allocation was cancelled',
 prior_allocation_id STRING COMMENT 'FK to allocation.allocation_id - the allocation this one amends; gives CAT priorAllocationID and priorAllocationKeyDate',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Post-execution allocation - CAT MEPA/MEAA/MOFA + FIX 35=J; splits block fill across multiple customer accounts; captures Phase 2d TIDType, correspondent CRD, and new_order_fdid for CAIS linkage'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Allocations - MEPA/MEAA/MOFA + FIX 35=J',
 'compression.codec' = 'zstd',
 'subject_area' = 'allocation',
 'source_lineage' = ' section Allocation Stage - allocation'
);

-- Z-ORDER BY (execution_id, allocated_account_id, allocation_status)

-- ----------------------------------------------------------------------------
-- Entity 2 of 2: allocation_instruction (NEW)
-- Standing or one-time allocation rules - defines how block trades split
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS allocation_instruction (
 instruction_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 account_id STRING NOT NULL COMMENT 'FK to account.account_id - target account',
 party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - party owning the instruction',
 instrument_id STRING COMMENT 'FK to instrument.instrument_id - scope to specific instrument (NULL = all)',
 asset_class STRING COMMENT 'Scope to specific asset class (NULL = all)',
 allocation_rule STRING NOT NULL COMMENT 'PCT_BASED, QTY_BASED, EQUAL, PRO_RATA',
 target_percentage DECIMAL(8,4) COMMENT 'Target allocation percentage (0-1.0) when allocation_rule = PCT_BASED',
 target_quantity DECIMAL(18,4) COMMENT 'Target allocation quantity when allocation_rule = QTY_BASED',
 priority_rank INT COMMENT 'Priority order when multiple instructions apply (1 = highest)',
 min_allocation DECIMAL(18,4) COMMENT 'Minimum allocation quantity (otherwise skip)',
 max_allocation DECIMAL(18,4) COMMENT 'Maximum allocation quantity (cap)',
 instruction_type STRING COMMENT 'STANDING (reusable), ONE_TIME (single use), SPECIFIC_ORDER (tied to one order)',
 order_event_id STRING COMMENT 'FK to order_event.order_event_id - populated when instruction_type = SPECIFIC_ORDER',
 effective_date DATE NOT NULL COMMENT 'SCD2 effective date',
 end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',
 instruction_status STRING NOT NULL COMMENT 'ACTIVE, SUSPENDED, EXPIRED, CANCELLED',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Allocation instructions - standing or one-time rules that define how block trades are split across accounts; supports percentage-based, quantity-based, and equal allocations with priority ranking'
PARTITIONED BY (allocation_rule)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Allocation instructions - PCT/QTY/EQUAL rules',
 'compression.codec' = 'zstd',
 'subject_area' = 'allocation',
 'source_lineage' = ' section Allocation Stage - allocation_instruction'
);

-- Z-ORDER BY (account_id, party_role_id, instruction_status)

-- ============================================================================
-- END OF FILE - 2 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 09_allocation_model_delta.sql

-- @@@ Begin: 10_posttrade_model_delta.sql
-- ============================================================================
-- File: 10_posttrade_model_delta.sql
-- Purpose: Post-Trade Lifecycle Model - Confirmation/Clearing/Settlement (4 entities, Delta Lake)
-- Scope: trade_confirmation, clearing_record, settlement_instruction, settlement_obligation
-- FIX: 35=AK (Confirmation), 35=AU (ConfirmationAck)
-- Systems: DTCC CTM, Omgeo, SWIFT MT515, OCC, ICE Clear, CME, Euroclear, Clearstream, Fed
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 4: trade_confirmation (NEW)
-- Affirmation/confirmation between counterparties - DTCC CTM / Omgeo / manual
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS trade_confirmation (
 confirmation_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 allocation_id STRING NOT NULL COMMENT 'FK to allocation.allocation_id',
 execution_id STRING NOT NULL COMMENT 'FK to execution.execution_id',
 confirming_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - our side sending/receiving confirmation',
 counterparty_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - counterparty',
 confirmation_method STRING NOT NULL COMMENT 'DTCC_CTM, OMGEO, SWIFT_MT515, MANUAL, FIX, OASYS',
 confirmation_status STRING NOT NULL COMMENT 'UNCONFIRMED, AFFIRMED, DK (Don''t Know), DISPUTED, CANCELLED, MATCHED',
 sent_timestamp TIMESTAMP COMMENT 'When confirmation was sent to counterparty',
 received_timestamp TIMESTAMP COMMENT 'When confirmation was received from counterparty',
 affirmed_timestamp TIMESTAMP COMMENT 'When counterparty affirmed (T+0 / T+1 / T+2 for SEC Rule 15c6-2)',
 match_status STRING COMMENT 'MATCHED, UNMATCHED, ALLEGED (counterparty alleged but we have no record), DISPUTED',
 settlement_instruction_id STRING COMMENT 'FK to settlement_instruction.settlement_id - downstream SSI reference',
 confirmation_reference STRING COMMENT 'External confirmation reference (DTCC CTM TAID, Omgeo OASYS trade number)',
 mismatch_fields STRING COMMENT 'JSON array of fields with mismatches (quantity, price, settlement_date, etc.)',
 dispute_reason STRING COMMENT 'Reason when confirmation_status = DISPUTED',
 event_date DATE NOT NULL COMMENT 'Partition key',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Trade confirmation/affirmation between counterparties - DTCC CTM, Omgeo CTM, SWIFT MT515, FIX Confirmation 35=AK; drives SEC Rule 15c6-2 same-day affirmation tracking'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Trade confirmation - DTCC CTM/Omgeo/FIX',
 'compression.codec' = 'zstd',
 'subject_area' = 'posttrade',
 'source_lineage' = ' section Confirmation Stage - trade_confirmation'
);

-- Z-ORDER BY (allocation_id, confirmation_status, match_status)

-- ----------------------------------------------------------------------------
-- Entity 2 of 4: clearing_record (NEW)
-- CCP clearing - novation from bilateral to CCP-cleared
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS clearing_record (
 clearing_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 execution_id STRING NOT NULL COMMENT 'FK to execution.execution_id',
 allocation_id STRING COMMENT 'FK to allocation.allocation_id (NULL if clearing happens pre-allocation)',
 ccp_party_id STRING NOT NULL COMMENT 'FK to party.party_id - the CCP (e.g., OCC, ICE Clear, CME, LCH, DTCC-NSCC)',
 clearing_member_party_id STRING NOT NULL COMMENT 'FK to party.party_id - our clearing member (self-clearing) or our Futures Commission Merchant',
 clearing_status STRING NOT NULL COMMENT 'SUBMITTED, ACCEPTED, REJECTED, NOVATED, UNWOUND',
 clearing_timestamp TIMESTAMP NOT NULL COMMENT 'When trade was submitted to CCP',
 novation_timestamp TIMESTAMP COMMENT 'When CCP novated the trade (accepted and became legal counterparty)',
 netting_set_id STRING COMMENT 'FK to agreement_netting_set.netting_set_id - for SA-CCR capital',
 original_trade_id STRING COMMENT 'Bilateral trade reference before novation',
 cleared_trade_id STRING COMMENT 'CCP-assigned trade ID after novation',
 initial_margin DECIMAL(18,2) COMMENT 'Initial margin required by CCP at trade date',
 variation_margin DECIMAL(18,2) COMMENT 'Variation margin posted (daily P&L settlement)',
 default_fund_contribution DECIMAL(18,2) COMMENT 'Allocated default fund contribution (mutualized loss sharing)',
 clearing_fee DECIMAL(18,4) COMMENT 'CCP clearing fee',
 give_up_firm_id STRING COMMENT 'FK to party.party_id - give-up/carry firm (for executing broker -> clearing broker hand-offs)',
 clearing_status_reason STRING COMMENT 'Reason code when clearing_status = REJECTED',
 event_date DATE NOT NULL COMMENT 'Partition key',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'CCP clearing records - tracks novation from bilateral to CCP-cleared; supports OCC (options), ICE Clear (credit/IR), CME (futures), LCH (IRS/FX), DTCC-NSCC (equities CNS); captures IM/VM/default fund allocations'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'CCP clearing - novation + margin',
 'compression.codec' = 'zstd',
 'subject_area' = 'posttrade',
 'source_lineage' = ' section Clearing Stage - clearing_record'
);

-- Z-ORDER BY (execution_id, ccp_party_id, clearing_status)

-- ----------------------------------------------------------------------------
-- Entity 3 of 4: settlement_instruction (NEW)
-- Settlement instructions to custodian/CSD
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS settlement_instruction (
 settlement_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 allocation_id STRING NOT NULL COMMENT 'FK to allocation.allocation_id',
 clearing_id STRING COMMENT 'FK to clearing_record.clearing_id (NULL for bilateral OTC settlements)',
 settlement_type STRING NOT NULL COMMENT 'DVP (Delivery vs Payment), FOP (Free of Payment), DAP (Delivery against Payment), RVP (Receive vs Payment), RFP (Receive Free of Payment)',
 settlement_venue STRING NOT NULL COMMENT 'Settlement venue code of ref_settlement_venue: DTCC, EUROCLEAR, CLEARSTREAM, FED_RESERVE, CDS_CANADA, JASDEC, HKSCC',
 settlement_currency STRING NOT NULL COMMENT 'ISO 4217 settlement currency',
 settlement_amount DECIMAL(18,2) NOT NULL COMMENT 'Principal amount to settle',
 accrued_interest DECIMAL(18,4) COMMENT 'Accrued interest component (fixed income)',
 net_settlement_amount DECIMAL(18,2) COMMENT 'Net amount (principal + accrued ± fees)',
 settlement_date DATE NOT NULL COMMENT 'Contractual settlement date',
 actual_settlement_date DATE COMMENT 'Actual settlement date (may differ from contractual if failed)',
 settlement_status STRING NOT NULL COMMENT 'INSTRUCTED, MATCHED, SETTLING, SETTLED, FAILED, PARTIAL, CANCELLED',
 custodian_party_id STRING COMMENT 'FK to party.party_id - custodian (State Street, BNY Mellon, JPM Custody)',
 counterparty_custodian_party_id STRING COMMENT 'FK to party.party_id - counterparty custodian (for matching)',
 depository_account STRING COMMENT 'DTCC participant number / Euroclear account / Clearstream account',
 bic_code STRING COMMENT 'SWIFT BIC of custodian (ISO 9362)',
 failing_reason STRING COMMENT 'Reason code for failed settlements: LACK_OF_SECURITIES, LACK_OF_CASH, MISMATCHED_DATA, CP_INSTRUCTION_DELAYED',
 fails_penalty_amount DECIMAL(18,4) COMMENT 'CSDR penalty charge (for EU T2S fails)',
 event_date DATE NOT NULL COMMENT 'Partition key',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Settlement instructions to custodians/CSDs - DTCC, Euroclear, Clearstream, Fed; DVP/FOP/DAP/RVP; tracks SEC T+1 (2024), CSDR penalties, and settlement fails'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Settlement instructions - SSI to custodian/CSD',
 'compression.codec' = 'zstd',
 'subject_area' = 'posttrade',
 'source_lineage' = ' section Settlement Stage - settlement_instruction'
);

-- Z-ORDER BY (allocation_id, settlement_status, settlement_date)

-- ----------------------------------------------------------------------------
-- Entity 4 of 4: settlement_obligation (NEW)
-- Net settlement obligations after CNS netting (NSCC)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS settlement_obligation (
 obligation_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 netting_set_id STRING COMMENT 'FK to agreement_netting_set.netting_set_id (NULL for CNS which nets at CUSIP × account)',
 party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - party with the obligation',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 net_quantity DECIMAL(18,4) NOT NULL COMMENT 'Net quantity to deliver (positive) or receive (negative)',
 net_amount DECIMAL(18,2) NOT NULL COMMENT 'Net cash amount',
 settlement_date DATE NOT NULL COMMENT 'Settlement date for this netted obligation',
 obligation_status STRING NOT NULL COMMENT 'PENDING, NETTED, SETTLED, FAILED, SUBSTITUTED (stock loan substitution)',
 csd_reference STRING COMMENT 'CSD-assigned reference (DTC position movement ID, Euroclear/Clearstream transaction ref)',
 settlement_currency STRING COMMENT 'ISO 4217 currency',
 netting_cycle_id STRING COMMENT 'CNS/SDFS batch cycle identifier (e.g., NSCC end-of-day CNS cycle)',
 event_date DATE NOT NULL COMMENT 'Partition key',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Net settlement obligations - post-netting view at CSD level; supports CNS (NSCC continuous net settlement) and bilateral netting sets; drives custodian reconciliation'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Settlement obligations - CNS/netted',
 'compression.codec' = 'zstd',
 'subject_area' = 'posttrade',
 'source_lineage' = ' section Settlement Stage - settlement_obligation'
);

-- Z-ORDER BY (party_role_id, instrument_id, settlement_date, obligation_status)

-- ============================================================================
-- END OF FILE - 4 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 10_posttrade_model_delta.sql

-- @@@ Begin: 11_position_model_delta.sql
-- ============================================================================
-- File: 11_position_model_delta.sql
-- Purpose: Position Stage Model (2 entities, Delta Lake)
-- Scope: Point-in-time position snapshots and reconciliation breaks
-- Note: position is Gold-layer (computed from settlements, never directly
-- loaded); position_break is Silver-layer reconciliation output.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 2: position (NEW)
-- Point-in-time position snapshot - Gold-layer computed
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS position (
 position_id STRING NOT NULL COMMENT 'UUID v4 - Primary key (synthetic; or composite of account_id × instrument_id × position_date)',
 account_id STRING NOT NULL COMMENT 'FK to account.account_id',
 instrument_id STRING NOT NULL COMMENT 'FK to instrument.instrument_id',
 position_date DATE NOT NULL COMMENT 'As-of date for this position snapshot',
 quantity_long DECIMAL(18,4) NOT NULL DEFAULT 0 COMMENT 'Long quantity (positive)',
 quantity_short DECIMAL(18,4) NOT NULL DEFAULT 0 COMMENT 'Short quantity (positive magnitude of short)',
 net_quantity DECIMAL(18,4) NOT NULL COMMENT 'Net position: quantity_long - quantity_short',
 average_cost DECIMAL(18,8) COMMENT 'Average cost basis per unit (FIFO/LIFO/WAC per tax-lot accounting)',
 market_price DECIMAL(18,8) COMMENT 'Mark-to-market price on position_date',
 market_value DECIMAL(18,2) COMMENT 'Mark-to-market value: net_quantity × market_price',
 unrealized_pnl DECIMAL(18,2) COMMENT 'Unrealized P&L: (market_price - average_cost) × net_quantity',
 realized_pnl_daily DECIMAL(18,2) COMMENT 'Realized P&L for the day',
 realized_pnl_ytd DECIMAL(18,2) COMMENT 'Realized P&L year-to-date',
 accrued_interest DECIMAL(18,4) COMMENT 'Accrued interest (fixed income positions)',
 currency STRING COMMENT 'ISO 4217 position currency',
 position_source STRING NOT NULL COMMENT 'COMPUTED (derived from settlements), RECONCILED (matched to custodian), STATED (reported without verification)',
 custodian_party_id STRING COMMENT 'FK to party.party_id - custodian holding this position',
 reconciliation_status STRING COMMENT 'MATCHED, BROKEN, UNRECONCILED, IN_PROGRESS',
 last_reconciled_timestamp TIMESTAMP COMMENT 'When this position was last reconciled against custodian',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier (typically GOLD_PIPELINE)',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Point-in-time position snapshots - Gold-layer output computed from settlement records; never directly loaded; supports long/short quantity split, M2M, PnL decomposition, and custodian reconciliation status'
PARTITIONED BY (position_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Position snapshots - Gold-layer',
 'compression.codec' = 'zstd',
 'subject_area' = 'position',
 'source_lineage' = ' section Position Stage - position'
);

-- Z-ORDER BY (account_id, instrument_id)

-- ----------------------------------------------------------------------------
-- Entity 2 of 2: position_break (NEW)
-- Reconciliation breaks - internal vs. custodian/depot
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS position_break (
 break_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 position_id STRING NOT NULL COMMENT 'FK to position.position_id',
 custodian_quantity DECIMAL(18,4) COMMENT 'Quantity as reported by custodian/depot',
 internal_quantity DECIMAL(18,4) COMMENT 'Quantity as computed internally',
 break_quantity DECIMAL(18,4) COMMENT 'Difference: custodian_quantity - internal_quantity',
 custodian_value DECIMAL(18,2) COMMENT 'Market value as reported by custodian',
 internal_value DECIMAL(18,2) COMMENT 'Market value as computed internally',
 break_value DECIMAL(18,2) COMMENT 'Value break: custodian_value - internal_value',
 break_type STRING NOT NULL COMMENT 'QUANTITY, PRICE, SETTLEMENT_DATE, CURRENCY, ACCOUNT, INSTRUMENT_MAPPING, CORPORATE_ACTION',
 break_status STRING NOT NULL COMMENT 'OPEN, INVESTIGATING, RESOLVED, WRITTEN_OFF, AGED',
 break_detected_date DATE NOT NULL COMMENT 'Date the break was detected',
 resolution_date DATE COMMENT 'Date break was resolved',
 resolution_notes STRING COMMENT 'Free-text explanation of resolution',
 resolver_party_role_id STRING COMMENT 'FK to party_role.party_role_id - who resolved the break',
 aging_days INT COMMENT 'Days open (for aging reports; computed)',
 materiality STRING COMMENT 'LOW, MEDIUM, HIGH, CRITICAL - drives escalation',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Position reconciliation breaks - internal vs. custodian/depot; tracks quantity, price, settlement-date, currency, corporate-action and instrument-mapping breaks with aging and materiality'
PARTITIONED BY (break_detected_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Position breaks - reconciliation exceptions',
 'compression.codec' = 'zstd',
 'subject_area' = 'position',
 'source_lineage' = ' section Position Stage - position_break'
);

-- Z-ORDER BY (position_id, break_status, materiality)

-- ============================================================================
-- END OF FILE - 2 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 11_position_model_delta.sql

-- @@@ Begin: 12_operations_regulatory_model_delta.sql
-- ============================================================================
-- File: 12_operations_regulatory_model_delta.sql
-- Purpose: Operations + Expanded Regulatory Reporting Model (6 entities, Delta Lake)
-- Existing (retained from baseline; unchanged per):
-- error_correction, reporting_submission, clock_sync_audit
-- Net New:
-- regulatory_report, regulatory_hold, audit_trail_event
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 6: error_correction (EXISTING - retained from baseline)
-- Reference: ddl/CAT_PreTrade_DDL_DeltaLake.sql line 843
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS error_correction (
 correction_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 original_record_id STRING NOT NULL COMMENT 'record_id of the original event being corrected',
 correction_type STRING NOT NULL COMMENT 'REPAIR (fix fields), DELETE (remove record), REREPORT (resubmit)',
 original_event_type STRING NOT NULL COMMENT 'CAT event type of original record (e.g., MENO, MEOR)',
 corrected_fields STRING COMMENT 'JSON map of field -> {old_value, new_value} for REPAIR',
 correction_timestamp TIMESTAMP NOT NULL COMMENT 'When correction was made',
 reporter_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - firm making correction',
 correction_reason STRING COMMENT 'Reason for correction (e.g., Data Entry Error, System Error, Regulatory Requirement)',
 regulatory_deadline DATE COMMENT 'T+3 correction deadline per FINRA 4530',
 correction_date DATE NOT NULL COMMENT 'Partition key',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Error corrections - tracks corrections to reported events (retained unchanged per)'
PARTITIONED BY (correction_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Error corrections and restatements',
 'compression.codec' = 'zstd',
 'subject_area' = 'operations',
 'source_lineage' = 'baseline DDL retained per '
);

-- Z-ORDER BY (original_record_id, correction_timestamp)

-- ----------------------------------------------------------------------------
-- Entity 2 of 6: reporting_submission (EXISTING - retained from baseline)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS reporting_submission (
 submission_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 reporter_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - submitting firm',
 submission_date DATE NOT NULL COMMENT 'Partition key - date submitted to CAT',
 submission_type STRING NOT NULL COMMENT 'INITIAL, CORRECTION, RESUBMISSION, LATE, AMENDED',
 file_name STRING NOT NULL COMMENT 'Submitted file name (e.g., FIRM123_20260101_001.csv)',
 record_count INT NOT NULL COMMENT 'Total records in submission',
 accepted_count INT COMMENT 'Records accepted by CAT',
 rejected_count INT COMMENT 'Records rejected by CAT',
 warning_count INT COMMENT 'Records accepted with warnings',
 status STRING NOT NULL COMMENT 'PENDING, ACCEPTED, PARTIALLY_REJECTED, REJECTED, PROCESSING, FAILED',
 cat_feedback_id STRING COMMENT 'CAT processor feedback reference ID',
 submitted_timestamp TIMESTAMP COMMENT 'Actual submission time',
 acknowledged_timestamp TIMESTAMP COMMENT 'CAT acknowledgement time',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'CAT submissions - tracks all reporting batches to CAT (retained unchanged per)'
PARTITIONED BY (submission_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'CAT reporting submissions',
 'compression.codec' = 'zstd',
 'subject_area' = 'operations',
 'source_lineage' = 'baseline DDL retained per '
);

-- Z-ORDER BY (reporter_party_role_id, submission_date)

-- ----------------------------------------------------------------------------
-- Entity 3 of 6: clock_sync_audit (EXISTING - retained from baseline)
-- FINRA Rule 4590 clock synchronization
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS clock_sync_audit (
 audit_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id',
 system_name STRING NOT NULL COMMENT 'Name of the clock-synced system (e.g., OMS-PROD-01, TRADE-ENGINE-02)',
 sync_timestamp TIMESTAMP NOT NULL COMMENT 'Time of sync check - UTC',
 reference_source STRING NOT NULL COMMENT 'NTP server or NIST reference used',
 offset_ms DECIMAL(10,3) NOT NULL COMMENT 'Clock offset in milliseconds (positive = ahead, negative = behind)',
 tolerance_ms DECIMAL(10,3) NOT NULL DEFAULT 50.0 COMMENT 'Allowed tolerance in milliseconds (50ms per FINRA 4590 for electronic)',
 compliance_status STRING NOT NULL COMMENT 'COMPLIANT, NON_COMPLIANT, WARNING',
 sync_date DATE NOT NULL COMMENT 'Partition key',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Clock synchronization audit - FINRA Rule 4590 compliance (retained unchanged per)'
PARTITIONED BY (sync_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Clock sync audit - FINRA 4590',
 'compression.codec' = 'zstd',
 'subject_area' = 'operations',
 'source_lineage' = 'baseline DDL retained per '
);

-- Z-ORDER BY (party_role_id, sync_timestamp)

-- ----------------------------------------------------------------------------
-- Entity 4 of 6: regulatory_report (NEW)
-- Cross-regime regulatory report tracking - CAT, OATS, TRF, APA, ARM, EMIR, MiFIR
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory_report (
 report_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 report_type STRING NOT NULL COMMENT 'CAT, OATS (legacy), TRF, APA, ARM, EMIR, MiFIR, SFTR, CFTC_SWAP, 13F, 13H, BLUESHEETS',
 regime STRING NOT NULL COMMENT 'SEC, FINRA, ESMA, FCA, BaFin, CFTC, MAS, HKMA, ASIC, FSA',
 submission_id STRING COMMENT 'FK to reporting_submission.submission_id (if linked to a batch)',
 reporting_party_role_id STRING NOT NULL COMMENT 'FK to party_role.party_role_id - reporting firm',
 report_reference STRING NOT NULL COMMENT 'Report reference number / UTI (Unique Transaction Identifier)',
 report_status STRING NOT NULL COMMENT 'GENERATED, SUBMITTED, ACCEPTED, PARTIALLY_ACCEPTED, REJECTED, CORRECTED, AMENDED, WITHDRAWN',
 generation_timestamp TIMESTAMP NOT NULL COMMENT 'When report was generated',
 submission_timestamp TIMESTAMP COMMENT 'When report was submitted to regulator/TR',
 acknowledgement_timestamp TIMESTAMP COMMENT 'When regulator/TR acknowledged',
 rejection_reason STRING COMMENT 'Reason for rejection (regulator-specific error codes)',
 trade_repository STRING COMMENT 'TR identifier: DTCC_GTR, CME_TR, UnaVista, REGIS-TR (for EMIR/SFTR)',
 record_count INT COMMENT 'Number of events/trades in this report',
 related_entity_type STRING COMMENT 'ORDER, EXECUTION, ALLOCATION, POSITION, HOLDING - what kind of activity is being reported',
 event_date DATE NOT NULL COMMENT 'Partition key - business date covered by report',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Cross-regime regulatory reports - CAT, TRF, APA, ARM (MiFIR), EMIR, SFTR, CFTC Swap Data, 13F/13H, Blue Sheets; unified tracking across regimes for status, acknowledgements, and amendments'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Regulatory reports - cross-regime',
 'compression.codec' = 'zstd',
 'subject_area' = 'regulatory',
 'source_lineage' = ' section Expanded Regulatory Reporting - regulatory_report'
);

-- Z-ORDER BY (report_type, report_status, reporting_party_role_id)

-- ----------------------------------------------------------------------------
-- Entity 5 of 6: regulatory_hold (NEW)
-- Regulatory hold/freeze - litigation, exam, investigation, sanction
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory_hold (
 hold_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 hold_type STRING NOT NULL COMMENT 'LITIGATION, EXAM, INVESTIGATION, SANCTION, OFAC, AML, MARKET_ABUSE, TAX_SEIZURE',
 order_event_id STRING COMMENT 'FK to order_event.order_event_id (scope to specific order)',
 execution_id STRING COMMENT 'FK to execution.execution_id (scope to specific fill)',
 account_id STRING COMMENT 'FK to account.account_id (scope to full account)',
 party_id STRING COMMENT 'FK to party.party_id (scope to full party / counterparty)',
 instrument_id STRING COMMENT 'FK to instrument.instrument_id (scope to specific security)',
 hold_start_date DATE NOT NULL COMMENT 'Effective start date of hold',
 hold_end_date DATE COMMENT 'Effective end date (NULL = indefinite)',
 hold_reason STRING NOT NULL COMMENT 'Free-text reason / legal case reference',
 regulator_code STRING COMMENT 'Issuing regulator: SEC, FINRA, DOJ, CFTC, OFAC, IRS, HMRC, ESMA, FCA',
 case_number STRING COMMENT 'Regulator case / exam / litigation reference number',
 hold_status STRING NOT NULL COMMENT 'ACTIVE, RELEASED, EXPIRED, APPEALED, PENDING',
 released_date DATE COMMENT 'When hold was released (NULL if still active)',
 released_by_party_role_id STRING COMMENT 'FK to party_role.party_role_id - who released',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Regulatory holds/freezes - litigation holds, regulatory exams, investigations, sanctions, OFAC, AML freezes, market-abuse suspensions, tax seizures; scoped at order/execution/account/party/instrument level'
PARTITIONED BY (hold_type)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Regulatory holds - litigation/exam/investigation/sanction',
 'compression.codec' = 'zstd',
 'subject_area' = 'regulatory',
 'source_lineage' = ' section Expanded Regulatory Reporting - regulatory_hold'
);

-- Z-ORDER BY (hold_status, hold_type, regulator_code)

-- ----------------------------------------------------------------------------
-- Entity 6 of 6: audit_trail_event (NEW)
-- Unified audit trail - all state changes across lifecycle entities (append-only)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_trail_event (
 audit_event_id STRING NOT NULL COMMENT 'UUID v4 - Primary key',
 entity_type STRING NOT NULL COMMENT 'ORDER_REQUEST, ORDER, ORDER_ROUTE, ORDER_MODIFICATION, EXECUTION, ALLOCATION, CONFIRMATION, CLEARING, SETTLEMENT, POSITION, PARTY, INSTRUMENT, AGREEMENT',
 entity_id STRING NOT NULL COMMENT 'ID of the entity row being changed (polymorphic - joins via entity_type)',
 event_type STRING NOT NULL COMMENT 'CREATE, UPDATE, STATUS_CHANGE, CANCEL, AMEND, DELETE, APPROVE, REJECT',
 field_name STRING COMMENT 'Name of the field that changed (NULL for CREATE / DELETE)',
 old_value STRING COMMENT 'Previous value (stringified; NULL for CREATE)',
 new_value STRING COMMENT 'New value (stringified; NULL for DELETE)',
 changed_by_party_role_id STRING COMMENT 'FK to party_role.party_role_id - who made the change',
 changed_by_user_id STRING COMMENT 'System user ID (if differs from party_role_id - e.g., batch jobs)',
 change_timestamp TIMESTAMP NOT NULL COMMENT 'When the change occurred (microsecond precision)',
 change_source STRING NOT NULL COMMENT 'SYSTEM (automated), USER (manual), ALGO (algorithmic), COMPLIANCE (override), EXTERNAL (counterparty), RECONCILIATION',
 change_reason STRING COMMENT 'Optional free-text reason',
 correlation_id STRING COMMENT 'Groups related audit events (e.g., a single business transaction generates multiple entity changes)',
 source_system STRING COMMENT 'Originating system (OMS, SETTLEMENT_ENGINE, ACCOUNT_MGMT)',
 event_date DATE NOT NULL COMMENT 'Partition key - derived from change_timestamp',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Unified audit trail - all state changes across all lifecycle entities; append-only; supports SOX, SEC Rule 17a-4, MiFID II record-keeping, and forensic investigation via correlation_id'
PARTITIONED BY (event_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Unified audit trail - append-only',
 'compression.codec' = 'zstd',
 'subject_area' = 'regulatory',
 'source_lineage' = ' section Expanded Regulatory Reporting - audit_trail_event'
);

-- Z-ORDER BY (entity_type, entity_id, change_timestamp)

-- ============================================================================
-- END OF FILE - 6 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 12_operations_regulatory_model_delta.sql

-- @@@ Begin: 13_reference_tables_delta.sql
-- ============================================================================
-- File: 13_reference_tables_delta.sql
-- Purpose: Enterprise Reference Tables (16 entities, Delta Lake)
-- Scope: Enum enforcement + ISO/industry standard code tables
-- Pattern: All ref_* tables share common shape: code, name, description,
-- category, effective_start_date, effective_end_date, is_active,
-- source_authority, source_version, last_updated_date, record_source,
-- load_date. PK = ({name}_code, effective_start_date).
-- Note: All VARCHAR converted to STRING for Delta. All ref tables use
-- subject_area='reference' and partitioned by effective_start_date
-- (monotonic, low-cardinality growth -> efficient pruning).
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Entity 1 of 16: ref_cat_event_type
-- FINRA CAT 99-event taxonomy (CAT IM v4.1.0r15)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_cat_event_type (
 cat_event_type_code STRING NOT NULL COMMENT 'CAT event code (e.g. MEIR, MOIR, MENO, MEOT, MEQS, MEPA)',
 cat_event_type_name STRING NOT NULL COMMENT 'Human-readable event name',
 cat_event_type_description STRING COMMENT 'Full description of the CAT event and triggering conditions',
 category STRING COMMENT 'Event category as in primary-sources/cat_im_event_types.csv: EQUITY_ORDER, EQUITY_QUOTE, EQUITY_EXECUTION, EQUITY_ALLOCATION, SIMPLE_OPTION, SIMPLE_OPTION_QUOTE, SIMPLE_OPTION_EXECUTION, SIMPLE_OPTION_ALLOCATION, MULTILEG_OPTION, MULTILEG_OPTION_QUOTE',
 lifecycle_stage STRING COMMENT 'PRE_TRADE, ORDER, EXECUTION, POST_TRADE',
 phase STRING COMMENT 'Lifecycle phase as in primary-sources/cat_im_event_types.csv: ORDER, CHILD_ORDER, ROUTING, INTERNAL_ROUTE, MODIFICATION, QUOTE, EXECUTION, FULFILLMENT, POST_TRADE, LIFECYCLE',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date (SCD2)',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date (SCD2)',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'FINRA_CAT' COMMENT 'Authority publishing this code',
 source_version STRING COMMENT 'Version of source specification (e.g. v4.1.0r15)',
 last_updated_date DATE COMMENT 'Last update from source',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date into this table',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'FINRA CAT 99-event taxonomy (CAT IM v4.1.0r15) reference - all CAT event codes - source of truth: primary-sources/cat_im_event_types.csv (MEIR, MOIR, MENO, MONO, MEOA, MEOC, MEOT (Trade) and MEOTS (Trade Supplement), MEOTS, MEOF, MEQR, MEQS, MEPA, MEAA, MOOT, Section 5.2 multi-leg events, etc.); enforces cat_event_type enum in order_event, execution, allocation, quote_event, order_request'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'CAT event type reference - 99 events',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_cat_event_type'
);

-- Z-ORDER BY (cat_event_type_code, category)

-- ----------------------------------------------------------------------------
-- Entity 2 of 16: ref_mic
-- ISO 10383 Market Identifier Codes (~3000 entries)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_mic (
 mic_code STRING NOT NULL COMMENT 'ISO 10383 MIC code (4 chars)',
 mic_name STRING NOT NULL COMMENT 'Market name',
 mic_description STRING COMMENT 'Market description and scope',
 category STRING COMMENT 'Market category: OPRT (operating MIC), SGMT (segment MIC)',
 operating_mic STRING COMMENT 'Parent operating MIC (for segment MICs)',
 market_category_code STRING COMMENT 'NSPD, EXCH, OTHR, SINT, ATSS, APPA, RMKT, MLTF, OTHR',
 acronym STRING COMMENT 'Short acronym for the market',
 country_code STRING COMMENT 'ISO 3166-1 alpha-2 country code',
 city STRING COMMENT 'City of the market',
 website_url STRING COMMENT 'Official market website',
 status STRING COMMENT 'ACTIVE, DELETED, MODIFIED, EXPIRED',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'ISO_10383' COMMENT 'ISO Standards Organization',
 source_version STRING COMMENT 'ISO 10383 version (year-month)',
 last_updated_date DATE COMMENT 'Last monthly ISO update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'ISO 10383 Market Identifier Codes - all operating and segment MICs globally; enforces venue.mic_code, last_market, execution_venue_id lookup, and all *.mic_code references across the model'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'MIC reference - ISO 10383',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_mic'
);

-- Z-ORDER BY (mic_code, country_code, status)

-- ----------------------------------------------------------------------------
-- Entity 3 of 16: ref_country
-- ISO 3166-1 country codes (~249 entries)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_country (
 country_code STRING NOT NULL COMMENT 'ISO 3166-1 alpha-2 code (2 chars)',
 country_name STRING NOT NULL COMMENT 'Official country short name',
 country_description STRING COMMENT 'Full official country name',
 category STRING COMMENT 'Region: AMERICAS, EMEA, APAC, AFRICA',
 alpha_3_code STRING COMMENT 'ISO 3166-1 alpha-3 code (3 chars)',
 numeric_code STRING COMMENT 'ISO 3166-1 numeric code (3 digits)',
 iso_region STRING COMMENT 'ISO region classification',
 un_region STRING COMMENT 'UN M49 region',
 is_eu_member BOOLEAN COMMENT 'EU member state flag',
 is_oecd_member BOOLEAN COMMENT 'OECD member flag',
 is_fatf_member BOOLEAN COMMENT 'FATF member flag (AML)',
 is_sanctioned BOOLEAN COMMENT 'OFAC-sanctioned jurisdiction flag',
 primary_currency STRING COMMENT 'ISO 4217 primary currency',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'ISO_3166' COMMENT 'ISO',
 source_version STRING COMMENT 'ISO 3166 version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'ISO 3166-1 country codes - alpha-2, alpha-3, numeric; enforces legal_entity.incorporation_country, party_address.country_code, ref_tax_jurisdiction.country_code, and all country references; includes sanctions/AML compliance flags'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Country reference - ISO 3166-1',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_country'
);

-- Z-ORDER BY (country_code, category, is_sanctioned)

-- ----------------------------------------------------------------------------
-- Entity 4 of 16: ref_currency
-- ISO 4217 currency codes (~180 entries)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_currency (
 currency_code STRING NOT NULL COMMENT 'ISO 4217 currency code (3 chars)',
 currency_name STRING NOT NULL COMMENT 'Currency name',
 currency_description STRING COMMENT 'Full description',
 category STRING COMMENT 'FIAT, CRYPTO, PRECIOUS_METAL, FUND, OTHER',
 numeric_code STRING COMMENT 'ISO 4217 numeric code (3 digits)',
 minor_unit INT COMMENT 'Number of decimal places (e.g. 2 for USD, 0 for JPY)',
 symbol STRING COMMENT 'Currency symbol (e.g. $, €, ¥)',
 country_code STRING COMMENT 'ISO 3166 code of issuing country',
 is_g10 BOOLEAN COMMENT 'G10 currency flag (major liquid pair)',
 is_cls_eligible BOOLEAN COMMENT 'CLS-settled currency flag',
 is_crypto BOOLEAN COMMENT 'Cryptocurrency flag',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'ISO_4217' COMMENT 'ISO',
 source_version STRING COMMENT 'ISO 4217 version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'ISO 4217 currency codes - fiat, crypto, precious metals, funds; enforces all *.currency columns (settlement_currency, position_currency, trade_currency, notional_currency, collateral_currency); tracks CLS-eligibility and G10 status'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Currency reference - ISO 4217',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_currency'
);

-- Z-ORDER BY (currency_code, category, is_g10)

-- ----------------------------------------------------------------------------
-- Entity 5 of 16: ref_cfi_category
-- ISO 10962 CFI codes (~6 top-level categories, ~1000 full codes)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_cfi_category (
 cfi_code STRING NOT NULL COMMENT 'ISO 10962 CFI code (6 chars)',
 cfi_name STRING NOT NULL COMMENT 'Instrument classification name',
 cfi_description STRING COMMENT 'Full description',
 category STRING COMMENT 'Top-level category: E (Equities), D (Debt), R (Rights), O (Options), F (Futures), S (Swaps), H (Non-listed), I (Spot), J (Forwards), K (Strategies), L (Financing), M (Others)',
 subcategory STRING COMMENT 'Second-level group',
 attribute_1 STRING COMMENT 'CFI attribute 1 (voting rights / type)',
 attribute_2 STRING COMMENT 'CFI attribute 2 (ownership / guarantee)',
 attribute_3 STRING COMMENT 'CFI attribute 3 (payment status / interest)',
 attribute_4 STRING COMMENT 'CFI attribute 4 (form / redemption)',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'ISO_10962' COMMENT 'ISO',
 source_version STRING COMMENT 'ISO 10962 version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'ISO 10962 CFI (Classification of Financial Instruments) codes - 6-character codes classifying every instrument by category, group, and 4 attributes; enforces instrument_classification.cfi_code across all equity/debt/derivative/fund instruments'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'CFI reference - ISO 10962',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_cfi_category'
);

-- Z-ORDER BY (cfi_code, category, subcategory)

-- ----------------------------------------------------------------------------
-- Entity 6 of 16: ref_entity_legal_form
-- ISO 20275 Entity Legal Forms (ELF) (~3000 entries)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_entity_legal_form (
 elf_code STRING NOT NULL COMMENT 'ISO 20275 ELF code (4 chars)',
 elf_name STRING NOT NULL COMMENT 'Legal form name (e.g. Limited Liability Company)',
 elf_description STRING COMMENT 'Full description',
 category STRING COMMENT 'CORPORATE, PARTNERSHIP, FUND, TRUST, GOVERNMENT, INDIVIDUAL',
 country_code STRING COMMENT 'ISO 3166-1 country of jurisdiction',
 local_name STRING COMMENT 'Local-language legal form name',
 local_name_language STRING COMMENT 'ISO 639 language of local_name',
 abbreviation STRING COMMENT 'Abbreviated form (e.g. LLC, GmbH, SA, SARL)',
 is_regulated_entity BOOLEAN COMMENT 'Regulated entity flag',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'ISO_20275' COMMENT 'ISO / GLEIF',
 source_version STRING COMMENT 'ISO 20275 version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'ISO 20275 Entity Legal Forms - LLC, Corp, GmbH, SARL, PLC, LP, Trust, etc.; maintained by GLEIF; enforces legal_entity.entity_legal_form across all legal entities'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Entity legal form reference - ISO 20275',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_entity_legal_form'
);

-- Z-ORDER BY (elf_code, country_code, category)

-- ----------------------------------------------------------------------------
-- Entity 7 of 16: ref_order_type
-- FIX tag 40 OrdType enum
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_order_type (
 order_type_code STRING NOT NULL COMMENT 'Order type code (e.g. MARKET, LIMIT, STOP, STOP_LIMIT)',
 order_type_name STRING NOT NULL COMMENT 'Order type name',
 order_type_description STRING COMMENT 'Full description',
 category STRING COMMENT 'SIMPLE, CONDITIONAL, PEGGED, ALGO, DISCRETIONARY',
 fix_tag_40_value STRING COMMENT 'FIX tag 40 enum value (1=Market, 2=Limit, 3=Stop, 4=StopLimit, etc.); source_version gives the FIX version that has the value',
 requires_price BOOLEAN COMMENT 'Requires a price field',
 requires_stop_price BOOLEAN COMMENT 'Requires a stop price',
 is_algo_order BOOLEAN COMMENT 'Algorithmic order flag',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'FIX_PROTOCOL' COMMENT 'FIX Protocol Ltd.',
 source_version STRING COMMENT 'FIX version (4.2, 4.4, 5.0 SP2)',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'FIX tag 40 OrdType enumeration - MARKET, LIMIT, STOP, STOP_LIMIT, MARKET_ON_CLOSE, LIMIT_ON_CLOSE, WITH_OR_WITHOUT, PEGGED, PREVIOUSLY_QUOTED, PREVIOUSLY_INDICATED, FUNARI, MARKET_IF_TOUCHED, NEXT_FUND_VALUATION_POINT, etc.; enforces order_event.order_type'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Order type reference - FIX tag 40',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_order_type'
);

-- Z-ORDER BY (order_type_code, category)

-- ----------------------------------------------------------------------------
-- Entity 8 of 16: ref_time_in_force
-- FIX tag 59 TimeInForce enum
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_time_in_force (
 tif_code STRING NOT NULL COMMENT 'Time-in-force code (e.g. DAY, GTC, IOC, FOK, GTD, GTX, AT_OPEN, AT_CLOSE)',
 tif_name STRING NOT NULL COMMENT 'Time-in-force name',
 tif_description STRING COMMENT 'Full description',
 category STRING COMMENT 'SESSION, EXTENDED, CONDITIONAL, OPEN_ENDED',
 fix_tag_59_value STRING COMMENT 'FIX tag 59 enum value (0=Day, 1=GTC, 2=AtOpen, 3=IOC, 4=FOK, 5=GTX, 6=GTD, 7=AtClose)',
 requires_expire_date BOOLEAN COMMENT 'TRUE for GTD (requires ExpireDate tag 432)',
 auto_cancels_intraday BOOLEAN COMMENT 'TRUE for DAY / IOC / FOK',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'FIX_PROTOCOL' COMMENT 'FIX Protocol Ltd.',
 source_version STRING COMMENT 'FIX version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'FIX tag 59 TimeInForce enumeration - DAY, GTC (Good-Till-Cancel), IOC (Immediate-Or-Cancel), FOK (Fill-Or-Kill), GTD (Good-Till-Date), GTX (Good-Till-Crossing), AT_OPEN, AT_CLOSE; enforces order_event.time_in_force'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Time-in-force reference - FIX tag 59',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_time_in_force'
);

-- Z-ORDER BY (tif_code, category)

-- ----------------------------------------------------------------------------
-- Entity 9 of 16: ref_handling_instruction
-- FIX tag 21 HandlInst enum
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_handling_instruction (
 handling_instruction_code STRING NOT NULL COMMENT 'Handling instruction code',
 handling_instruction_name STRING NOT NULL COMMENT 'Name (e.g. AUTOMATED_PRIVATE, AUTOMATED_PUBLIC, MANUAL)',
 handling_instruction_description STRING COMMENT 'Full description',
 category STRING COMMENT 'AUTOMATED, MANUAL, WORKED',
 fix_tag_21_value STRING COMMENT 'FIX tag 21 enum value (1=Automated_Private_NoBroker, 2=Automated_Public_BrokerIntervention, 3=Manual)',
 requires_manual_intervention BOOLEAN COMMENT 'Requires broker intervention',
 triggers_cat_moot BOOLEAN COMMENT 'TRUE for MANUAL (triggers MOOT/MOFA CAT events)',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'FIX_PROTOCOL' COMMENT 'FIX Protocol Ltd.',
 source_version STRING COMMENT 'FIX version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'FIX tag 21 HandlInst enumeration - AUTOMATED_PRIVATE (no broker intervention), AUTOMATED_PUBLIC (broker intervention OK), MANUAL (requires human handling, triggers MOOT/MOFA); enforces order_event.order_handling_instruction'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Handling instruction reference - FIX tag 21',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_handling_instruction'
);

-- Z-ORDER BY (handling_instruction_code, category)

-- ----------------------------------------------------------------------------
-- Entity 10 of 16: ref_party_role
-- Party role taxonomy (ISSUER, CUSTOMER, BROKER, CCP, CUSTODIAN, etc.)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_party_role (
 party_role_code STRING NOT NULL COMMENT 'Party role code',
 party_role_name STRING NOT NULL COMMENT 'Role name',
 party_role_description STRING COMMENT 'Full description',
 category STRING COMMENT 'ISSUER, INVESTOR, INTERMEDIARY, INFRASTRUCTURE, REGULATOR',
 regulatory_capacity STRING COMMENT 'Capacity classification: PRINCIPAL, AGENCY, RISKLESS_PRINCIPAL, FIDUCIARY',
 requires_lei BOOLEAN COMMENT 'LEI required for this role (e.g. counterparty for EMIR/MiFIR reporting)',
 requires_crd BOOLEAN COMMENT 'CRD required (broker-dealer)',
 is_regulated_role BOOLEAN COMMENT 'Regulated role flag',
 fix_party_role_value STRING COMMENT 'FIX tag 452 PartyRole enum value (1=ExecutingFirm, 2=BrokerOfCredit, 3=ClientID, 11=OrderOriginationTrader, 12=ExecutingTrader, 13=OrderOriginationFirm, 22=EnteringFirm, 24=CustomerAccount, 38=PositionAccount, 44=RegulatoryAgency, 62=ClearingOrganization, 66=ClearingAccount, 83=ConfirmingParty, etc.)',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'INTERNAL_TAXONOMY' COMMENT 'Internal party role taxonomy (aligned with FIX 452)',
 source_version STRING COMMENT 'Taxonomy version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Party role taxonomy - CUSTOMER, ISSUER, BROKER_DEALER, INVESTMENT_MANAGER, CUSTODIAN, CCP, CLEARING_MEMBER, SWAP_DEALER, MARKET_MAKER, PRIME_BROKER, REGULATOR, etc.; enforces party_role.role_type and all *_party_role_id references'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Party role reference - FIX tag 452 aligned',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_party_role'
);

-- Z-ORDER BY (party_role_code, category)

-- ----------------------------------------------------------------------------
-- Entity 11 of 16: ref_instrument_type
-- Instrument type taxonomy (COMMON_STOCK, CORPORATE_BOND, FUTURE, OPTION, etc.)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_instrument_type (
 instrument_type_code STRING NOT NULL COMMENT 'Instrument type code',
 instrument_type_name STRING NOT NULL COMMENT 'Instrument type name',
 instrument_type_description STRING COMMENT 'Full description',
 category STRING COMMENT 'EQUITY, DEBT, DERIVATIVE, FUND, FOREX, COMMODITY, CRYPTO, STRUCTURED_PRODUCT',
 asset_class STRING COMMENT 'EQUITY, FIXED_INCOME, FX, COMMODITY, CRYPTO, RATES, CREDIT, EQUITY_DERIVATIVE',
 cfi_category_prefix STRING COMMENT 'Top-level ISO 10962 CFI prefix (E/D/R/O/F/S/H/I/J/K/L/M)',
 is_listed BOOLEAN COMMENT 'Exchange-listed flag',
 is_cleared BOOLEAN COMMENT 'CCP-cleared flag',
 is_otc BOOLEAN COMMENT 'OTC flag',
 supports_fractional BOOLEAN COMMENT 'Supports fractional trading',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'INTERNAL_TAXONOMY' COMMENT 'Internal instrument taxonomy (aligned with ISO 10962)',
 source_version STRING COMMENT 'Taxonomy version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Instrument type taxonomy - COMMON_STOCK, PREFERRED_STOCK, ADR, ETF, CORPORATE_BOND, GOVERNMENT_BOND, MUNICIPAL_BOND, FUTURE, OPTION, SWAP, FORWARD, FX_SPOT, FX_SWAP, REPO, TBA, STRUCTURED_NOTE, CRYPTO_SPOT, CRYPTO_DERIVATIVE, MUTUAL_FUND, HEDGE_FUND; enforces instrument.instrument_type'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Instrument type reference',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_instrument_type'
);

-- Z-ORDER BY (instrument_type_code, category, asset_class)

-- ----------------------------------------------------------------------------
-- Entity 12 of 16: ref_day_count
-- Day count conventions (ACT/360, 30/360, ACT/ACT, etc.)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_day_count (
 day_count_code STRING NOT NULL COMMENT 'Day count convention code (e.g. ACT_360, ACT_365, 30_360, ACT_ACT_ISDA)',
 day_count_name STRING NOT NULL COMMENT 'Convention name',
 day_count_description STRING COMMENT 'Full description of the calculation method',
 category STRING COMMENT 'ACTUAL, 30_360, BUSINESS_252',
 isda_code STRING COMMENT 'ISDA day count code (e.g. ACT/360, 30/360 German, ACT/ACT.ICMA)',
 fpml_code STRING COMMENT 'FpML scheme code',
 numerator_method STRING COMMENT 'ACTUAL, 30, 30E, 30U',
 denominator_method STRING COMMENT '360, 365, 365.25, ACTUAL',
 typical_usage STRING COMMENT 'Typical market usage (e.g. USD money market, EUR swaps, UK gilts)',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'ISDA' COMMENT 'ISDA / ICMA',
 source_version STRING COMMENT 'ISDA definitions version (2006, 2021)',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Day count conventions - ACT/360, ACT/365, 30/360 (Bond Basis), 30E/360 (Eurobond), ACT/ACT ISDA, ACT/ACT ICMA, BUS/252 (Brazilian); enforces day_count on bond, loan, swap, accrual computations'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Day count reference - ISDA',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_day_count'
);

-- Z-ORDER BY (day_count_code, category)

-- ----------------------------------------------------------------------------
-- Entity 13 of 16: ref_settlement_venue
-- Settlement venues (DTCC, Euroclear, Clearstream, Fed, CDS, JASDEC)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_settlement_venue (
 settlement_venue_code STRING NOT NULL COMMENT 'Settlement venue code',
 settlement_venue_name STRING NOT NULL COMMENT 'Venue name (e.g. DTCC, EUROCLEAR, CLEARSTREAM, FED, CDS, JASDEC)',
 settlement_venue_description STRING COMMENT 'Full description',
 category STRING COMMENT 'CSD (Central Securities Depository), ICSD (International CSD), CCP, CASH_CSD',
 country_code STRING COMMENT 'ISO 3166 country code',
 currency_code STRING COMMENT 'Primary settlement currency',
 bic_code STRING COMMENT 'ISO 9362 BIC/SWIFT code',
 supports_dvp BOOLEAN COMMENT 'DVP (Delivery vs Payment) settlement',
 supports_fop BOOLEAN COMMENT 'FOP (Free of Payment) settlement',
 supports_cns BOOLEAN COMMENT 'CNS (Continuous Net Settlement) - NSCC only',
 t_plus_standard INT COMMENT 'Standard T+n settlement cycle (1 for US post-May-2024)',
 operating_hours_utc STRING COMMENT 'Operating hours in UTC',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'INTERNAL_TAXONOMY' COMMENT 'Internal settlement venue taxonomy',
 source_version STRING COMMENT 'Taxonomy version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Settlement venue reference - CSDs and ICSDs (DTCC, EUROCLEAR, CLEARSTREAM, FED_RESERVE, CDS_CANADA, JASDEC, HKSCC, KSEI, NSDL, ESES), CCPs (NSCC, OCC, ICE_CLEAR, LCH, CME_CLEARING, FICC); enforces settlement_instruction.settlement_venue'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Settlement venue reference',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_settlement_venue'
);

-- Z-ORDER BY (settlement_venue_code, country_code, category)

-- ----------------------------------------------------------------------------
-- Entity 14 of 16: ref_regulator
-- Global regulators (SEC, FINRA, ESMA, FCA, MAS, HKMA, JFSA, CFTC, OCC)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_regulator (
 regulator_code STRING NOT NULL COMMENT 'Regulator code (e.g. SEC, FINRA, CFTC, OCC, ESMA, FCA, BaFin, MAS, HKMA, JFSA, ASIC, OSC, CSA)',
 regulator_name STRING NOT NULL COMMENT 'Regulator full name',
 regulator_description STRING COMMENT 'Full description',
 category STRING COMMENT 'SECURITIES, BANKING, COMMODITIES, INSURANCE, AML, DATA_PROTECTION',
 country_code STRING COMMENT 'ISO 3166 country code',
 jurisdiction_scope STRING COMMENT 'NATIONAL, FEDERAL, STATE, SUPRANATIONAL',
 primary_statute STRING COMMENT 'Primary governing statute (e.g. Exchange Act 1934, MiFID II, Dodd-Frank)',
 reporting_regimes STRING COMMENT 'Comma-separated regimes administered (e.g. CAT,TRF,BLUESHEETS,13F,13H)',
 lei_required BOOLEAN COMMENT 'Requires LEI for reporting entities',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'INTERNAL_TAXONOMY' COMMENT 'Internal regulator taxonomy',
 source_version STRING COMMENT 'Taxonomy version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Regulator reference - SEC, FINRA, CFTC, OCC, ESMA, FCA, BaFin, AMF, MAS, HKMA, JFSA, ASIC, OSC, CSA, CNMV, Consob, AFM; enforces party_regulatory_status.regulator_code and regulatory_hold.regulator_code'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Regulator reference',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_regulator'
);

-- Z-ORDER BY (regulator_code, country_code, category)

-- ----------------------------------------------------------------------------
-- Entity 15 of 16: ref_credit_rating_scale
-- Credit rating scales (S&P, Moody's, Fitch, DBRS)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_credit_rating_scale (
 credit_rating_code STRING NOT NULL COMMENT 'Credit rating code (e.g. AAA, AA+, Baa1, BBB-, C, D)',
 credit_rating_name STRING NOT NULL COMMENT 'Rating name',
 credit_rating_description STRING COMMENT 'Full description of credit quality',
 category STRING COMMENT 'INVESTMENT_GRADE, HIGH_YIELD, DEFAULTED, NOT_RATED',
 rating_agency STRING NOT NULL COMMENT 'Rating agency: SP (S&P), MOODYS, FITCH, DBRS, JCR, R_AND_I, SCOPE, KROLL',
 agency_scale STRING NOT NULL COMMENT 'LONG_TERM, SHORT_TERM, ISSUER, ISSUE, RECOVERY',
 numeric_equivalent INT COMMENT 'Internal numeric equivalent (1=AAA, descending)',
 basel_risk_weight DECIMAL(8,4) COMMENT 'Basel III standardized risk weight (0.0-1.5)',
 default_probability DECIMAL(10,8) COMMENT 'Historical 1-year cumulative default probability',
 is_investment_grade BOOLEAN COMMENT 'Investment grade flag (AAA-BBB- / Aaa-Baa3)',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL COMMENT 'Rating agency (SP, MOODYS, FITCH, DBRS)',
 source_version STRING COMMENT 'Methodology version',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Credit rating scales - S&P (AAA/AA+/AA/AA-/A+/A/A-/BBB+/BBB/BBB-/BB+/BB/BB-/B+/B/B-/CCC+/CCC/CCC-/CC/C/D), Moody''s (Aaa/Aa1/Aa2/Aa3/A1/A2/A3/Baa1/Baa2/Baa3/Ba1/Ba2/Ba3/B1/B2/B3/Caa1/Caa2/Caa3/Ca/C), Fitch, DBRS; enforces party_credit_rating.rating and fixed_income_attributes.credit_rating references; includes Basel risk weights'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Credit rating scale reference',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_credit_rating_scale'
);

-- Z-ORDER BY (credit_rating_code, rating_agency, is_investment_grade)

-- ----------------------------------------------------------------------------
-- Entity 16 of 16: ref_tax_jurisdiction
-- Tax jurisdictions and withholding treaty rates
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_tax_jurisdiction (
 tax_jurisdiction_code STRING NOT NULL COMMENT 'Tax jurisdiction code',
 tax_jurisdiction_name STRING NOT NULL COMMENT 'Jurisdiction name',
 tax_jurisdiction_description STRING COMMENT 'Full description',
 category STRING COMMENT 'FEDERAL, STATE, PROVINCIAL, MUNICIPAL, SUPRANATIONAL',
 country_code STRING COMMENT 'ISO 3166 country code',
 subdivision_code STRING COMMENT 'ISO 3166-2 subdivision code (state/province)',
 tax_authority STRING COMMENT 'Administering authority (e.g. IRS, HMRC, CRA, BMF)',
 tax_id_format STRING COMMENT 'Tax ID format (e.g. EIN, SSN, NINO, SIN, UTR, NIF)',
 default_withholding_rate DECIMAL(8,4) COMMENT 'Default non-treaty withholding rate (0.0-1.0)',
 treaty_withholding_rate DECIMAL(8,4) COMMENT 'US treaty withholding rate for qualifying holders',
 fatca_participant BOOLEAN COMMENT 'FATCA IGA participant flag',
 crs_participant BOOLEAN COMMENT 'OECD Common Reporting Standard participant flag',
 is_treaty_jurisdiction BOOLEAN COMMENT 'Has double-taxation treaty with US',
 effective_start_date DATE NOT NULL COMMENT 'Effective start date',
 effective_end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'Effective end date',
 is_active BOOLEAN NOT NULL DEFAULT TRUE COMMENT 'Active flag',
 source_authority STRING NOT NULL DEFAULT 'OECD_IRS' COMMENT 'OECD / IRS / local tax authorities',
 source_version STRING COMMENT 'Taxonomy version / tax year',
 last_updated_date DATE COMMENT 'Last source update',
 record_source STRING NOT NULL COMMENT 'Source system lineage identifier',
 load_date TIMESTAMP NOT NULL DEFAULT current_timestamp COMMENT 'Load date',
 _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit',
 _updated_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'CDF audit'
)
USING DELTA
COMMENT 'Tax jurisdiction reference - US federal+state, UK, Canadian federal+provincial, EU member states, LatAm, APAC; includes default and treaty withholding rates, FATCA/CRS participation; no column of the transactional model refers to it yet'
PARTITIONED BY (effective_start_date)
TBLPROPERTIES (
 'delta.autoOptimize.optimizeWrite' = 'true',
 'delta.autoOptimize.autoCompact' = 'true',
 'delta.columnMapping.mode' = 'name',
 'delta.enableChangeDataFeed' = 'true',
 'description' = 'Tax jurisdiction reference',
 'compression.codec' = 'zstd',
 'subject_area' = 'reference',
 'source_lineage' = ' section Reference Tables - ref_tax_jurisdiction'
);

-- Z-ORDER BY (tax_jurisdiction_code, country_code, category)

-- ============================================================================
-- END OF FILE - 16 CREATE TABLE statements
-- ============================================================================
-- @@@ End: 13_reference_tables_delta.sql

