# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Equity Gold: the five equity event facts and the side details of trades and order fulfillments.

The 39 equity events of CAT IM Tech Specs v4.2.0r4, Section 4, fall into five
families by the key their table carries (order, quote, trade, fulfillment,
allocation). Each family has a hub, an event link and an event satellite in
Silver and a fact in Gold, and one loader below serves all five.

FAMILIES and SIDES are generated from the Gold DDL, which is generated from
primary-sources/cat_im_equity_field_requirements.csv.
dlt-pipelines/tests/test_equity_pipeline.py fails if they differ from the DDL.

What Gold holds is each record as it stands (CAT IM Tech Specs, Section 7.6).
The Silver satellite keeps every version of a record:
  COR  a firm initiated correction reuses the firmROEID of the original, so it
       is a new row for the same record, and the current row is loaded
  RPR  a repair quotes the errorROEID CAT gave the record in error. Where it
       has another firmROEID or Event Date than that record, the record it
       replaces is left out (see "Repairs" below)
  DEL  a delete instruction names a record by its firmROEID or by the
       errorROEID CAT gave it, and has no event type. Silver keeps the
       instructions in link_cat_delete_instruction, and the record each one
       names is left out (see "Delete instructions" below). A record whose
       current satellite row is a delete is left out as well
"""
import dlt
from pyspark.sql import functions as F

SILVER_DB = spark.conf.get("silver_database", "silver")
GOLD_DB = spark.conf.get("gold_database", "gold")

KEY_SEPARATOR = "\u001f"

# Per family: its events, its key, the satellite columns read under the same
# names, the fact's columns in the order the DDL declares them, the columns
# the DDL declares NOT NULL, and the fields only some events must carry.
FAMILIES = {'order': {'events': ['MENO', 'MENOS', 'MEOR', 'MEMR', 'MECR', 'MEORS', 'MEMRS', 'MECRS', 'MEOA', 'MEIR', 'MEIM',
                      'MEIC', 'MEIMR', 'MEICR', 'MECO', 'MECOM', 'MECOC', 'MEOM', 'MEOMS', 'MEOMR', 'MEOJ', 'MEOC',
                      'MEOCR', 'MEOE'],
           'identifier': 'cat_order_id',
           'hub_identifier': 'equity_order_bk_orderID',
           'key_date': 'order_key_date',
           'has_rfq': True,
           'satellite_columns': ['action_type', 'error_roe_id', 'manual_flag', 'electronic_dup_flag',
                                 'electronic_timestamp', 'manual_order_key_date', 'manual_order_id', 'dept_type',
                                 'solicitation_flag', 'rfq_id', 'side', 'price', 'quantity', 'min_qty', 'order_type',
                                 'time_in_force', 'trading_session', 'handling_instructions', 'cust_dsp_intr_flag',
                                 'firm_designated_id', 'account_holder_type', 'affiliate_flag', 'info_barrier_id',
                                 'negotiated_trade_flag', 'representative_ind', 'seq_num', 'ats_display_ind',
                                 'display_price', 'working_price', 'display_qty', 'ats_order_type', 'nbb_price',
                                 'nbb_qty', 'nbo_price', 'nbo_qty', 'nbbo_source', 'nbbo_timestamp', 'net_price',
                                 'bfmm_flag', 'originating_imid', 'sender_imid', 'destination', 'destination_type',
                                 'routed_order_id', 'session', 'iso_ind', 'route_rejected_flag', 'dup_roid_cond',
                                 'multi_leg_ind', 'paired_order_id', 'quote_key_date', 'quote_id',
                                 'prior_routed_order_id', 'cancel_qty', 'receiver_imid', 'sender_type',
                                 'parent_order_key_date', 'parent_order_id', 'receiving_desk_type', 'desk_order_id',
                                 'prior_order_key_date', 'prior_order_id', 'initiator', 'leaves_quantity',
                                 'request_timestamp', 'prior_desk_order_id', 'trigger_price',
                                 'aggregated_orders_json'],
           'columns': ['equity_order_event_sk', 'event_date', 'event_timestamp', 'date_sk', 'cat_reporter_sk',
                       'party_sk', 'instrument_sk', 'venue_sk', 'account_sk', 'desk_sk', 'trader_sk', 'event_type_sk',
                       'rfq_sk', 'firm_roe_id', 'action_type', 'error_roe_id', 'cat_event_code', 'cat_reporter_imid',
                       'order_key_date', 'cat_order_id', 'symbol', 'manual_flag', 'electronic_dup_flag',
                       'electronic_timestamp', 'manual_order_key_date', 'manual_order_id', 'dept_type',
                       'solicitation_flag', 'rfq_id', 'side', 'price', 'quantity', 'min_qty', 'order_type',
                       'time_in_force', 'trading_session', 'handling_instructions', 'cust_dsp_intr_flag',
                       'firm_designated_id', 'account_holder_type', 'affiliate_flag', 'info_barrier_id',
                       'negotiated_trade_flag', 'representative_ind', 'seq_num', 'ats_display_ind', 'display_price',
                       'working_price', 'display_qty', 'ats_order_type', 'nbb_price', 'nbb_qty', 'nbo_price',
                       'nbo_qty', 'nbbo_source', 'nbbo_timestamp', 'net_price', 'bfmm_flag', 'originating_imid',
                       'sender_imid', 'destination', 'destination_type', 'routed_order_id', 'session', 'iso_ind',
                       'route_rejected_flag', 'dup_roid_cond', 'multi_leg_ind', 'paired_order_id', 'quote_key_date',
                       'quote_id', 'prior_routed_order_id', 'cancel_qty', 'receiver_imid', 'sender_type',
                       'parent_order_key_date', 'parent_order_id', 'receiving_desk_type', 'desk_order_id',
                       'prior_order_key_date', 'prior_order_id', 'initiator', 'leaves_quantity', 'request_timestamp',
                       'prior_desk_order_id', 'trigger_price', 'aggregated_orders_json', 'source_file',
                       'source_batch_id', 'dv2_source_hk', 'quality_outcome'],
           'not_null': ['equity_order_event_sk', 'event_date', 'event_timestamp', 'date_sk', 'cat_reporter_sk',
                        'party_sk', 'event_type_sk', 'firm_roe_id', 'action_type', 'cat_event_code',
                        'cat_reporter_imid', 'order_key_date', 'cat_order_id', 'symbol', 'source_file',
                        'source_batch_id', 'dv2_source_hk'],
           'required': {'manual_flag_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MECR', 'MEORS', "
                                                "'MEMRS', 'MECRS', 'MEOA', 'MEIR', 'MEIM', 'MEIC', 'MEIMR', 'MEICR', "
                                                "'MEOM', 'MEOMR', 'MEOJ', 'MEOC', 'MEOCR') OR manual_flag IS NOT "
                                                'NULL',
                        'electronic_dup_flag_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEOA', 'MEOM') OR "
                                                        'electronic_dup_flag IS NOT NULL',
                        'dept_type_required': "cat_event_code NOT IN ('MENO', 'MEOA', 'MEIR', 'MEIM', 'MEIMR') OR "
                                              'dept_type IS NOT NULL',
                        'solicitation_flag_required': "cat_event_code NOT IN ('MENO', 'MEOA') OR solicitation_flag "
                                                      'IS NOT NULL',
                        'side_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', 'MEIM', "
                                         "'MEIMR', 'MECO', 'MECOM', 'MECOC', 'MEOM', 'MEOMR') OR side IS NOT NULL",
                        'quantity_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', 'MEIM', "
                                             "'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR') OR quantity IS NOT NULL",
                        'order_type_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', "
                                               "'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR', 'MEOE') OR "
                                               'order_type IS NOT NULL',
                        'time_in_force_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', "
                                                  "'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR', 'MEOJ', "
                                                  "'MEOE') OR time_in_force IS NOT NULL",
                        'trading_session_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA', 'MEIR', "
                                                    "'MEIM', 'MEIMR', 'MECO', 'MECOM', 'MEOM', 'MEOMR', 'MEOE') OR "
                                                    'trading_session IS NOT NULL',
                        'cust_dsp_intr_flag_required': "cat_event_code NOT IN ('MENO', 'MEOA', 'MEOM', 'MEOMR') OR "
                                                       'cust_dsp_intr_flag IS NOT NULL',
                        'firm_designated_id_required': "cat_event_code NOT IN ('MENO') OR firm_designated_id IS NOT "
                                                       'NULL',
                        'account_holder_type_required': "cat_event_code NOT IN ('MENO') OR account_holder_type IS "
                                                        'NOT NULL',
                        'affiliate_flag_required': "cat_event_code NOT IN ('MENO', 'MEOR', 'MEMR', 'MEOA') OR "
                                                   'affiliate_flag IS NOT NULL',
                        'negotiated_trade_flag_required': "cat_event_code NOT IN ('MENO') OR negotiated_trade_flag "
                                                          'IS NOT NULL',
                        'representative_ind_required': "cat_event_code NOT IN ('MENO', 'MEOM') OR representative_ind "
                                                       'IS NOT NULL',
                        'sender_imid_required': "cat_event_code NOT IN ('MEOA') OR sender_imid IS NOT NULL",
                        'destination_type_required': "cat_event_code NOT IN ('MEOR', 'MEMR', 'MECR', 'MEORS', "
                                                     "'MEMRS', 'MECRS') OR destination_type IS NOT NULL",
                        'iso_ind_required': "cat_event_code NOT IN ('MEOR', 'MEMR', 'MEOA', 'MEOM', 'MEOMR') OR "
                                            'iso_ind IS NOT NULL',
                        'route_rejected_flag_required': "cat_event_code NOT IN ('MEOR', 'MEMR', 'MECR', 'MEORS', "
                                                        "'MEMRS', 'MECRS') OR route_rejected_flag IS NOT NULL",
                        'dup_roid_cond_required': "cat_event_code NOT IN ('MEOR', 'MEMR') OR dup_roid_cond IS NOT "
                                                  'NULL',
                        'multi_leg_ind_required': "cat_event_code NOT IN ('MEOR', 'MEMR', 'MECR', 'MEMRS', 'MECRS', "
                                                  "'MEIR', 'MECO') OR multi_leg_ind IS NOT NULL",
                        'cancel_qty_required': "cat_event_code NOT IN ('MECR', 'MEIC', 'MEICR', 'MECOC', 'MEOC', "
                                               "'MEOCR') OR cancel_qty IS NOT NULL",
                        'receiver_imid_required': "cat_event_code NOT IN ('MEOA') OR receiver_imid IS NOT NULL",
                        'sender_type_required': "cat_event_code NOT IN ('MEOA') OR sender_type IS NOT NULL",
                        'parent_order_key_date_required': "cat_event_code NOT IN ('MECO') OR parent_order_key_date "
                                                          'IS NOT NULL',
                        'parent_order_id_required': "cat_event_code NOT IN ('MECO') OR parent_order_id IS NOT NULL",
                        'receiving_desk_type_required': "cat_event_code NOT IN ('MEIR', 'MEIM', 'MEIMR') OR "
                                                        'receiving_desk_type IS NOT NULL',
                        'initiator_required': "cat_event_code NOT IN ('MEIM', 'MEIC', 'MEOM', 'MEOJ', 'MEOC') OR "
                                              'initiator IS NOT NULL',
                        'leaves_quantity_required': "cat_event_code NOT IN ('MEIM', 'MEIC', 'MECOM', 'MECOC', "
                                                    "'MEOM', 'MEOC') OR leaves_quantity IS NOT NULL",
                        'aggregated_orders_json_required': "cat_event_code NOT IN ('MEOMS') OR "
                                                           'aggregated_orders_json IS NOT NULL'}},
 'quote': {'events': ['MENQ', 'MENQS', 'MERQ', 'MERQS', 'MEQR', 'MEQC', 'MEQM', 'MEQS'],
           'identifier': 'quote_id',
           'hub_identifier': 'equity_quote_bk_quoteID',
           'key_date': 'quote_key_date',
           'has_rfq': True,
           'satellite_columns': ['action_type', 'error_roe_id', 'seq_num', 'only_one_quote_flag', 'bid_price',
                                 'bid_qty', 'ask_price', 'ask_qty', 'firm_designated_id', 'account_holder_type',
                                 'unsolicited_ind', 'unpriced_ind', 'manual_flag', 'electronic_timestamp',
                                 'representative_quote_ind', 'rfq_id', 'rfq_flag', 'bid_relative_price',
                                 'ask_relative_price', 'valid_until_duration', 'sender_imid', 'destination',
                                 'routed_quote_id', 'quote_rejected_flag', 'dup_roid_cond', 'destination_type',
                                 'session', 'received_quote_id', 'receiver_imid', 'quote_wanted_ind', 'sender_type',
                                 'originating_imid', 'initiator', 'prior_quote_key_date', 'prior_quote_id',
                                 'mp_status_code', 'ask_aggregated_orders_json', 'bid_aggregated_orders_json'],
           'columns': ['equity_quote_event_sk', 'event_date', 'event_timestamp', 'date_sk', 'cat_reporter_sk',
                       'party_sk', 'instrument_sk', 'venue_sk', 'account_sk', 'desk_sk', 'trader_sk', 'event_type_sk',
                       'rfq_sk', 'firm_roe_id', 'action_type', 'error_roe_id', 'cat_event_code', 'cat_reporter_imid',
                       'quote_key_date', 'quote_id', 'symbol', 'seq_num', 'only_one_quote_flag', 'bid_price',
                       'bid_qty', 'ask_price', 'ask_qty', 'firm_designated_id', 'account_holder_type',
                       'unsolicited_ind', 'unpriced_ind', 'manual_flag', 'electronic_timestamp',
                       'representative_quote_ind', 'rfq_id', 'rfq_flag', 'bid_relative_price', 'ask_relative_price',
                       'valid_until_duration', 'sender_imid', 'destination', 'routed_quote_id', 'quote_rejected_flag',
                       'dup_roid_cond', 'destination_type', 'session', 'received_quote_id', 'receiver_imid',
                       'quote_wanted_ind', 'sender_type', 'originating_imid', 'initiator', 'prior_quote_key_date',
                       'prior_quote_id', 'mp_status_code', 'ask_aggregated_orders_json', 'bid_aggregated_orders_json',
                       'source_file', 'source_batch_id', 'dv2_source_hk', 'quality_outcome'],
           'not_null': ['equity_quote_event_sk', 'event_date', 'event_timestamp', 'date_sk', 'cat_reporter_sk',
                        'party_sk', 'event_type_sk', 'firm_roe_id', 'action_type', 'cat_event_code',
                        'cat_reporter_imid', 'quote_key_date', 'quote_id', 'symbol', 'source_file', 'source_batch_id',
                        'dv2_source_hk'],
           'required': {'seq_num_required': "cat_event_code NOT IN ('MEQR') OR seq_num IS NOT NULL",
                        'only_one_quote_flag_required': "cat_event_code NOT IN ('MENQ', 'MEQR') OR "
                                                        'only_one_quote_flag IS NOT NULL',
                        'unsolicited_ind_required': "cat_event_code NOT IN ('MEQR', 'MEQM') OR unsolicited_ind IS "
                                                    'NOT NULL',
                        'unpriced_ind_required': "cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR "
                                                 'unpriced_ind IS NOT NULL',
                        'manual_flag_required': "cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQC', 'MEQM', "
                                                "'MEQS') OR manual_flag IS NOT NULL",
                        'representative_quote_ind_required': "cat_event_code NOT IN ('MENQS') OR "
                                                             'representative_quote_ind IS NOT NULL',
                        'sender_imid_required': "cat_event_code NOT IN ('MERQ', 'MERQS') OR sender_imid IS NOT NULL",
                        'destination_required': "cat_event_code NOT IN ('MERQS') OR destination IS NOT NULL",
                        'routed_quote_id_required': "cat_event_code NOT IN ('MERQS') OR routed_quote_id IS NOT NULL",
                        'quote_rejected_flag_required': "cat_event_code NOT IN ('MERQ', 'MERQS') OR "
                                                        'quote_rejected_flag IS NOT NULL',
                        'dup_roid_cond_required': "cat_event_code NOT IN ('MERQ', 'MEQR') OR dup_roid_cond IS NOT "
                                                  'NULL',
                        'destination_type_required': "cat_event_code NOT IN ('MERQS') OR destination_type IS NOT "
                                                     'NULL',
                        'receiver_imid_required': "cat_event_code NOT IN ('MEQR') OR receiver_imid IS NOT NULL",
                        'initiator_required': "cat_event_code NOT IN ('MEQC') OR initiator IS NOT NULL",
                        'mp_status_code_required': "cat_event_code NOT IN ('MEQS') OR mp_status_code IS NOT NULL",
                        'sender_imid_required_from': "cat_event_code NOT IN ('MEQR') OR event_date < DATE "
                                                     "'2026-12-07' OR sender_imid IS NOT NULL",
                        'destination_required_from': "cat_event_code NOT IN ('MERQ') OR event_date < DATE "
                                                     "'2026-12-07' OR destination IS NOT NULL",
                        'rfq_id_retired': "cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQC', 'MEQM') OR "
                                          "event_date < DATE '2026-12-07' OR rfq_id IS NULL",
                        'rfq_flag_retired': "cat_event_code NOT IN ('MENQ', 'MEQR') OR event_date < DATE "
                                            "'2026-12-07' OR rfq_flag IS NULL",
                        'bid_relative_price_retired': "cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR "
                                                      "event_date < DATE '2026-12-07' OR bid_relative_price IS NULL",
                        'ask_relative_price_retired': "cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR "
                                                      "event_date < DATE '2026-12-07' OR ask_relative_price IS NULL",
                        'valid_until_duration_retired': "cat_event_code NOT IN ('MENQ', 'MERQ', 'MEQR', 'MEQM') OR "
                                                        "event_date < DATE '2026-12-07' OR valid_until_duration IS "
                                                        'NULL',
                        'sender_type_retired': "cat_event_code NOT IN ('MEQR') OR event_date < DATE '2026-12-07' OR "
                                               'sender_type IS NULL'}},
 'trade': {'events': ['MEOT', 'MEOTS'],
           'identifier': 'trade_id',
           'hub_identifier': 'equity_trade_bk_tradeID',
           'key_date': 'trade_key_date',
           'has_rfq': False,
           'satellite_columns': ['action_type', 'error_roe_id', 'manual_flag', 'electronic_timestamp', 'cancel_flag',
                                 'cancel_timestamp', 'quantity', 'price', 'capacity', 'tape_trade_id',
                                 'market_center_id', 'side_details_ind', 'reporting_exception_code', 'seq_num',
                                 'nbb_price', 'nbb_qty', 'nbo_price', 'nbo_qty', 'nbbo_source', 'nbbo_timestamp',
                                 'clearing_firm', 'counterparty', 'multi_leg_ind', 'info_barrier_id'],
           'columns': ['equity_trade_event_sk', 'event_date', 'event_timestamp', 'date_sk', 'cat_reporter_sk',
                       'party_sk', 'instrument_sk', 'venue_sk', 'account_sk', 'desk_sk', 'trader_sk', 'event_type_sk',
                       'firm_roe_id', 'action_type', 'error_roe_id', 'cat_event_code', 'cat_reporter_imid',
                       'trade_key_date', 'trade_id', 'symbol', 'manual_flag', 'electronic_timestamp', 'cancel_flag',
                       'cancel_timestamp', 'quantity', 'price', 'capacity', 'tape_trade_id', 'market_center_id',
                       'side_details_ind', 'reporting_exception_code', 'seq_num', 'nbb_price', 'nbb_qty', 'nbo_price',
                       'nbo_qty', 'nbbo_source', 'nbbo_timestamp', 'clearing_firm', 'counterparty', 'multi_leg_ind',
                       'info_barrier_id', 'source_file', 'source_batch_id', 'dv2_source_hk', 'quality_outcome'],
           'not_null': ['equity_trade_event_sk', 'event_date', 'event_timestamp', 'date_sk', 'cat_reporter_sk',
                        'party_sk', 'event_type_sk', 'firm_roe_id', 'action_type', 'cat_event_code',
                        'cat_reporter_imid', 'trade_key_date', 'trade_id', 'symbol', 'multi_leg_ind', 'source_file',
                        'source_batch_id', 'dv2_source_hk'],
           'required': {'manual_flag_required': "cat_event_code NOT IN ('MEOT') OR manual_flag IS NOT NULL",
                        'cancel_flag_required': "cat_event_code NOT IN ('MEOT') OR cancel_flag IS NOT NULL",
                        'quantity_required': "cat_event_code NOT IN ('MEOT') OR quantity IS NOT NULL",
                        'price_required': "cat_event_code NOT IN ('MEOT') OR price IS NOT NULL",
                        'capacity_required': "cat_event_code NOT IN ('MEOT') OR capacity IS NOT NULL",
                        'side_details_ind_required': "cat_event_code NOT IN ('MEOT') OR side_details_ind IS NOT "
                                                     'NULL'}},
 'fulfillment': {'events': ['MEOF', 'MEOFS', 'MEFA'],
                 'identifier': 'fulfillment_id',
                 'hub_identifier': 'equity_fulfillment_bk_fulfillmentID',
                 'key_date': 'fill_key_date',
                 'has_rfq': False,
                 'satellite_columns': ['action_type', 'error_roe_id', 'manual_flag', 'electronic_timestamp',
                                       'fulfillment_link_type', 'cancel_flag', 'cancel_timestamp', 'quantity',
                                       'price', 'capacity', 'info_barrier_id', 'prior_fill_key_date',
                                       'prior_fulfillment_id', 'originating_imid'],
                 'columns': ['equity_fulfillment_event_sk', 'event_date', 'event_timestamp', 'date_sk',
                             'cat_reporter_sk', 'party_sk', 'instrument_sk', 'venue_sk', 'account_sk', 'desk_sk',
                             'trader_sk', 'event_type_sk', 'firm_roe_id', 'action_type', 'error_roe_id',
                             'cat_event_code', 'cat_reporter_imid', 'fill_key_date', 'fulfillment_id', 'symbol',
                             'manual_flag', 'electronic_timestamp', 'fulfillment_link_type', 'cancel_flag',
                             'cancel_timestamp', 'quantity', 'price', 'capacity', 'info_barrier_id',
                             'prior_fill_key_date', 'prior_fulfillment_id', 'originating_imid', 'source_file',
                             'source_batch_id', 'dv2_source_hk', 'quality_outcome'],
                 'not_null': ['equity_fulfillment_event_sk', 'event_date', 'event_timestamp', 'date_sk',
                              'cat_reporter_sk', 'party_sk', 'event_type_sk', 'firm_roe_id', 'action_type',
                              'cat_event_code', 'cat_reporter_imid', 'fill_key_date', 'fulfillment_id', 'symbol',
                              'source_file', 'source_batch_id', 'dv2_source_hk'],
                 'required': {'manual_flag_required': "cat_event_code NOT IN ('MEOF', 'MEFA') OR manual_flag IS NOT "
                                                      'NULL',
                              'fulfillment_link_type_required': "cat_event_code NOT IN ('MEOF', 'MEFA') OR "
                                                                'fulfillment_link_type IS NOT NULL',
                              'cancel_flag_required': "cat_event_code NOT IN ('MEOF') OR cancel_flag IS NOT NULL",
                              'quantity_required': "cat_event_code NOT IN ('MEOF', 'MEFA') OR quantity IS NOT NULL",
                              'price_required': "cat_event_code NOT IN ('MEOF', 'MEFA') OR price IS NOT NULL",
                              'capacity_required': "cat_event_code NOT IN ('MEOF', 'MEFA') OR capacity IS NOT NULL"}},
 'allocation': {'events': ['MEPA', 'MEAA'],
                'identifier': 'allocation_id',
                'hub_identifier': 'equity_allocation_bk_allocationID',
                'key_date': 'allocation_key_date',
                'has_rfq': False,
                'satellite_columns': ['action_type', 'error_roe_id', 'cancel_flag', 'cancel_timestamp', 'quantity',
                                      'price', 'side', 'firm_designated_id', 'institution_flag', 'trade_date',
                                      'settlement_date', 'allocation_type', 'dvp_custodian_id', 'correspondent_crd',
                                      'new_order_fdid', 'allocation_instruction_time', 'account_holder_type',
                                      'prior_allocation_key_date', 'prior_allocation_id'],
                'columns': ['equity_allocation_event_sk', 'event_date', 'event_timestamp', 'date_sk',
                            'cat_reporter_sk', 'party_sk', 'instrument_sk', 'venue_sk', 'account_sk', 'desk_sk',
                            'trader_sk', 'event_type_sk', 'firm_roe_id', 'action_type', 'error_roe_id',
                            'cat_event_code', 'cat_reporter_imid', 'allocation_key_date', 'allocation_id', 'symbol',
                            'cancel_flag', 'cancel_timestamp', 'quantity', 'price', 'side', 'firm_designated_id',
                            'institution_flag', 'trade_date', 'settlement_date', 'allocation_type',
                            'dvp_custodian_id', 'correspondent_crd', 'new_order_fdid', 'allocation_instruction_time',
                            'account_holder_type', 'prior_allocation_key_date', 'prior_allocation_id', 'source_file',
                            'source_batch_id', 'dv2_source_hk', 'quality_outcome'],
                'not_null': ['equity_allocation_event_sk', 'event_date', 'event_timestamp', 'date_sk',
                             'cat_reporter_sk', 'party_sk', 'event_type_sk', 'firm_roe_id', 'action_type',
                             'cat_event_code', 'cat_reporter_imid', 'allocation_key_date', 'allocation_id', 'symbol',
                             'cancel_flag', 'quantity', 'price', 'side', 'firm_designated_id', 'institution_flag',
                             'trade_date', 'allocation_type', 'account_holder_type', 'source_file', 'source_batch_id',
                             'dv2_source_hk'],
                'required': {}}}

# The side details of a trade (buyDetails, sellDetails) and of an order
# fulfillment (clientDetails, firmDetails): one row per side given.
SIDES = {'trade': {'events': ['MEOT', 'MEOTS'],
           'satellite_columns': ['order_key_date', 'order_id', 'side', 'firm_designated_id', 'account_holder_type',
                                 'originating_imid', 'bfmm_flag', 'quantity'],
           'columns': ['equity_trade_side_sk', 'equity_trade_event_sk', 'cat_event_code', 'detail_field',
                       'order_key_date', 'order_id', 'side', 'firm_designated_id', 'account_holder_type',
                       'originating_imid', 'bfmm_flag', 'quantity', 'source_file', 'source_batch_id'],
           'not_null': ['equity_trade_side_sk', 'equity_trade_event_sk', 'cat_event_code', 'detail_field', 'side',
                        'source_file', 'source_batch_id'],
           'required': {'quantity_required': "cat_event_code NOT IN ('MEOTS') OR quantity IS NOT NULL"}},
 'fulfillment': {'events': ['MEOF', 'MEOFS', 'MEFA'],
                 'satellite_columns': ['order_key_date', 'order_id', 'side', 'firm_designated_id',
                                       'account_holder_type', 'originating_imid', 'quantity'],
                 'columns': ['equity_fulfillment_side_sk', 'equity_fulfillment_event_sk', 'cat_event_code',
                             'detail_field', 'order_key_date', 'order_id', 'side', 'firm_designated_id',
                             'account_holder_type', 'originating_imid', 'quantity', 'source_file',
                             'source_batch_id'],
                 'not_null': ['equity_fulfillment_side_sk', 'equity_fulfillment_event_sk', 'cat_event_code',
                              'detail_field', 'side', 'source_file', 'source_batch_id'],
                 'required': {'order_key_date_required': "cat_event_code NOT IN ('MEOFS') OR order_key_date IS NOT "
                                                         'NULL',
                              'order_id_required': "cat_event_code NOT IN ('MEOFS') OR order_id IS NOT NULL",
                              'quantity_required': "cat_event_code NOT IN ('MEOFS') OR quantity IS NOT NULL"}}}

RECORD_RULES = {
 "action_type_valid": "action_type IN ('NEW','COR','RPR')",
 "repair_has_error_roe_id": "action_type <> 'RPR' OR error_roe_id IS NOT NULL",
 "new_has_no_error_roe_id": "action_type <> 'NEW' OR error_roe_id IS NULL",
}


def _rules(config, record=True):
 """The rules a table's rows must pass: the DDL's NOT NULL columns, its event codes and its per-event requirements."""
 rules = {f"{column}_not_null": f"{column} IS NOT NULL" for column in config["not_null"]}
 rules["event_code_valid"] = "cat_event_code IN (" + ", ".join(repr(c) for c in config["events"]) + ")"
 if record:
  rules.update(RECORD_RULES)
 rules.update(config["required"])
 return rules


# ---------------------------------------------------------------------------
# Row keys. Deterministic: the same parts give the same key on every run and
# after a full rebuild, so a side can work out its event's key without
# looking it up. A missing part gives no key, and the NOT NULL rule on the
# key then stops the pipeline.
# ---------------------------------------------------------------------------
def row_key(*parts):
 """64-bit xxHash of the parts joined by the unit separator. NULL if any part is NULL."""
 columns = [F.col(p) if isinstance(p, str) else p for p in parts]
 present = F.lit(True)
 for column in columns:
  present = present & column.isNotNull()
 return F.when(present, F.xxhash64(F.concat_ws(KEY_SEPARATOR, *[c.cast("string") for c in columns])))


def event_key():
 """Key of an event: firmROEID is unique for the Event Date and CAT Reporter IMID (CAT IM 2.3.3)."""
 return row_key("event_date", "cat_reporter_imid", "firm_roe_id")


def _current(table):
 """Current rows of a Silver satellite."""
 return spark.table(f"{SILVER_DB}.{table}").filter("load_end_dts IS NULL")


# What an event refers to in the firm's reference data: the fact's key, the
# Silver satellite's reference to the hub, and the dimension. Silver resolves
# each reference for each version of an event, so a correction that restates
# the destination or the firmDesignatedID carries its own. The dimension row is
# the one whose hub key matches, in the version effective on the event date.
# A reference Silver has not resolved, or one with no dimension row on that
# date, leaves the key empty: the event is still loaded.
# The desk and the trader are the firm's own attribution. The equity events of
# the specification carry neither.
REFERENCES = {
 "instrument_sk": ("instrument_hk", "dim_instrument"),
 "venue_sk": ("venue_hk", "dim_venue"),
 "account_sk": ("account_hk", "dim_account"),
 "desk_sk": ("desk_hk", "dim_desk"),
 "trader_sk": ("trader_hk", "dim_trader"),
}


def _with_references(events):
 """Resolve each reference of each event to its dimension row on the event date."""
 for key, (reference, dimension) in REFERENCES.items():
  rows = spark.table(f"{GOLD_DB}.{dimension}").select(
   F.col(f"{dimension}_sk").alias(key), F.col("dv2_source_hk").alias(f"_{key}_hk"),
   F.col("effective_start_date").alias(f"_{key}_from"), F.col("effective_end_date").alias(f"_{key}_to"))
  events = events.join(
   rows, (F.col(reference) == F.col(f"_{key}_hk"))
   & F.col("event_date").between(F.col(f"_{key}_from"), F.col(f"_{key}_to")), "left")
 return events


def _with_dimensions(events):
 """Resolve the reporter, the reporting firm and the event type of each event.

 The reporter is the CAT Reporter IMID the event was reported under, in the
 version of dim_cat_reporter effective on the event date. The reporting firm
 is the party that IMID belonged to then, in the version of dim_party
 effective on the event date. A firm can report under several IMIDs, so the
 firm is found through the IMID and never the other way round.
 """
 reporter = spark.table(f"{GOLD_DB}.dim_cat_reporter").select(
  F.col("dim_cat_reporter_sk").alias("cat_reporter_sk"), F.col("cat_reporter_imid").alias("_reporter_imid"),
  F.col("party_id_bk").alias("_reporter_party"),
  F.col("effective_start_date").alias("_reporter_from"), F.col("effective_end_date").alias("_reporter_to"))
 party = spark.table(f"{GOLD_DB}.dim_party").select(
  F.col("dim_party_sk").alias("party_sk"), F.col("party_id_bk").alias("_party_bk"),
  F.col("effective_start_date").alias("_party_from"), F.col("effective_end_date").alias("_party_to"))
 event_type = spark.table(f"{GOLD_DB}.dim_event_type").select(
  F.col("dim_event_type_sk").alias("event_type_sk"), F.col("cat_event_code").alias("_type_code"))
 return (
  events
  .join(reporter, (F.col("cat_reporter_imid") == F.col("_reporter_imid"))
        & F.col("event_date").between(F.col("_reporter_from"), F.col("_reporter_to")), "left")
  .join(party, (F.col("_reporter_party") == F.col("_party_bk"))
        & F.col("event_date").between(F.col("_party_from"), F.col("_party_to")), "left")
  .join(event_type, F.col("cat_event_code") == F.col("_type_code"), "left")
  .withColumn("date_sk", F.date_format(F.col("event_date"), "yyyyMMdd").cast("int"))
 )


# ---------------------------------------------------------------------------
# Repairs. A repair must quote the errorROEID that CAT provided in its error
# feedback, and a repair processed in time eliminates the previously
# submitted record (CAT IM Tech Specs v4.1.0r15, Section 7.6.1, rules 2 and
# 7). A repair must be used when the error was in the firmROEID or the
# eventTimestamp (rule 4), so the repaired record can have a different key
# from the one it replaces, and then the two are different rows in Silver.
# CAT's error feedback pairs each errorROEID with the record in error, and
# cat_feedback_error holds that pairing. This gives the key of every record a
# repair replaced under another key. Each family leaves those records out.
#
# A firmROEID is unique for the Event Date and CAT Reporter IMID across all
# events, so the keys are looked for in every family, whatever family the
# repair is in. The record in error is taken to have been reported under the
# CAT Reporter IMID of the repair. Every version of a repair counts, not only
# its current one: once a repair is processed the record it replaced is gone,
# whatever happens to the repair later. A repair whose errorROEID is not in
# cat_feedback_error replaces nothing, and the record in error stays.
# ---------------------------------------------------------------------------
REPLACED_KEY = ["event_date", "cat_reporter_imid", "firm_roe_id"]


def _replaced_by_repairs():
 """Key of each record that a repair replaced under a different firmROEID or Event Date."""
 in_error = (
  spark.table(f"{GOLD_DB}.cat_feedback_error").filter(F.col("error_roe_id").isNotNull()).select(
   F.col("error_roe_id").alias("_error_roe_id"),
   F.col("event_date").alias("_error_event_date"),
   F.col("firm_roe_id").alias("_error_firm_roe_id"),
  ).distinct()
 )
 repairs = None
 for family in FAMILIES:
  event_hk = f"equity_{family}_event_hk"
  link = spark.table(f"{SILVER_DB}.link_equity_{family}_event").select(event_hk, *REPLACED_KEY)
  versions = (
   spark.table(f"{SILVER_DB}.sat_equity_{family}_event_state")
   .filter((F.col("action_type") == "RPR") & F.col("error_roe_id").isNotNull())
   .select(event_hk, "error_roe_id")
  )
  of_family = link.join(versions, event_hk).select(*REPLACED_KEY, "error_roe_id")
  repairs = of_family if repairs is None else repairs.unionByName(of_family)
 return (
  repairs.join(in_error, F.col("error_roe_id") == F.col("_error_roe_id"))
  .filter((F.col("_error_event_date") != F.col("event_date")) | (F.col("_error_firm_roe_id") != F.col("firm_roe_id")))
  .select(
   F.col("_error_event_date").alias("event_date"),
   F.col("cat_reporter_imid"),
   F.col("_error_firm_roe_id").alias("firm_roe_id"),
  )
  .distinct()
 )


dlt.view(
 name="v_equity_replaced_records",
 comment="Keys of the equity records a repair replaced under another firmROEID or Event Date.",
)(_replaced_by_repairs)


# ---------------------------------------------------------------------------
# Delete instructions. A delete instruction has three fields: actionType,
# errorROEID and firmROEID (CAT IM Tech Specs v4.1.0r15, Section 7.6.3, Table
# 165). It has no type, so it belongs to no event family, and Silver keeps it
# as received in link_cat_delete_instruction, with the CAT Reporter IMID of the
# file it came in. One for a record that drew no CAT error gives the
# firmROEID. One for a record whose error was in the firmROEID or the
# eventTimestamp must give the errorROEID alone, and the record it names is
# then the one CAT's error feedback pairs with that errorROEID, which
# cat_feedback_error holds.
#
# A record is named by its CAT Reporter IMID and firmROEID: the firmROEID
# begins with the Event Date. A firmROEID may be used again after its delete
# instruction is processed, so an instruction removes only what was loaded
# before it: a record whose current version is later stands.
#
# An instruction that names no record - its errorROEID is not in
# cat_feedback_error, or it gives neither identifier - stops the pipeline. A
# delete that cannot be applied is not dropped. A firm learns an errorROEID
# from the feedback, so this happens only while the feedback is not loaded.
# The instructions are not equity instructions: nothing in one says what it
# deletes, so every instruction is read, and one that names a record of
# another product finds no equity record and removes nothing.
# ---------------------------------------------------------------------------
def _delete_instructions():
 """For each record a delete instruction names: its CAT Reporter IMID and firmROEID, and when the last instruction was loaded."""
 in_error = (
  spark.table(f"{GOLD_DB}.cat_feedback_error").filter(F.col("error_roe_id").isNotNull()).select(
   F.col("error_roe_id").alias("_error_roe_id"),
   F.col("firm_roe_id").alias("_error_firm_roe_id"),
  ).distinct()
 )
 instructions = spark.table(f"{SILVER_DB}.link_cat_delete_instruction").select(
  "cat_reporter_imid", "error_roe_id", "firm_roe_id", "load_date")
 by_error_only = F.col("firm_roe_id").isNull() & (F.col("error_roe_id") == F.col("_error_roe_id"))
 return (
  instructions.join(in_error, by_error_only, "left")
  .withColumn("firm_roe_id", F.coalesce(F.col("firm_roe_id"), F.col("_error_firm_roe_id")))
  .groupBy("cat_reporter_imid", "firm_roe_id")
  .agg(F.max("load_date").alias("deleted_at"), F.count(F.lit(1)).alias("instructions"))
 )


dlt.expect_all_or_fail({"delete_names_a_record": "firm_roe_id IS NOT NULL"})(
 dlt.view(
  name="v_equity_delete_instructions",
  comment="The records delete instructions name, by CAT Reporter IMID and firmROEID, and when each was last deleted.",
 )(_delete_instructions)
)


# ---------------------------------------------------------------------------
# One family: the current version of each of its events, then its fact
# ---------------------------------------------------------------------------
def _events(family):
 """The current version of each event of one family, with its keys."""
 config = FAMILIES[family]
 event_hk, hub_hk = f"equity_{family}_event_hk", f"equity_{family}_hk"

 def events():
  link = spark.table(f"{SILVER_DB}.link_equity_{family}_event").select(
   event_hk, hub_hk, "firm_roe_id", "event_timestamp", "event_date",
   # The IMID the record was reported under: the event's own when it gave one, else the file's (CAT IM 2.4.1.1).
   "cat_reporter_imid",
   F.col("event_code").alias("cat_event_code"),
   F.col("record_source").alias("source_file"), F.col("dv2_source_hk").alias("source_batch_id"))
  hub = spark.table(f"{SILVER_DB}.hub_equity_{family}").select(
   hub_hk,
   F.col(f"equity_{family}_bk_keyDate").alias(config["key_date"]),
   F.col(config["hub_identifier"]).alias(config["identifier"]),
   F.col(f"equity_{family}_bk_symbol").alias("symbol"))
  state = _current(f"sat_equity_{family}_event_state").select(
   event_hk, F.col("load_dts").alias("_version_loaded"), *config["satellite_columns"],
   *[reference for reference, _dimension in REFERENCES.values()])
  deleted = dlt.read("v_equity_delete_instructions").select(
   F.col("cat_reporter_imid").alias("_deleted_imid"), F.col("firm_roe_id").alias("_deleted_roe_id"), "deleted_at")
  current = (
   link.join(hub, hub_hk)
   .join(state, event_hk, "left")
   # A delete instruction removes the record. Gold holds what stands.
   .filter(F.col("action_type").isNull() | (F.col("action_type") != "DEL"))
   .join(deleted, (F.col("cat_reporter_imid") == F.col("_deleted_imid")) & (F.col("firm_roe_id") == F.col("_deleted_roe_id")), "left")
   # A version loaded after the instruction is a firmROEID used again, and stands.
   .filter(F.col("deleted_at").isNull() | (F.col("_version_loaded") > F.col("deleted_at")))
   # So does a repair that replaced the record under another key.
   .join(dlt.read("v_equity_replaced_records"), REPLACED_KEY, "left_anti")
  )
  out = (
   _with_references(_with_dimensions(current))
   .withColumn(f"equity_{family}_event_sk", event_key())
   .withColumn("dv2_source_hk", F.col(event_hk))
   .withColumn("quality_outcome", F.lit("PASS"))
  )
  if config["has_rfq"]:
   out = out.withColumn("rfq_sk", row_key("rfq_id"))
  return out
 return events


def _fact(family):
 def fact():
  return dlt.read(f"v_equity_{family}_events").select(*FAMILIES[family]["columns"])
 return fact


def _sides(family):
 """The side details of one family's events, one row per side given."""
 config = SIDES[family]
 event_hk = f"equity_{family}_event_hk"

 def sides():
  events = dlt.read(f"v_equity_{family}_events").select(
   event_hk, f"equity_{family}_event_sk", "event_date", "cat_reporter_imid", "firm_roe_id", "cat_event_code", "source_file", "source_batch_id")
  details = _current(f"sat_equity_{family}_side").select(event_hk, "detail_field", *config["satellite_columns"])
  return (
   events.join(details, event_hk)
   .withColumn(f"equity_{family}_side_sk", row_key("event_date", "cat_reporter_imid", "firm_roe_id", "detail_field"))
   .select(*config["columns"])
  )
 return sides


for _family, _config in FAMILIES.items():
 dlt.view(
  name=f"v_equity_{_family}_events",
  comment=f"The current version of each equity {_family} event, with its keys.",
 )(_events(_family))
 dlt.expect_all_or_fail(_rules(_config))(
  dlt.table(
   name=f"fact_equity_{_family}_events",
   comment=f"One row per equity {_family} event, as held after corrections (CAT IM Tech Specs, Section 4).",
   partition_cols=["event_date"],
  )(_fact(_family))
 )

for _family, _config in SIDES.items():
 dlt.expect_all_or_fail(_rules(_config, record=False))(
  dlt.table(
   name=f"fact_equity_{_family}_sides",
   comment=f"The side details of an equity {_family} event, one row per side given.",
  )(_sides(_family))
 )
