# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-pretrade-data-model contributors
"""Fit-gap of the transactional (order-system) model against the CAT IM event tables.

For every field of every active event in the spec extracts
(``primary-sources/cat_im_<product>_field_requirements.csv``) this says where the
transactional model in ``ddl/CAT_PreTrade_DDL_DeltaLake.sql`` would supply it:

  direct     a column holds the value
  translate  a column holds the meaning in another vocabulary (BUY for B, a Boolean for a code)
  join       a column on another table, reached by a foreign key
  derive     worked out from other columns or from a row's status
  partial    a source covers some cases or some of the sub-fields only
  none       no source in the model

The judgement (``SOURCES`` below) is this model's design reading, not the regulator's:
it says whether a column exists, not what CAT means by the field. The script holds
it to two facts: every field of every event has an entry, and every column it names
exists in the DDL.

Usage:
  python3 scripts/build_oms_fit_gap.py           # write the CSV and the report
  python3 scripts/build_oms_fit_gap.py --check   # exit 1 if they are out of date
"""
from __future__ import annotations

import argparse
import collections
import csv
import io
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "guardrails"))
from _ddl_parser import find_create_tables  # noqa: E402

DDL = REPO / "ddl" / "CAT_PreTrade_DDL_DeltaLake.sql"
EVENT_TYPES = REPO / "primary-sources" / "cat_im_event_types.csv"
EXTRACTS = {p: REPO / "primary-sources" / f"cat_im_{p}_field_requirements.csv" for p in ("equity", "option", "multileg")}
OUT_CSV = REPO / "docs" / "oms_fit_gap" / "fit_gap_fields.csv"
OUT_MD = REPO / "docs" / "OMS_FIT_GAP.md"

HOWS = ("direct", "translate", "join", "derive", "partial", "none")
PLACEHOLDERS = ("retiredFieldPosition", "reservedForFutureUse")

# The table of the transactional model that holds each event. A design decision of
# this model (docs/entity_catalog_expanded.md), keyed by the code without its
# two-letter product prefix.
TABLE_BY_SUFFIX = {
    "order_event": ("NO", "NOS", "OA", "CO", "COC", "OC", "OCR", "OE", "OS"),
    "order_modification": ("COM", "OM", "OMS", "OMR", "OJ"),
    "order_route": ("OR", "MR", "CR", "ORS", "MRS", "CRS", "IR", "IM", "IC", "IMR", "ICR"),
    "quote_event": ("NQ", "NQS", "RQ", "RQS", "QR", "QC", "QM", "QS"),
    "execution": ("OT", "OTS", "OF", "OFS", "FA"),
    "allocation": ("PA", "AA"),
}

# The structures a record carries inside a field. Their sub-fields are numbered
# under the field's own number in the spec's tables.
GROUP_FIELDS = (
    "aggregatedOrders", "askAggregatedOrders", "bidAggregatedOrders",
    "buyDetails", "sellDetails", "clientDetails", "firmDetails", "legDetails",
)

N = ""  # no source

# (how, columns, note). Columns are table.column, separated by "; ".
# "*" is the fallback for any table; a table name overrides it.
SOURCES: dict[str, dict[str, tuple[str, str, str]]] = {
    # ---- on every record -----------------------------------------------------
    "actionType": {"*": ("derive", "error_correction.correction_type",
        "No column on the event tables. A correction or repair has to be recognised from error_correction, whose values (REPAIR, DELETE, REREPORT) are not CAT's.")},
    "errorROEID": {"*": ("none", N, "CAT assigns it in its error feedback; an order system never has it. Gold keeps it in cat_feedback_error.")},
    "firmROEID": {"*": ("none", N,
        "No event table has it. order_request has firm_roe_id, but an order request is not a CAT event; order_event.record_id is described as a physical record ID.")},
    "type": {"*": ("direct", "{table}.cat_event_type", "")},
    "CATReporterIMID": {
        "order_event": ("join", "order_event.reporter_party_role_id; party_role.party_id; party_identifier.id_value", "The party's identifier of type IMID."),
        "*": ("join", "{table}.order_event_id; order_event.reporter_party_role_id; party_identifier.id_value", "Through the order, then the party's identifier of type IMID."),
        "quote_event": ("join", "quote_event.reporter_party_role_id; party_identifier.id_value", ""),
    },
    "eventTimestamp": {
        "order_event": ("direct", "order_event.event_timestamp", ""),
        "order_modification": ("direct", "order_modification.event_timestamp", ""),
        "order_route": ("direct", "order_route.route_timestamp", ""),
        "quote_event": ("direct", "quote_event.published_timestamp", "Right for a quote the firm sent; a received quote has no receipt time."),
        "execution": ("direct", "execution.execution_timestamp", ""),
        "allocation": ("direct", "allocation.allocation_timestamp", ""),
    },
    "symbol": {
        "order_event": ("direct", "order_event.symbol", ""),
        "*": ("join", "{table}.order_event_id; order_event.symbol", ""),
        "quote_event": ("join", "quote_event.instrument_id; instrument.primary_symbol", ""),
        "allocation": ("join", "allocation.instrument_id; instrument.primary_symbol", ""),
    },
    "optionID": {
        "order_event": ("join", "order_event.instrument_id; option_attributes.occ_symbol", ""),
        "*": ("join", "{table}.order_event_id; order_event.instrument_id; option_attributes.occ_symbol", ""),
        "allocation": ("join", "allocation.instrument_id; option_attributes.occ_symbol", ""),
    },
    "underlying": {
        "order_event": ("direct", "order_event.underlying_symbol", ""),
        "*": ("join", "{table}.order_event_id; order_event.underlying_symbol", ""),
    },
    "manualFlag": {
        "*": ("direct", "{table}.manual_flag", ""),
    },
    "electronicDupFlag": {
        "*": ("direct", "{table}.electronic_dup_flag", ""),
    },
    "electronicTimestamp": {
        "*": ("direct", "{table}.electronic_timestamp", ""),
    },
    "seqNum": {
        "quote_event": ("direct", "quote_event.sequence_number", ""),
        "*": ("none", N, ""),
    },
    "originatingIMID": {
        "order_event": ("join", "order_event.originating_party_role_id; party_identifier.id_value", "The identifier of type IMID of the firm that first reported the order."),
        "quote_event": ("join", "quote_event.originating_party_role_id; party_identifier.id_value", ""),
        "*": ("join", "{table}.order_event_id; order_event.originating_party_role_id; party_identifier.id_value", ""),
    },
    "infoBarrierID": {
        "*": ("direct", "{table}.info_barrier_id", ""),
        "order_modification": ("join", "order_modification.order_event_id; order_event.info_barrier_id", ""),
    },
    "multiLegInd": {
        "order_event": ("direct", "order_event.multi_leg_flag", ""),
        "*": ("join", "{table}.order_event_id; order_event.multi_leg_flag", ""),
    },
    # ---- keys ----------------------------------------------------------------
    "orderKeyDate": {
        "order_event": ("direct", "order_event.order_key_date", ""),
        "*": ("join", "{table}.order_event_id; order_event.order_key_date", ""),
    },
    "orderID": {
        "order_event": ("direct", "order_event.cat_order_id", "The column's comment calls it CAT-assigned; the firm assigns orderID."),
        "*": ("join", "{table}.order_event_id; order_event.cat_order_id", ""),
    },
    "quoteKeyDate": {
        "quote_event": ("direct", "quote_event.quote_key_date", ""),
        "*": ("join", "order_event.order_request_id; order_request.quote_event_id; quote_event.quote_key_date", "Through the order request that the quote led to."),
    },
    "quoteID": {
        "quote_event": ("direct", "quote_event.quote_id", ""),
        "*": ("join", "order_event.order_request_id; order_request.quote_event_id; quote_event.quote_id", "Through the order request that the quote led to."),
    },
    "tradeKeyDate": {
        "*": ("direct", "execution.key_date", "One column holds the key date of a trade or of a fulfillment."),
    },
    "tradeID": {"*": ("direct", "execution.cat_execution_id", "The column's comment calls it CAT-assigned; the firm assigns tradeID.")},
    "fillKeyDate": {
        "*": ("direct", "execution.key_date", "One column holds the key date of a trade or of a fulfillment."),
    },
    "fulfillmentID": {"*": ("direct", "execution.cat_execution_id", "One ID column serves trades and fulfillments.")},
    "allocationKeyDate": {
        "*": ("direct", "allocation.allocation_key_date", ""),
    },
    "allocationID": {"*": ("direct", "allocation.allocation_id", "The table's own key; there is no separate business ID.")},
    # ---- manual orders -------------------------------------------------------
    "manualOrderKeyDate": {
        "order_event": ("join", "order_event.manual_order_event_id; order_event.order_key_date", "The key date of the manual order this message repeats."),
        "order_modification": ("join", "order_modification.manual_order_event_id; order_event.order_key_date", "The key date of the manual order this message repeats."),
        "*": ("none", N, ""),
    },
    "manualOrderID": {
        "order_modification": ("direct", "order_modification.manual_order_id", ""),
        "order_event": ("join", "order_event.order_request_id; order_request.manual_order_id", ""),
        "*": ("none", N, ""),
    },
    # ---- order terms ---------------------------------------------------------
    "deptType": {"*": ("join", "order_event.order_request_id; order_request.dept_type",
        "On the order request. The values in its comment have not been checked against the spec. order_event.desk_type is a different list.")},
    "solicitationFlag": {"*": ("direct", "order_event.solicitation_flag", "")},
    "RFQID": {"*": ("join", "order_event.order_request_id; order_request.quote_event_id; quote_event.quote_request_id; quote_request.quote_req_id", "Three joins.")},
    "side": {
        "order_event": ("translate", "order_event.side", "Words (BUY, SELL_SHORT) for CAT's codes."),
        "allocation": ("join", "allocation.order_event_id; order_event.side", "The order's side, in words."),
        "*": ("join", "{table}.order_event_id; order_event.side", "The order's side, in words."),
    },
    "price": {
        "order_event": ("direct", "order_event.price", ""),
        "order_modification": ("direct", "order_modification.price", "The price as it stands after the modification."),
        "order_route": ("join", "order_route.order_event_id; order_event.price", "The order's price; a route has none of its own."),
        "execution": ("direct", "execution.execution_price", ""),
        "allocation": ("direct", "allocation.allocated_price", ""),
    },
    "quantity": {
        "order_event": ("direct", "order_event.quantity", ""),
        "order_modification": ("direct", "order_modification.quantity", "The quantity as it stands after the modification."),
        "order_route": ("join", "order_route.order_event_id; order_event.quantity", "The order's quantity; a route has none of its own."),
        "execution": ("direct", "execution.execution_quantity", ""),
        "allocation": ("direct", "allocation.allocated_quantity", ""),
    },
    "minQty": {
        "order_event": ("direct", "order_event.min_quantity", ""),
        "order_route": ("join", "order_route.order_event_id; order_event.min_quantity", ""),
        "order_modification": ("direct", "order_modification.min_quantity", ""),
    },
    "leavesQty": {
        "order_event": ("direct", "order_event.leaves_qty", ""),
        "order_modification": ("direct", "order_modification.leaves_qty", ""),
        "*": ("join", "{table}.order_event_id; order_event.leaves_qty", "The order's current figure, not the figure at the event."),
    },
    "orderType": {
        "order_event": ("translate", "order_event.order_type", "The model's order types, wider than CAT's list."),
        "*": ("join", "{table}.order_event_id; order_event.order_type", "The order's type, in the model's words."),
    },
    "timeInForce": {
        "order_event": ("translate", "order_event.time_in_force; order_event.expire_timestamp", "FIX-style words; CAT's value carries a date for some."),
        "*": ("join", "{table}.order_event_id; order_event.time_in_force", ""),
    },
    "tradingSession": {
        "*": ("translate", "{table}.trading_session", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    "handlingInstructions": {
        "order_event": ("translate", "order_event.handling_instructions", "A pipe-delimited list; CAT's field is a list of names, some with a value."),
        "*": ("join", "{table}.order_event_id; order_event.handling_instructions", ""),
    },
    "custDspIntrFlag": {
        "*": ("direct", "{table}.cust_dsp_intr_flag", ""),
    },
    "firmDesignatedID": {
        "order_event": ("join", "order_event.customer_account_id; account.firm_designated_id", ""),
        "allocation": ("join", "allocation.allocated_account_id; account.firm_designated_id", ""),
        "quote_event": ("join", "quote_event.account_id; account.firm_designated_id", ""),
        "*": ("join", "{table}.order_event_id; order_event.customer_account_id; account.firm_designated_id", ""),
    },
    "accountHolderType": {
        "order_event": ("join", "order_event.order_request_id; order_request.account_holder_type", "On the order request; account.account_holder_type holds it for the account."),
        "quote_event": ("join", "quote_event.account_id; account.account_holder_type", ""),
        "allocation": ("join", "allocation.allocated_account_id; account.account_holder_type", ""),
    },
    "affiliateFlag": {
        "*": ("direct", "{table}.affiliate_flag", ""),
        "order_modification": ("join", "order_modification.order_event_id; order_event.affiliate_flag", ""),
    },
    "AffiliateFlag": {"*": ("direct", "{table}.affiliate_flag", "")},
    "negotiatedTradeFlag": {
        "*": ("direct", "order_event.negotiated_trade_flag", ""),
    },
    "representativeInd": {"*": ("none", N, "")},
    "atsDisplayInd": {
        "order_event": ("direct", "order_event.ats_display_ind", ""),
        "*": ("join", "{table}.order_event_id; order_event.ats_display_ind", ""),
    },
    "displayPrice": {"*": ("none", N, "")},
    "workingPrice": {"*": ("none", N, "")},
    "displayQty": {
        "order_event": ("direct", "order_event.display_quantity", ""),
        "*": ("join", "{table}.order_event_id; order_event.display_quantity", ""),
    },
    "atsOrderType": {"*": ("none", N, "")},
    "nbbPrice": {"*": ("none", N, "")},
    "nbbQty": {"*": ("none", N, "")},
    "nboPrice": {"*": ("none", N, "")},
    "nboQty": {"*": ("none", N, "")},
    "nbboSource": {"*": ("none", N, "")},
    "nbboTimestamp": {"*": ("none", N, "")},
    "netPrice": {
        "*": ("direct", "{table}.net_price", ""),
    },
    "BFMMFlag": {
        "*": ("direct", "{table}.bfmm_flag", ""),
    },
    "openCloseIndicator": {
        "order_event": ("translate", "order_event.open_close_indicator", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
        "order_modification": ("translate", "order_modification.open_close_indicator", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
        "*": ("join", "{table}.order_event_id; order_event.open_close_indicator", ""),
    },
    "exchOriginCode": {
        "*": ("direct", "order_route.exch_origin_code", ""),
    },
    "triggerPrice": {
        "*": ("direct", "order_event.trigger_price", ""),
    },
    "pairedOrderID": {
        "*": ("direct", "{table}.paired_order_id", ""),
    },
    "cancelQty": {
        "*": ("direct", "{table}.cancel_quantity", ""),
    },
    "initiator": {
        "order_modification": ("translate", "order_modification.modification_source", "CLIENT, ALGO, COMPLIANCE, MARKET for CAT's list."),
        "*": ("translate", "{table}.initiator", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    "requestTimestamp": {
        "*": ("direct", "{table}.request_timestamp", ""),
    },
    "priorOrderKeyDate": {
        "order_event": ("join", "order_event.prior_order_event_id; order_event.order_key_date", ""),
        "order_modification": ("join", "order_modification.prior_order_id; order_event.order_key_date", ""),
        "*": ("join", "{table}.order_event_id; order_event.prior_order_event_id; order_event.order_key_date", "The order's prior order; whether a route can have a prior order of its own is not settled in the model."),
    },
    "priorOrderID": {
        "order_event": ("direct", "order_event.original_order_id", ""),
        "order_modification": ("join", "order_modification.prior_order_id; order_event.cat_order_id", "The column holds the prior row's key, not the prior orderID."),
        "*": ("join", "{table}.order_event_id; order_event.original_order_id", "The order's prior order ID."),
    },
    "parentOrderKeyDate": {
        "order_event": ("join", "order_event.parent_order_id; order_event.order_key_date", ""),
        "*": ("join", "{table}.order_event_id; order_event.parent_order_id; order_event.order_key_date", ""),
    },
    "parentOrderID": {
        "order_event": ("join", "order_event.parent_order_id; order_event.cat_order_id", "The column holds the parent row's key."),
        "*": ("join", "{table}.order_event_id; order_event.parent_order_id; order_event.cat_order_id", ""),
    },
    "aggregatedOrders": {
        "order_event": ("join", "order_aggregation.representative_order_event_id", "One row of order_aggregation for each order represented."),
        "*": ("join", "order_aggregation.order_modification_id", "The list as restated by the modification."),
    },
    "aggregatedOrders.orderID": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.cat_order_id", ""),
    },
    "aggregatedOrders.orderKeyDate": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.order_key_date", ""),
    },
    "aggregatedOrders.quantity": {
        "*": ("direct", "order_aggregation.represented_quantity", ""),
    },
    "aggregatedOrders.originatingIMID": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.originating_party_role_id; party_identifier.id_value", ""),
    },
    # ---- routes --------------------------------------------------------------
    "senderIMID": {
        "order_route": ("join", "order_route.sender_party_role_id; party_identifier.id_value", ""),
        "order_event": ("join", "order_event.sender_party_role_id; party_identifier.id_value", ""),
        "quote_event": ("join", "quote_route.sender_party_role_id; party_identifier.id_value", ""),
        "*": ("join", "{table}.order_event_id; order_event.sender_party_role_id; party_identifier.id_value", ""),
    },
    "receiverIMID": {
        "order_route": ("join", "order_route.receiver_party_role_id; party_identifier.id_value", ""),
        "quote_event": ("join", "quote_route.receiver_party_role_id; party_identifier.id_value", ""),
        "order_event": ("join", "order_event.reporter_party_role_id; party_identifier.id_value", "On an order received, the receiver is the reporting firm."),
        "*": ("join", "{table}.order_event_id; order_event.reporter_party_role_id; party_identifier.id_value", "On an order received, the receiver is the reporting firm."),
    },
    "senderType": {
        "order_event": ("translate", "order_event.sender_type", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
        "*": ("join", "{table}.order_event_id; order_event.sender_type", ""),
    },
    "destination": {
        "order_route": ("join", "order_route.receiver_party_role_id; party_identifier.id_value; order_route.destination_venue_id; venue.cat_exchange_id", "A firm by its IMID; an exchange or facility by venue.cat_exchange_id."),
        "quote_event": ("join", "quote_route.receiver_party_role_id; party_identifier.id_value; quote_route.destination_venue_id; venue.cat_exchange_id", "A firm by its IMID; a facility by venue.cat_exchange_id."),
        "*": ("join", "order_route.order_event_id; order_route.receiver_party_role_id; party_identifier.id_value; order_route.destination_venue_id; venue.cat_exchange_id", "Reached through the order's route."),
    },
    "destinationType": {
        "order_route": ("translate", "order_route.destination_type", "Words for CAT's codes."),
        "quote_event": ("translate", "quote_route.destination_type", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
        "*": ("join", "order_route.order_event_id; order_route.destination_type", "A supplement to an order carries its route's destination; reached through the order's route."),
    },
    "routedOrderID": {
        "order_route": ("direct", "order_route.routed_order_id", ""),
        "order_event": ("direct", "order_event.routed_order_id", ""),
        "order_modification": ("join", "order_modification.order_event_id; order_event.routed_order_id", "The ID the order arrived under; a modification has none of its own."),
    },
    "priorRoutedOrderID": {"*": ("direct", "order_route.prior_routed_order_id", "")},
    "session": {
        "order_route": ("direct", "order_route.session_id", ""),
        "quote_event": ("direct", "quote_route.session_id", ""),
        "*": ("join", "order_route.order_event_id; order_route.session_id", "Reached through the order's route."),
    },
    "isoInd": {"*": ("translate", "order_route.iso_indicator", "A Boolean; CAT's field is a code.")},
    "IsoInd": {"*": ("translate", "order_route.iso_indicator", "A Boolean; CAT's field is a code.")},
    "routeRejectedFlag": {"*": ("derive", "order_route.route_status", "From the status REJECTED.")},
    "dupROIDCond": {
        "order_route": ("direct", "order_route.dup_roid_cond", ""),
        "quote_event": ("direct", "quote_route.dup_roid_cond", ""),
    },
    "DupROIDCond": {
        "*": ("direct", "order_route.dup_roid_cond", ""),
    },
    "receivingDeskType": {
        "*": ("translate", "order_route.receiving_desk_type", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    "deskOrderID": {
        "*": ("direct", "order_route.desk_order_id", ""),
    },
    "priorDeskOrderID": {
        "*": ("direct", "order_route.prior_desk_order_id", ""),
    },
    # ---- multi-leg -----------------------------------------------------------
    "numberOfLegs": {"*": ("derive", "order_leg.order_event_id", "A count of the order's legs.")},
    "priceType": {
        "order_event": ("translate", "order_event.multi_leg_price_type", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
        "order_modification": ("translate", "order_modification.multi_leg_price_type", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
        "*": ("join", "{table}.order_event_id; order_event.multi_leg_price_type", ""),
    },
    "legDetails": {
        "order_event": ("join", "order_leg.order_event_id", "One row of order_leg for each leg."),
        "*": ("join", "{table}.order_event_id; order_leg.order_event_id", "The legs of the order; a route or a modification has no legs of its own."),
    },
    "legDetails.legRefID": {"*": ("direct", "order_leg.leg_reference_id", "")},
    "legDetails.symbol": {"*": ("join", "order_leg.instrument_id; instrument.primary_symbol", "")},
    "legDetails.optionID": {"*": ("join", "order_leg.instrument_id; option_attributes.occ_symbol", "")},
    "legDetails.openCloseIndicator": {
        "*": ("translate", "order_leg.open_close_indicator", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    "legDetails.side": {"*": ("translate", "order_leg.leg_side", "Words for CAT's codes.")},
    "legDetails.legRatioQuantity": {"*": ("direct", "order_leg.leg_ratio", "")},
    # ---- quotes --------------------------------------------------------------
    "onlyOneQuoteFlag": {
        "*": ("direct", "quote_event.only_one_quote_flag", ""),
    },
    "bidPrice": {"*": ("direct", "quote_event.bid_price", "")},
    "bidQty": {"*": ("direct", "quote_event.bid_quantity", "")},
    "askPrice": {"*": ("direct", "quote_event.ask_price", "")},
    "askQty": {"*": ("direct", "quote_event.ask_quantity", "")},
    "unsolicitedInd": {
        "*": ("translate", "quote_event.unsolicited_ind", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    "unpricedInd": {
        "*": ("direct", "quote_event.unpriced_flag", ""),
    },
    "representativeQuoteInd": {"*": ("none", N, "")},
    "askAggregatedOrders": {
        "*": ("join", "order_aggregation.quote_event_id; order_aggregation.quote_side", "The rows of order_aggregation on the ask side of the quote."),
    },
    "bidAggregatedOrders": {
        "*": ("join", "order_aggregation.quote_event_id; order_aggregation.quote_side", "The rows of order_aggregation on the bid side of the quote."),
    },
    "askAggregatedOrders.orderID": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.cat_order_id", ""),
    },
    "askAggregatedOrders.orderKeyDate": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.order_key_date", ""),
    },
    "askAggregatedOrders.quantity": {
        "*": ("direct", "order_aggregation.represented_quantity", ""),
    },
    "askAggregatedOrders.originatingIMID": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.originating_party_role_id; party_identifier.id_value", ""),
    },
    "bidAggregatedOrders.orderID": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.cat_order_id", ""),
    },
    "bidAggregatedOrders.orderKeyDate": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.order_key_date", ""),
    },
    "bidAggregatedOrders.quantity": {
        "*": ("direct", "order_aggregation.represented_quantity", ""),
    },
    "bidAggregatedOrders.originatingIMID": {
        "*": ("join", "order_aggregation.represented_order_event_id; order_event.originating_party_role_id; party_identifier.id_value", ""),
    },
    "routedQuoteID": {
        "*": ("direct", "quote_route.routed_quote_id", ""),
    },
    "quoteRejectedFlag": {
        "*": ("direct", "quote_route.quote_rejected_flag", ""),
    },
    "receivedQuoteID": {
        "*": ("direct", "quote_route.received_quote_id", ""),
    },
    "quoteWantedInd": {
        "*": ("translate", "quote_event.quote_wanted_ind", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    "priorQuoteKeyDate": {
        "*": ("join", "quote_event.prior_quote_id; quote_event.quote_key_date", ""),
    },
    "priorQuoteID": {"*": ("join", "quote_event.prior_quote_id; quote_event.quote_id", "The column holds the prior row's key.")},
    "mpStatusCode": {
        "*": ("translate", "quote_event.mp_status_code", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    # ---- trades and fulfillments ---------------------------------------------
    "cancelFlag": {
        "execution": ("direct", "execution.cancel_flag", ""),
        "allocation": ("derive", "allocation.allocation_status", "From the status CANCELLED."),
    },
    "cancelTimestamp": {
        "execution": ("direct", "execution.cancel_timestamp", ""),
        "allocation": ("direct", "allocation.cancel_timestamp", ""),
    },
    "capacity": {"*": ("translate", "execution.capacity", "Words for CAT's codes.")},
    "tapeTradeID": {
        "*": ("direct", "execution.tape_trade_id", ""),
    },
    "marketCenterID": {
        "*": ("join", "execution.trade_report_venue_id; execution.execution_venue_id; venue.cat_market_center_id", "Where an equity trade was reported; where an option trade occurred."),
    },
    "sideDetailsInd": {"*": ("none", N, "")},
    "reportingExceptionCode": {"*": ("none", N, "")},
    "clearingFirm": {
        "*": ("join", "clearing_record.execution_id; clearing_record.clearing_member_party_id; party_identifier.id_value", "The clearing member's identifier of type CLEARING_NUMBER."),
    },
    "counterparty": {
        "*": ("join", "execution.contra_party_role_id; party_identifier.id_value", "The contra party's identifier of type IMID."),
    },
    "fulfillmentLinkType": {"*": ("none", N, "")},
    "priorFillKeyDate": {
        "*": ("join", "execution.prior_execution_id; execution.key_date", ""),
    },
    "priorFulfillmentID": {
        "*": ("join", "execution.prior_execution_id; execution.cat_execution_id", ""),
    },
    "buyDetails": {
        "*": ("join", "execution_side.execution_id; execution_side.side_role", "The row of execution_side whose role is BUY."),
    },
    "sellDetails": {
        "*": ("join", "execution_side.execution_id; execution_side.side_role", "The row of execution_side whose role is SELL."),
    },
    "clientDetails": {
        "*": ("join", "execution_side.execution_id; execution_side.side_role", "The row of execution_side whose role is CLIENT."),
    },
    "firmDetails": {
        "*": ("join", "execution_side.execution_id; execution_side.side_role", "The row of execution_side whose role is FIRM."),
    },
    "sideDetails.orderKeyDate": {
        "*": ("join", "execution_side.order_event_id; order_event.order_key_date", ""),
    },
    "sideDetails.orderID": {
        "*": ("join", "execution_side.order_event_id; order_event.cat_order_id", ""),
    },
    "sideDetails.side": {
        "*": ("translate", "execution_side.side", "In words."),
    },
    "sideDetails.quantity": {
        "*": ("direct", "execution_side.quantity", ""),
    },
    "sideDetails.firmDesignatedID": {
        "*": ("join", "execution_side.account_id; account.firm_designated_id", ""),
    },
    "sideDetails.accountHolderType": {
        "*": ("join", "execution_side.account_id; account.account_holder_type", ""),
    },
    "sideDetails.originatingIMID": {
        "*": ("join", "execution_side.order_event_id; order_event.originating_party_role_id; party_identifier.id_value", ""),
    },
    "sideDetails.BFMMFlag": {
        "*": ("direct", "execution_side.bfmm_flag", ""),
    },
    # ---- allocations ---------------------------------------------------------
    "institutionFlag": {
        "*": ("join", "allocation.allocated_account_id; account.institution_flag", ""),
    },
    "tradeDate": {
        "*": ("direct", "allocation.trade_date", ""),
    },
    "settlementDate": {"*": ("direct", "allocation.settlement_date", "")},
    "allocationType": {
        "*": ("translate", "allocation.allocation_type", "The order system's own values; the mapping to CAT's list is made when the record is derived."),
    },
    "DVPCustodianID": {
        "*": ("join", "allocation.allocated_account_id; account.custodian_party_id; party_identifier.id_value", "The custodian's clearing number (CLEARING_NUMBER) or, for a bank, its DTC number (DTCC_PARTICIPANT, a reading of this model). The word FOREIGN, where it has neither, is set when the record is derived."),
    },
    "correspondentCRD": {"*": ("direct", "allocation.correspondent_crd", "")},
    "newOrderFDID": {"*": ("direct", "allocation.new_order_fdid", "")},
    "allocationInstructionTime": {
        "*": ("direct", "allocation.allocation_instruction_time", ""),
    },
    "occClearingMemberID": {
        "*": ("join", "clearing_record.allocation_id; clearing_record.clearing_member_party_id; party_identifier.id_value", "The clearing member's identifier of type OCC_CLEARING_MEMBER."),
    },
    "priorAllocationKeyDate": {
        "*": ("join", "allocation.prior_allocation_id; allocation.allocation_key_date", ""),
    },
    "priorAllocationID": {
        "*": ("direct", "allocation.prior_allocation_id", "The key of the allocation amended, which is its allocation ID."),
    },
}

SIDE_GROUPS = ("buyDetails", "sellDetails", "clientDetails", "firmDetails")

# Who would supply a field that has no source, or a partial one (the owner's
# decision of 2026-12-31: split by ownership). A design reading, made against the
# definitions in Appendix G of the pinned spec (PDF pp.412-442).
#   order_system   a fact of the order's life that the firm's order system knows
#   reference_data a fact about a party, an account or a venue, kept as master data
#   reporting      assigned or worked out by the firm's CAT reporting step, or sent back by CAT
#   market_data    the national best bid and offer at the time of the event
OWNERS = ("order_system", "reference_data", "reporting", "market_data")

# The twelve fields whose description in Appendix G opens "ATS only field"
# (PDF pp.414-442). A firm that runs no alternative trading system does not report them.
ATS_ONLY_FIELDS = frozenset((
    "atsDisplayInd", "atsOrderType", "displayPrice", "displayQty", "nbboSource", "nbboTimestamp",
    "nbbPrice", "nbbQty", "nboPrice", "nboQty", "seqNum", "workingPrice",
))
_OWNER_FIELDS = {
    "reporting": (
        "errorROEID firmROEID sideDetailsInd reportingExceptionCode representativeInd "
        "representativeQuoteInd fulfillmentLinkType"
    ),
    "market_data": "nbbPrice nbbQty nboPrice nboQty nbboSource nbboTimestamp",
    "reference_data": (
        "originatingIMID destination receiverIMID senderIMID CATReporterIMID senderType firmDesignatedID "
        "accountHolderType institutionFlag marketCenterID clearingFirm counterparty DVPCustodianID occClearingMemberID"
    ),
    "order_system": (
        "orderKeyDate manualOrderKeyDate parentOrderKeyDate priorOrderKeyDate quoteKeyDate priorQuoteKeyDate "
        "tradeKeyDate fillKeyDate priorFillKeyDate allocationKeyDate priorAllocationKeyDate "
        "electronicDupFlag electronicTimestamp tradingSession custDspIntrFlag aggregatedOrders "
        "askAggregatedOrders bidAggregatedOrders orderID quantity negotiatedTradeFlag seqNum displayPrice workingPrice "
        "atsOrderType netPrice BFMMFlag dupROIDCond DupROIDCond pairedOrderID cancelQty receivingDeskType deskOrderID "
        "priorDeskOrderID priorOrderID initiator requestTimestamp price minQty unpricedInd manualFlag routedQuoteID "
        "quoteRejectedFlag destinationType session receivedQuoteID quoteWantedInd mpStatusCode onlyOneQuoteFlag "
        "unsolicitedInd tapeTradeID buyDetails sellDetails clientDetails firmDetails priorFulfillmentID cancelTimestamp "
        "allocationType allocationInstructionTime priorAllocationID openCloseIndicator exchOriginCode underlying "
        "priceType legDetails triggerPrice tradeDate"
    ),
}
OWNER_OF = {field: owner for owner, fields in _OWNER_FIELDS.items() for field in fields.split()}
OWNER_NOTES = {
    "errorROEID": "CAT sends it back in its error feedback.",
    "firmROEID": "The reporter assigns it to each record (Appendix G).",
    "sideDetailsInd": "Follows from which sides of the trade the reporter fills in.",
    "representativeInd": "Judgement: a classification for reporting, worked out from whether the order represents client orders.",
    "representativeQuoteInd": "Judgement: as representativeInd, for a quote.",
    "fulfillmentLinkType": "Judgement: a classification for reporting, worked out from how the fulfillment came about.",
    "reportingExceptionCode": "Judgement: the reason no tape identifier was supplied; the trade reporting step knows it.",
    "electronicDupFlag": "Judgement: the order system knows that an electronic message repeats a manual event.",
    "dupROIDCond": "Judgement: the routing system knows that it reused a routed order ID.",
    "DupROIDCond": "Judgement: as dupROIDCond.",
    "originatingIMID": "Judgement: used after a merger or acquisition (Appendix G); kept with the firm's identifiers.",
    "senderType": "Judgement: the kind of sender is a fact about the counterparty.",
    "institutionFlag": "A fact about the account (FINRA Rule 4512(c), Appendix G).",
}


def ddl_columns() -> dict[str, set[str]]:
    """Table -> its columns, from the Delta DDL."""
    tables: dict[str, set[str]] = {}
    for name, body, *_ in find_create_tables(DDL.read_text(encoding="utf-8")):
        cols = {m.group(1) for m in re.finditer(r"^\s*(\w+)\s+[A-Z]+", body, re.M)}
        tables[name.split(".")[-1]] = cols - {"CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK"}
    return tables


def active_events() -> dict[str, str]:
    """Event code -> name, for the events not retired."""
    with EVENT_TYPES.open(encoding="utf-8", newline="") as handle:
        return {r["message_type"]: r["event_name"] for r in csv.DictReader(handle) if not r["retired_from"]}


def table_of(event_code: str) -> str:
    """The transactional table that holds an event."""
    suffix = event_code[2:]
    for table, suffixes in TABLE_BY_SUFFIX.items():
        if suffix in suffixes:
            return table
    raise KeyError(f"no table is assigned to event {event_code}")


def read_extract(product: str) -> dict[str, list[dict[str, str]]]:
    """Event code -> its rows in the spec's order."""
    events: dict[str, list[dict[str, str]]] = collections.OrderedDict()
    with EXTRACTS[product].open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            events.setdefault(row["event_code"], []).append(row)
    return events


def qualified_fields(rows: list[dict[str, str]]) -> list[tuple[str, str]]:
    """(field as keyed in SOURCES, requirement) for one event; sub-fields take their group's name."""
    by_seq = {r["seq"]: r["field_name"] for r in rows if r["seq"].isdigit()}
    groups_present = [r["field_name"] for r in rows if r["seq"].isdigit() and r["field_name"] in GROUP_FIELDS]
    out: list[tuple[str, str]] = []
    for row in rows:
        name, seq = row["field_name"], row["seq"]
        if name in PLACEHOLDERS:
            continue
        if seq.isdigit():
            out.append((name, row["include_key"]))
            continue
        parent = by_seq.get(seq.split(".")[0])
        if parent is None:  # "<seq>.1.n": shared by the event's detail groups
            parent = next(g for g in groups_present if g in SIDE_GROUPS or g.endswith("AggregatedOrders"))
        if parent in SIDE_GROUPS:
            parent = "sideDetails"
        out.append((f"{parent}.{name}", row["include_key"]))
    return out


def source_for(field: str, table: str) -> tuple[str, str, str]:
    """The entry for a field on a table: the table's own, else the fallback."""
    entry = SOURCES.get(field)
    if entry is None and "." in field:
        entry = SOURCES.get(field.split(".")[0] + ".*")
    if entry is None:
        raise KeyError(f"no source entry for field {field}")
    how, columns, note = entry.get(table) or entry.get("*") or (None, None, None)
    if how is None:
        raise KeyError(f"field {field} has no entry for table {table}")
    return how, columns.replace("{table}", table), note


def out_of_scope(field: str, table: str) -> bool:
    """True for a field the firm modelled never reports.

    The owner's decision (2026-12-31): the firm runs no alternative trading system,
    so the ATS only fields need no source. seqNum stays in scope on the quote events,
    where its Include Key is R or C; that point is open.
    """
    name = field.split(".")[-1]
    return name in ATS_ONLY_FIELDS and not (name == "seqNum" and table == "quote_event")


def build_rows() -> list[dict[str, str]]:
    """One row per product, table and field, with the events that carry it."""
    events = active_events()
    rows: dict[tuple[str, str, str], dict] = collections.OrderedDict()
    for product in EXTRACTS:
        for code, event_rows in read_extract(product).items():
            if code not in events:
                continue
            table = table_of(code)
            for field, requirement in qualified_fields(event_rows):
                key = (product, table, field)
                row = rows.setdefault(key, {"events": [], "required": []})
                if code not in row["events"]:
                    row["events"].append(code)
                if requirement == "R" and code not in row["required"]:
                    row["required"].append(code)
    out = []
    for (product, table, field), row in rows.items():
        how, columns, note = source_for(field, table)
        out.append({
            "product": product, "table": table, "cat_field": field,
            "events": " ".join(row["events"]), "required_on": " ".join(row["required"]),
            "how": how, "source_columns": columns,
            "owner": OWNER_OF[field.split(".")[-1]] if how in ("none", "partial") else "",
            "ats_only": "Y" if field.split(".")[-1] in ATS_ONLY_FIELDS else "",
            "in_scope": "N" if out_of_scope(field, table) else "Y",
            "note": note, "owner_note": OWNER_NOTES.get(field.split(".")[-1], "") if how in ("none", "partial") else "",
        })
    return out


def check_rows(rows: list[dict[str, str]], tables: dict[str, set[str]]) -> list[str]:
    """Faults: an unknown kind, a missing or unneeded source, a column the DDL does not have."""
    faults = []
    for row in rows:
        where = f"{row['product']} {row['table']} {row['cat_field']}"
        if row["how"] not in HOWS:
            faults.append(f"{where}: unknown kind {row['how']!r}")
        if (row["owner"] in OWNERS) != (row["how"] in ("none", "partial")):
            faults.append(f"{where}: owner {row['owner']!r} with kind {row['how']}")
        if (row["how"] == "none") != (row["source_columns"] == ""):
            faults.append(f"{where}: kind {row['how']} with source {row['source_columns']!r}")
        for column in filter(None, row["source_columns"].split("; ")):
            table, _, name = column.partition(".")
            if name not in tables.get(table, set()):
                faults.append(f"{where}: {column} is not in the DDL")
    return faults


def event_code_notes(tables: dict[str, set[str]]) -> list[tuple[str, str, str]]:
    """(table, code, fault) for codes named in a cat_event_type comment that are wrong for the table."""
    with EVENT_TYPES.open(encoding="utf-8", newline="") as handle:
        every = {r["message_type"]: r for r in csv.DictReader(handle)}
    notes = []
    text = DDL.read_text(encoding="utf-8")
    for name, body, *_ in find_create_tables(text):
        table = name.split(".")[-1]
        match = re.search(r"^\s*cat_event_type\s+[^\n]*COMMENT '((?:[^']|'')*)'", body, re.M)
        if not match or table not in TABLE_BY_SUFFIX and table not in ("order_request", "quote_request", "execution_leg"):
            continue
        for code in sorted(set(re.findall(r"\b(M[EOL][A-Z]{2,4}|E[A-Z]{2})\b", match.group(1)))):
            if code not in every:
                notes.append((table, code, "not a CAT IM event code"))
            elif every[code]["retired_from"]:
                notes.append((table, code, f"retired from {every[code]['retired_from']}"))
            elif table in TABLE_BY_SUFFIX and table_of(code) != table:
                notes.append((table, code, f"this model holds it in {table_of(code)}"))
            elif table not in TABLE_BY_SUFFIX:
                notes.append((table, code, f"this model holds it in {table_of(code)}; {table} holds no CAT event"))
    return notes


def to_csv(rows: list[dict[str, str]]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def to_markdown(rows: list[dict[str, str]], tables: dict[str, set[str]]) -> str:
    events = active_events()
    products = list(EXTRACTS)
    lines = [
        "# Order-system fit-gap",
        "",
        "Generated by `scripts/build_oms_fit_gap.py`. Do not edit by hand; change `SOURCES` in the script and run it.",
        "",
        "## What this is",
        "",
        f"The transactional model (`ddl/CAT_PreTrade_DDL_DeltaLake.sql`, {len(tables)} tables) is the shape of an order management system: "
        "order requests, orders, routes, modifications, executions, allocations and quotes. "
        "This report asks one question of it: for every field of every active CAT event, is there a column that would supply the value?",
        "",
        "The fields and their requirements are read from the spec extracts in `primary-sources/` "
        f"({len(events)} active events). The answer for each field is this model's design reading, held in the script. "
        "It says whether a column exists. It does not say what CAT means by a field, and a `direct` is not a claim that the values already match the spec's format.",
        "",
        "| Kind | Meaning |",
        "|---|---|",
        "| direct | A column holds the value |",
        "| translate | A column holds the meaning in another vocabulary, such as BUY for B or a Boolean for a code |",
        "| join | A column on another table, reached by a foreign key |",
        "| derive | Worked out from other columns or from a row's status |",
        "| partial | A source covers some cases, or some of the sub-fields, only |",
        "| none | No source in the model |",
        "",
        "A field is counted once for each table that has to supply it, because the same field can have a source on one table and none on another. "
        "The two placeholder names, `retiredFieldPosition` and `reservedForFutureUse`, are left out: they carry no value.",
        "",
        "## Result",
        "",
    ]

    def tally(selected: list[dict[str, str]]) -> list[int]:
        counts = collections.Counter(r["how"] for r in selected)
        return [counts[h] for h in HOWS]

    lines += ["| Product | Fields to supply | " + " | ".join(HOWS) + " | With some source |", "|---|---|" + "---|" * (len(HOWS) + 1)]
    for product in products + ["all"]:
        selected = [r for r in rows if product in ("all", r["product"])]
        counts = tally(selected)
        with_source = len(selected) - counts[-1]
        label = "**All**" if product == "all" else product
        lines.append(f"| {label} | {len(selected)} | " + " | ".join(map(str, counts)) + f" | {with_source} ({with_source * 100 // len(selected)}%) |")
    lines += ["", "Fields that are required on at least one event:", "",
              "| Product | Required fields | " + " | ".join(HOWS) + " |", "|---|---|" + "---|" * len(HOWS)]
    for product in products + ["all"]:
        selected = [r for r in rows if product in ("all", r["product"]) and r["required_on"]]
        label = "**All**" if product == "all" else product
        lines.append(f"| {label} | {len(selected)} | " + " | ".join(map(str, tally(selected))) + " |")

    lines += ["", "By table:", "", "| Table | Events | Fields to supply | " + " | ".join(HOWS) + " |", "|---|---|---|" + "---|" * len(HOWS)]
    for table in TABLE_BY_SUFFIX:
        selected = [r for r in rows if r["table"] == table]
        codes = sorted({c for r in selected for c in r["events"].split()})
        lines.append(f"| `{table}` | {len(codes)} | {len(selected)} | " + " | ".join(map(str, tally(selected))) + " |")

    lines += ["", "## Required fields with no source", "",
              "These stop a record from being reported at all. One line per field; the events are those that require it.", "",
              "| Field | Table | Products | Required on | Note |", "|---|---|---|---|---|"]
    gaps: dict[tuple[str, str], dict] = collections.OrderedDict()
    for row in rows:
        if row["how"] == "none" and row["required_on"]:
            gap = gaps.setdefault((row["cat_field"], row["table"]), {"products": [], "events": [], "note": row["note"]})
            gap["products"].append(row["product"])
            gap["events"] += row["required_on"].split()
    for (field, table), gap in sorted(gaps.items(), key=lambda item: (-len(item[1]["events"]), item[0])):
        lines.append(f"| `{field}` | `{table}` | {', '.join(gap['products'])} | {len(gap['events'])} events: {' '.join(gap['events'])} | {gap['note']} |")

    gap_rows = [r for r in rows if r["owner"]]
    lines += ["", "## Who owns each gap", "",
              "The owner's decision (2026-12-31) is to split the gaps by ownership: the order-system model gains only the facts an order system knows, "
              "and the rest is supplied where it belongs. Each field with no source, or a partial one, is given an owner here. "
              "This is a design reading made against the definitions in Appendix G of the pinned spec (PDF pp.412-442); "
              "the ones marked as judgement in the CSV's `owner_note` are the least certain.", "",
              "| Owner | What it means | Gaps | Of them required on some event | Fields for an ATS only |", "|---|---|---|---|---|"]
    meanings = {
        "order_system": "A fact of the order's life that the firm's order system knows",
        "reference_data": "A fact about a party, an account or a venue, kept as master data",
        "reporting": "Assigned or worked out by the firm's CAT reporting step, or sent back by CAT",
        "market_data": "The national best bid and offer at the time of the event",
    }
    for owner in OWNERS:
        selected = [r for r in gap_rows if r["owner"] == owner]
        lines.append(f"| {owner} | {meanings[owner]} | {len(selected)} | {sum(1 for r in selected if r['required_on'])} | {sum(1 for r in selected if r['ats_only'])} |")
    lines.append(f"| **All** | | {len(gap_rows)} | {sum(1 for r in gap_rows if r['required_on'])} | {sum(1 for r in gap_rows if r['ats_only'])} |")
    scoped = [r for r in gap_rows if r["in_scope"] == "Y"]
    lines += ["", "### In scope", "",
              "The owner's decision (2026-12-31): the firm modelled runs no alternative trading system. "
              f"The ATS only fields therefore need no source, which takes {len(gap_rows) - len(scoped)} of the {len(gap_rows)} gaps out of scope "
              "and with them the whole of market data. What is left to close:", "",
              "| Owner | " + " | ".join(products) + " | All | Required on some event |", "|---|" + "---|" * (len(products) + 2)]
    for owner in [o for o in OWNERS if any(r["owner"] == o for r in scoped)] + ["all"]:
        selected = [r for r in scoped if owner in ("all", r["owner"])]
        label = "**All**" if owner == "all" else owner
        lines.append(f"| {label} | " + " | ".join(str(sum(1 for r in selected if r["product"] == p)) for p in products)
                     + f" | {len(selected)} | {sum(1 for r in selected if r['required_on'])} |")
    lines += ["", "The order-system gaps in scope, by table (the columns and structures the transactional model has to gain):", "",
              "| Table | " + " | ".join(products) + " | Distinct fields |", "|---|" + "---|" * (len(products) + 1)]
    for table in TABLE_BY_SUFFIX:
        selected = [r for r in scoped if r["owner"] == "order_system" and r["table"] == table]
        lines.append(f"| `{table}` | " + " | ".join(str(sum(1 for r in selected if r["product"] == p)) for p in products)
                     + f" | {len({r['cat_field'] for r in selected})} |")
    lines += ["", "A field for an ATS only is one of the twelve whose description in Appendix G opens \"ATS only field\" (PDF pp.414-442). "
              "A firm that runs no alternative trading system does not report them. One of them, `seqNum`, is also carried by the quote events, "
              "where its Include Key is R or C; there it is kept in scope, and the point is open.", "",
              "The distinct fields behind those rows:", "", "| Owner | Fields |", "|---|---|"]
    for owner in OWNERS:
        names = sorted({r["cat_field"].split(".")[-1] + (" (ATS)" if r["ats_only"] else "") for r in gap_rows if r["owner"] == owner}, key=lambda n: (n.lower(), n))
        lines.append(f"| {owner} | {', '.join('`' + n.replace(' (ATS)', '') + '`' + (' (ATS)' if n.endswith('(ATS)') else '') for n in names)} |")

    lines += ["", "## Event codes in the column comments", "",
              "Each of these tables has a `cat_event_type` column whose comment lists codes. Checked against `primary-sources/cat_im_event_types.csv` "
              "and against the table this model assigns each event to:", "",
              "| Table | Code in the comment | Finding |", "|---|---|---|"]
    for table, code, fault in event_code_notes(tables):
        lines.append(f"| `{table}` | {code} | {fault} |")

    left = collections.Counter(r["owner"] for r in rows if r["owner"] and r["in_scope"] == "Y")
    lines += ["", "## What the model gained, and what is left", "",
              "The first run of this report (2026-12-28) found five things the model had no place for. "
              "The equity change of 2026-12-31 gave four of them a place; the fifth is left out of the order system on purpose.", "",
              "| Gap found | Now |", "|---|---|",
              "| No event table held the time of a key date | `order_event.order_key_date`, `quote_event.quote_key_date`, `execution.key_date`, `allocation.allocation_key_date`; "
              "a prior, parent or manual order's key date is reached through `prior_order_event_id`, `parent_order_id` or `manual_order_event_id` |",
              "| `execution` named one order | `execution_side`: one row for each side of a trade (BUY, SELL) or fulfillment (CLIENT, FIRM), each with its order, quantity and account |",
              "| `order_modification` held one changed field a row, as text | It also holds the order's terms as they stand after the change: price, quantity, minimum quantity, open quantity, trading session, net price |",
              "| `quote_event` had nothing for a quote that travels | `quote_route`: one row each time a quote is sent to, or received from, another firm or a quotation system |",
              "| A list of represented orders was a JSON list of IDs | `order_aggregation`: one row for each order that an order, a modification or a quote stands for |",
              "| No event table has `firmROEID` or `actionType` | Left out on purpose: the reporting step assigns them when the CAT record is derived |",
              "",
              "The change of 2026-12-31 closed the rest of what the model can hold: the option and multi-leg order facts "
              "(`open_close_indicator`, `multi_leg_price_type`, `underlying_symbol`, `exch_origin_code`) and the reference data "
              "(`account.account_holder_type` and `institution_flag`, `venue.cat_exchange_id` and `cat_market_center_id`, the originating firm, "
              "the reporter and the account of a quote, where a trade was reported, and the identifier types CLEARING_NUMBER and OCC_CLEARING_MEMBER).",
              "",
              f"What is left, in scope: {left['order_system']} order-system facts, {left['reference_data']} of reference data, "
              f"and {left['reporting']} that the reporting step supplies when the CAT record is derived "
              "(`firmROEID`, `errorROEID`, `representativeInd`, `representativeQuoteInd`, `sideDetailsInd`, `fulfillmentLinkType`, `reportingExceptionCode`). "
              "Having a source is not the same as being right: `join` and `translate` say where a value comes from, and the derivation still has to be written and tested.",
              "",
              "The new columns hold the order system's own values. Where CAT has a list of codes (`tradingSession`, `initiator`, `receivingDeskType`, "
              "`allocationType`, `unsolicitedInd`, `quoteWantedInd`, `mpStatusCode`), the kind is `translate`: the mapping to CAT's codes is made when the record is derived.",
              "",
              "## Every field", "",
              f"The full list, {len(rows)} rows, is `docs/oms_fit_gap/fit_gap_fields.csv`: product, table, field, the events that carry it, "
              "the events that require it, the kind of source, the columns, the owner of a gap, whether the field is for an ATS only, whether it is in scope, and notes. A sub-field is written `group.field`; "
              "the sides of a trade or fulfillment (`buyDetails`, `sellDetails`, `clientDetails`, `firmDetails`) share the group `sideDetails`.",
              ""]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="exit 1 if the outputs are out of date")
    args = parser.parse_args(argv)
    tables = ddl_columns()
    rows = build_rows()
    faults = check_rows(rows, tables)
    if faults:
        print("\n".join(faults), file=sys.stderr)
        return 1
    outputs = {OUT_CSV: to_csv(rows), OUT_MD: to_markdown(rows, tables)}
    if args.check:
        stale = [str(p.relative_to(REPO)) for p, text in outputs.items() if not p.exists() or p.read_text(encoding="utf-8") != text]
        if stale:
            print("out of date: " + ", ".join(stale), file=sys.stderr)
            return 1
        print(f"fresh: {len(rows)} rows")
        return 0
    for path, text in outputs.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    print(f"wrote {len(rows)} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
