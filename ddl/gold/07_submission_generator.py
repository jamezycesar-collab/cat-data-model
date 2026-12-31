#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""FINRA CAT submission generator.

Reads from the Gold fact tables, maps to CAT JSON fields per the
ddl/gold/06_cat_field_mapping.csv mapping, BZip2-compresses, and
SFTPs to the CAT Plan Processor by 08:00 ET on the next Trading Day.

Source of truth: FINRA CAT IM Tech Specs v4.2.0r4 (Sections 6 and 7
cover submission format and feedback). The CSV mapping is the bridge
between our Gold columns and the spec field names; do not hand-edit
columns not present in the CSV.

Usage:
  python3 07_submission_generator.py \\
      --submitter-id <ID> \\
      --event-date YYYY-MM-DD \\
      --output-dir /path/to/out

writes the Industry Member events of one Event Date: the equity order, quote,
trade, fulfillment and allocation events, the multi-leg order events and the
simple option order, trade, fulfillment and allocation events together, one
file per CAT Reporter IMID, split only where a file would pass the size limit.
Every Industry Member file is of File Kind 'OrderEvents', whatever its events,
so the sources cannot each have a file of their own: for one reporter and one
day their names would be the same (Section 6.1.1). --source narrows the run to
some of the sources.

A trade or a fulfillment is written with its side details (buyDetails and
sellDetails, clientDetails and firmDetails), and a multi-leg order event with
its legs (legDetails), read from the Gold side and leg tables.

  python3 07_submission_generator.py --source cais_submission \\
      --submitter-id <ID> --reporter-crd <IMID> --event-date YYYY-MM-DD --output-dir /path/to/out

writes a CAIS file, as before.

Nothing is written unless every record can be. A record with an order type CAT
does not have, one that lacks a field its event requires, one whose side
details break a rule of the specification, or one longer than a line may be,
stops the run with a list of all such records. No record is left out of a file
silently.

This module exposes top-level functions intended to run in a Databricks
Job context where `spark` is provided. For local CLI use, see the
`__main__` block.
"""
from __future__ import annotations

import argparse
import bz2
import csv
import hashlib
import json
import logging
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import ROUND_DOWN, Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Iterator
from zoneinfo import ZoneInfo


# ---- Constants per CAT IM Tech Specs v4.2.0r4 ------------------------------

CAT_SPEC_VERSION = "4.2.0r4"

# File Kind. Section 6.1.1, Table 143 (PDF p.359): "File Kind Alphanumeric (20)
# Set to 'OrderEvents'. Case sensitive." Section 6.1 on the Schema Version (PDF
# p.364): "The events within this Technical Specifications are assigned to File
# Kind 'OrderEvents'." So every Industry Member file is an OrderEvents file:
# orders, quotes, trades, fulfillments and allocations, equity, option and
# multi-leg alike. There is no OptionEvents, QuoteEvents or Allocations kind.
# CAIS files are named by the CAIS specification, which this constant does not
# cover.
CAT_IM_FILE_KIND = "OrderEvents"
CAIS_FILE_KIND = "CAIS"

# Section 6.1.1 file naming format (Table 143):
#   <CAT Submitter ID>_<CAT Reporter IMID>_<File Generation Date>_[<Group>_]<File Kind>_<File Number>
#   .<Format Extension>.<Compression Extension>
# for example SUBID_MYID_20170101_FileGroup1_OrderEvents_000123.csv.bz2. The
# Group is optional, and the File Number is "6-digits long, left-padded with
# zeros".
FILE_NAME_TEMPLATE = "{submitter_id}_{reporter_crd}_{gen_date}_{group}{file_kind}_{file_no:06d}.json"
# A CAIS file keeps the name this module gave it before the File Kind was put
# in Industry Member names. It has not been checked against the CAIS
# specification.
CAIS_FILE_NAME_TEMPLATE = "{submitter_id}_{reporter_crd}_{gen_date}_{group}_{file_no:04d}.json"

# CAT IM Tech Specs v4.2.0r4, Section 6.4.1 (PDF p.331): "All Reportable Events
# for a Trading Day are required to be reported to CAT by 8:00 AM ET on the
# next Trading Day." An earlier time at which the job starts is a schedule, not
# this deadline.
# Allocations are covered by that sentence. Appendix F, the Glossary (PDF
# p.410), defines a Reportable Event: "Includes, but is not limited to, the
# original receipt or origination, modification, cancellation, routing,
# execution (in whole or in part) and allocation of an order, and receipt of a
# routed order". The specification also has an Amended Allocation "due at 8AM
# on the next CAT Trading Day after the change was booked" (PDF p.184).
# CAIS Tech Specs v2.2.0r4, Section 5.4.1 (PDF p.99): customer and account data
# is due "by 8:00 a.m. Eastern Time on the CAT Trading Day following the day
# such information was received by the Industry Member". That day is counted
# from receipt of the information, not from a trade date.
SUBMISSION_DEADLINES_BY_FILE_TYPE = {
    CAT_IM_FILE_KIND: "08:00",
    CAIS_FILE_KIND: "08:00",
}

VALID_FILE_TYPES = set(SUBMISSION_DEADLINES_BY_FILE_TYPE.keys())

# Where the records of a file come from: the Gold table, and the File Kind of
# the file they go in. The Industry Member sources share one File Kind, so
# the source, not the File Kind, says which table is read and which rows of
# the field mapping apply.
# The four simple option event facts are sources since 2026-12-26, after the
# equity and multi-leg ones, so the records of those come out as they did. The
# multi-leg quote fact has no entry: CAT IM v4.2.0 retired its six events. It
# retired the five simple option quote events too; no option fact admits one,
# and a row that carries such a code is refused (it has no field requirements).
# fact_option_executions and fact_option_allocations, which the event facts
# supersede, are not read.
# Every row of a source is written. Whether a quote is one that must be
# reported to CAT (Section 4.10, CAT FAQ B45) is decided before it is in Gold.
SOURCES = {
    "equity_order_events":       ("fact_equity_order_events", CAT_IM_FILE_KIND),
    "equity_quote_events":       ("fact_equity_quote_events", CAT_IM_FILE_KIND),
    "equity_trade_events":       ("fact_equity_trade_events", CAT_IM_FILE_KIND),
    "equity_fulfillment_events": ("fact_equity_fulfillment_events", CAT_IM_FILE_KIND),
    "equity_allocation_events":  ("fact_equity_allocation_events", CAT_IM_FILE_KIND),
    "multileg_order_events":     ("fact_multileg_order_events", CAT_IM_FILE_KIND),
    "option_order_events":       ("fact_option_order_events", CAT_IM_FILE_KIND),
    "option_trade_events":       ("fact_option_trade_events", CAT_IM_FILE_KIND),
    "option_fulfillment_events": ("fact_option_fulfillment_events", CAT_IM_FILE_KIND),
    "option_allocation_events":  ("fact_option_allocation_events", CAT_IM_FILE_KIND),
    "cais_submission":           ("fact_cais_submission", CAIS_FILE_KIND),
}
GOLD_SCHEMA = "gold"


def source_table(source: str) -> str:
    """Gold table of a source, without its schema, as the field mapping names it."""
    if source not in SOURCES:
        raise SubmissionError(f"Unknown source {source!r}; expected one of {sorted(SOURCES)}")
    return SOURCES[source][0]


def source_file_kind(source: str) -> str:
    """File Kind of the file a source's records go in."""
    source_table(source)
    return SOURCES[source][1]

# Timestamps. CAT IM Tech Specs v4.1.0r15, Section 2.5, data type Timestamp
# (PDF p.54): "Timestamps formatted as a STRING have a maximum length of 25 and
# are formatted as 'YYYYMMDD HHMMSS.CCCNNNNNN' with the Date and Time portions,
# separated by a space ... or the letter T ... All timestamps submitted in
# STRING format must be in Eastern Time (ET)." CAIS Tech Specs v2.2.0r4 has the
# same STRING form, also in Eastern Time (PDF p.36).
#
# This module writes the STRING form in full: the letter T, and all nine
# fractional digits, 25 characters. The specification's examples also show
# three digits and none; whether six would be accepted is not stated, so nine
# are always written.
#
# The last three digits are always 000. A Gold TIMESTAMP holds microseconds,
# so anything finer was lost before it reached this module.
#
# The CAT IM specification also allows an unsigned NUMBER of nanoseconds since
# 1970 in UTC. It is not used here.
CAT_TIME_ZONE = "America/New_York"
# Spark's date_format pattern for the first 22 characters; "000" is appended.
SPARK_TIMESTAMP_PATTERN = "yyyyMMdd'T'HHmmss.SSSSSS"
NANOSECOND_PADDING = "000"

# Numbers and Dates. CAT IM Tech Specs v4.1.0r15, Section 2.5.1, Table 3 (PDF
# pp.52-54). Each of these is a JSON NUMBER, not a string:
#   Numeric         "Composed of digits with an optional decimal point. Values
#                   must represent the exact value". Numeric (p,s) has at most
#                   p digits before the point and s after. "Numeric values
#                   must always include a digit in the portion before the
#                   decimal", and one with no digits after the point "should
#                   not include a decimal".
#   Price           Numeric (10,8)
#   Real Quantity   Numeric (12,6), "should not have trailing zeros in the
#                   decimal quantities", "must not be a negative value"
#   Whole Quantity  Numeric (12,0), "must not be a negative value"
#   Unsigned        0 to 18,446,744,073,709,551,615, no fraction
#   Date            "An 8-digit integer representing the date in YYYYMMDD"
# "Records and values that fail validation will be rejected", so a value that
# does not fit its type is refused here, not rounded or cut to fit. The one
# exception is the specification's own: see REAL_QUANTITY_SMALLEST below.
#
# (digits before the point, digits after the point, may be negative)
CAT_NUMBER_TYPES = {
    "Price": (10, 8, True),
    "Real Quantity": (12, 6, False),
    "Whole Quantity": (12, 0, False),
    "Unsigned": (20, 0, False),
}
UNSIGNED_MAX = 18_446_744_073_709_551_615

# The CAT data type of each field of the field mapping that holds a number.
# The same field has the same type in every event that carries it. Check 5 of
# guardrails/validate_field_specifications.py reads each from the pinned PDF,
# and fails if the mapping gains a numeric field that is not here.
CAT_NUMBER_FIELDS = {
    "errorROEID": "Unsigned",
    "askPrice": "Price",
    "askQty": "Whole Quantity",
    "bidPrice": "Price",
    "bidQty": "Whole Quantity",
    "cancelQty": "Real Quantity",
    "clearingFirm": "Unsigned",
    "correspondentCRD": "Unsigned",
    "displayPrice": "Price",
    "displayQty": "Whole Quantity",
    "leavesQty": "Real Quantity",
    "legRatioQuantity": "Real Quantity",
    "minQty": "Whole Quantity",
    "nbbPrice": "Price",
    "nbbQty": "Whole Quantity",
    "nboPrice": "Price",
    "nboQty": "Whole Quantity",
    "netPrice": "Price",
    "numberOfLegs": "Whole Quantity",
    "price": "Price",
    "quantity": "Real Quantity",
    "triggerPrice": "Price",
    "validUntilDuration": "Real Quantity",
    "workingPrice": "Price",
}
CAT_DATE_FIELDS = frozenset({"settlementDate", "tradeDate"})
# A type that one table of the specification still shows for a field after the
# specification changed it. Each entry is (the old type, the specification's
# own words for the change).
#   validUntilDuration  Table 134, the Multi-Leg Quote Received event (MLQR,
#                       PDF p.346), shows Numeric (4,6). The Data Dictionary
#                       and the eleven other tables that carry the field show
#                       Real Quantity, and the revision history for 4.1.0 r2
#                       (PDF p.30) says the field was changed to it. That
#                       Table 134 was missed in that change is an inference;
#                       the owner decided on 2026-12-24 to write Real Quantity
#                       everywhere.
CAT_SUPERSEDED_NUMBER_TYPES = {
    "validUntilDuration": (
        "Numeric (4,6)",
        "Changed the validUntilDuration field from Numeric (4, 6) to Real Quantity data type",
    ),
}
# Fields whose CAT data type the specification does not settle. A value for
# one of them is refused, not written under a type that was chosen here. None
# at present.
CAT_UNSETTLED_NUMBER_FIELDS = {}

# A number that Gold holds as text. errorROEID is Unsigned in every event table
# (for example Table 47, PDF p.169), and the specification's own record writes
# "errorROEID":12345678 (PDF p.323). Gold and Silver hold error_roe_id as a
# STRING, so the text is read as the number it spells: digits only, or the
# record is refused.
CAT_TEXT_NUMBER_FIELDS = frozenset({"errorROEID"})

# Real Quantity, Table 3 (PDF p.54): "Real Quantity fields with a value less
# than or equal to 0.0000009 must be rounded up to 0.000001. For all other Real
# Quantity field values, truncate values beyond 6 six decimal places."
# So a Real Quantity with more than six decimals is cut to six, not refused,
# and a quantity too small to be written in six decimals becomes the smallest
# one that can be.
#
# Two things the sentence does not settle, and what is done here:
#   An exact zero stays 0. Read to the letter, zero is "less than or equal to
#   0.0000009" and would become 0.000001; a leavesQty of 0 on a fully cancelled
#   order would then say that something was left. [INFERRED] The rule is there
#   so that a quantity that exists is not written as none.
#   A value above 0.0000009 and below 0.000001 (0.00000095, say) is rounded up
#   to 0.000001 too. Read to the letter it is one of the "other" values and
#   would be cut to 0. [INFERRED] For the same reason.
# A negative Real Quantity is still refused, and so is one with more than
# twelve digits before the point.
REAL_QUANTITY_SMALLEST = Decimal("0.000001")

# Order types. Appendix G: Data Dictionary, orderType (PDF p.430): "Allowed
# Values CAB Cabinet LMT Limit MKT Market". No other value may reach a file. A
# record with another order type stops the run: generate_order_event_files
# lists every such record, and writes nothing.
# ontology/mapping/order_type_translation.csv holds a translation of the
# pipeline's order types to these three. It is applied nowhere, and not here.
CAT_ORDER_TYPES = ("CAB", "LMT", "MKT")
ORDER_TYPE_FIELD = "orderType"
FIRM_ROE_ID_COLUMN = "firm_roe_id"
REPORTER_COLUMN = "cat_reporter_imid"

# Name/Value Pairs, Table 3 (PDF pp.56-57): a JSON OBJECT. "A Boolean attribute
# should only include the Name", written "AOK": true; a Non-Boolean attribute is
# a Name with a Value, and the "Value accompanied by a Name must be formatted
# as per the data type syntax required in JSON". The specification's example:
#   "handlingInstructions":{"AOK": true, "DISP": 10.00,
#       "TMO":"20190419T092316.123456789", "AucResp":"AuctionID456",
#       "DLVT":["MM1","MM2","MM3"]}
#   "timeInForce":{"DAY": 20190528}
#
# How Silver and Gold hold them. time_in_force and handling_instructions are
# STRING columns, and until 2026-12-25 nothing said what the string is. It is
# the specification's own CSV representation of the field (PDF pp.56-57):
#   attributes separated by a pipe                    AOK|DISP=10.00
#   a Boolean attribute is its Name alone             IOC
#   a Non-Boolean attribute is Name=Value             DAY=20190528
#   several values of one Name are separated by @     DLVT=MM1@MM2@MM3
# That form is defined by the specification, holds every attribute, and needs
# no change of column type. This module turns it into the JSON OBJECT.
#
# The Non-Boolean attributes and the data type of each value, from Appendix G:
# Data Dictionary (handlingInstructions PDF pp.424-425, timeInForce PDF p.438).
# Check 6 of guardrails/validate_field_specifications.py reads them from the
# pinned PDF. A Name that is not here is written as a Boolean attribute; the
# Boolean Names are not checked against the Data Dictionary's list, so a
# misspelt one reaches CAT, which rejects it.
CAT_NAME_VALUE_FIELDS = {
    "timeInForce": {
        "DAY": "Date",
        "GFD": "Unsigned",
        "GTD": "Date",
        "GTT": "Timestamp",
        "GTX": "Date",
    },
    "handlingInstructions": {
        "AucResp": "Alphanumeric (40)",
        "APCL": "Price",
        "CASH": "Price",
        "DISP": "Price",
        "DISQ": "Real Quantity",
        "DLVF": "Text 16",
        "DLVT": "Array",
        "STOP": "Price",
        "SW": "Price",
        "SWQ": "Whole Quantity",
        "TMO": "Timestamp",
    },
}
# "timeInForce is also defined as a Name/Value Pair, however only one attribute
# is applicable" (PDF p.57).
CAT_SINGLE_ATTRIBUTE_FIELDS = frozenset({"timeInForce"})

# Array, Table 3 (PDF p.57): a JSON ARRAY, "atsOrderType":["PEG","midPEG"].
# Silver and Gold hold ats_order_type in the specification's CSV form of an
# Array, "Elements in the array are pipe delimited": PEG|midPEG.
CAT_ARRAY_FIELDS = frozenset({"atsOrderType"})

# Aggregated Orders, Table 3 (PDF pp.58-59): a Multi-Dimensional ARRAY, an array
# of objects. Gold holds it in aggregated_orders_json as the JSON text of that
# array. Its elements, from the sub-table "Aggregated Orders" of the events
# that carry the field (for example Table 15, PDF p.89; rows 31.n.1 to 31.n.4
# of primary-sources/cat_im_equity_field_requirements.csv): the name, and
# whether the element is Required.
# The specification's example writes "quantity" : "800", in quotes. The
# sub-table gives quantity the type Real Quantity, which is a NUMBER, and that
# is what is written.
# A quote has two such fields, one for each side (Table 38, rows 30 and 31, and
# Table 39, PDF pp.152-153), held in ask_aggregated_orders_json and
# bid_aggregated_orders_json; their elements are the same four.
# An empty list of a quote's aggregated orders is no orders, and the field is
# left out of the record: it does not meet "Required when
# representativeQuoteInd is 'A' or 'C'", and written as [] it would stand where
# the field "Must be blank" (representativeQuoteInd 'N' or 'S', PDF p.152). The
# aggregatedOrders of an order event is not treated so: an empty list there is
# written as it is.
QUOTE_AGGREGATED_ORDERS_FIELDS = frozenset({"askAggregatedOrders", "bidAggregatedOrders"})
CAT_AGGREGATED_ORDERS_FIELDS = frozenset({"aggregatedOrders", "askAggregatedOrders", "bidAggregatedOrders"})
AGGREGATED_ORDER_ELEMENTS = {
    "orderID": True,
    "orderKeyDate": True,
    "quantity": False,
    "originatingIMID": False,
}

# Nested details. Trade Side Details, Fulfillment Side Details and Leg Details
# are Multi-Dimensional ARRAYs (PDF p.58): an array of objects. buyDetails and
# sellDetails "are two different fields. Each field is defined to contain an
# ARRAY that is limited to one object":
#   "buyDetails" : [ {"orderID" : "OrderABC", "orderKeyDate": "20190419T000000", "side" : "B"} ]
# Gold holds them in tables of their own, one row per side or per leg, tied to
# the event by the event's row key:
#   (the Gold table, the column that ties a row to its event, the column that
#    names the CAT field of a row or None when there is one field, the CAT
#    fields, the column the rows are ordered by or None)
DETAIL_TABLES = {
    "equity_trade_events": ("fact_equity_trade_sides", "equity_trade_event_sk", "detail_field", ("buyDetails", "sellDetails"), None),
    "equity_fulfillment_events": ("fact_equity_fulfillment_sides", "equity_fulfillment_event_sk", "detail_field",
                                  ("clientDetails", "firmDetails"), None),
    "multileg_order_events": ("fact_multileg_order_legs", "multileg_order_event_sk", None, ("legDetails",), "leg_seq"),
    "option_trade_events": ("fact_option_trade_sides", "option_trade_event_sk", "detail_field", ("buyDetails", "sellDetails"), None),
    "option_fulfillment_events": ("fact_option_fulfillment_sides", "option_fulfillment_event_sk", "detail_field",
                                  ("clientDetails", "firmDetails"), None),
}
SIDE_DETAIL_FIELDS = frozenset({"buyDetails", "sellDetails", "clientDetails", "firmDetails"})
LEG_DETAIL_FIELD = "legDetails"

# Which fields an event must carry. Read, when a run starts, from the three
# extracts of the specification's event tables under primary-sources/, which
# guardrails/validate_field_requirements.py holds to the pinned PDF row for row.
# Nothing about a requirement is typed here.
FIELD_REQUIREMENT_FILES = ("cat_im_equity_field_requirements.csv", "cat_im_multileg_field_requirements.csv",
                           "cat_im_option_field_requirements.csv")
REQUIRED_KEY = "R"
# Positions of an event table that hold no field.
NO_FIELD_NAMES = frozenset({"retiredFieldPosition", "reservedForFutureUse"})
# An event whose side details have no sub-table of their own in the extract,
# and the event whose sub-table they refer to. Order Fulfillment Amendment
# (Table 55, PDF p.182), of clientDetails and firmDetails: "Refer to Fulfillment
# Side Details in Table 52: Fulfillment Side Details", the sub-table of MEOF.
# Option Order Fulfillment Amendment (Table 90, PDF p.257), of the same two
# fields: "Refer to Table 87: Options Fulfillment Side Details", the sub-table
# of MOOF.
SIDE_DETAILS_BY_REFERENCE = {"MEFA": "MEOF", "MOFA": "MOOF"}

# The rules of the specification on side details that this module holds a
# record to (Section 4.11, PDF pp.168-175; Section 4.12, PDF pp.176-182):
#   sideDetailsInd (Table 47, row 21; Appendix G, PDF p.436): "When
#     sideDetailsInd is 'BUY', only the buyDetails are populated. When
#     sideDetailsInd is 'SELL', only the sellDetails are populated." And the
#     side it names is there: "If sideDetailsInd = BUY, buyDetails must be
#     populated. If sideDetailsInd = SELL, buyDetails must not be populated"
#     (error 2108, PDF p.390), and the same of sellDetails (error 2115, PDF
#     p.391).
#   fulfillmentLinkType (Table 150, PDF pp.375-376), on MEOF and MEFA:
#     'Y'   "the orderID field in the firm side details is required to be
#           populated."
#     'YS'  "firmDetails in the MEOF and MEFA events must be blank, and the
#           details of each representative order used to fill the
#           customer/client order must be provided in a MEOFS event."
#     'FOR' "the firmDetails must be blank."
#     On an amendment the side details are "Required if changed" (Table 55,
#     PDF p.182), so an MEFA with 'Y' and no firmDetails is not at fault; one
#     that gives firmDetails must give their orderID.
#   clientDetails (errors 2121 to 2125, PDF p.391): "orderID must be
#     populated", "orderKeyDate must be populated", "firmDesignatedID must be
#     blank", "accountHolderType must be blank".
#   One or the other (Tables 48, 50, 52): "When firmDesignatedID is populated,
#     orderID must be blank. When orderID is populated, firmDesignatedID must
#     be blank."
#   orderKeyDate: "Required if orderID is populated."
#   accountHolderType: "Required if firmDesignatedID is populated."
#   Each side: "Limited to 1 set of details for each side."
#   A Trade Supplement (Table 49): buyDetails "Required if the subject order
#     was a buy order", sellDetails "Required if the subject order was a sell
#     order": it has one or the other.
# sideDetailsInd: (the details that must be given, the details that must not be)
ONE_SIDED = {"BUY": ("buyDetails", "sellDetails"), "SELL": ("sellDetails", "buyDetails")}
LINK_TYPE_EVENTS = frozenset({"MEOF", "MEFA"})
LINK_TYPES_WITHOUT_FIRM_DETAILS = {
    "YS": "with YS they go in MEOFS events",
    "FOR": "an order routed to a foreign destination has none",
}
LINK_TYPE_WITH_FIRM_ORDER = "Y"
# The events whose side details are "Required if changed" (Table 55, PDF p.182; Table 90, PDF p.257):
# each may leave the firm details out.
RESTATES_DETAILS_IF_CHANGED = frozenset({"MEFA", "MOFA"})
CLIENT_DETAILS = "clientDetails"
CLIENT_DETAILS_REQUIRED = ("orderID", "orderKeyDate")
CLIENT_DETAILS_BLANK = ("firmDesignatedID", "accountHolderType")
TRADE_SUPPLEMENT = "MEOTS"

# The rules on the side details of a simple option event (Section 5.1.10, PDF
# pp.248-250; Section 5.1.11, PDF pp.251-257). Those above that are not of one
# event hold here as well: only the side sideDetailsInd names (the Option Trade
# table says the same, rows 18 to 20, PDF p.249); what the client side must and
# must not have (errors 2121 to 2125 name no product); not both an orderID and
# an FDID; an orderKeyDate with an orderID; an accountHolderType with an FDID
# (Tables 85 and 87 word all three as the equity tables do).
#   The Option Trade (MOOT) "is one-sided. All parties to the trade ... are
#     required to report an Option Trade event with the sideDetailsInd
#     populated indicating which side of the trade the Industry Member was
#     associated with" (PDF p.248). So sideDetailsInd is BUY or SELL: it is
#     never NA, the value an equity trade uses when it gives both sides.
#   manualFlag (Table 84, row 10, PDF p.249): "Must be marked as 'true'."
#   A side of it has one or the other (Table 85, PDF p.250): "When orderID is
#     populated, firmDesignatedID must be blank. When orderID is blank,
#     firmDesignatedID must be populated."
#   capacity (Table 84, row 16, and Table 85): "Must be 'P' when
#     firmDesignatedID field is populated."
#   fulfillmentLinkType on MOOF and MOFA (Table 150, PDF p.376; Appendix G,
#     PDF p.420):
#     'O'   "the orderID field in the firmDetails is required to be populated."
#     'OS'  "firmDetails in the MOOF and MOFA event must be blank, and the
#           details of each representative order ... must be provided in a
#           MOOFS event".
#     'OE'  "MOOF and MOFA events ... are required to contain the FDID of the
#     'OME' firm account from which the order was filled. In addition, the
#           accountHolderType must be populated".
#     'OML' "must be used ... to report the fill of a Multi-Leg option order at
#           the leg level when the orderID referenced in the firmDetails is a
#           Multi-Leg New Order event." [INFERRED] The firm details therefore
#           give an orderID. The specification does not say "required" of it,
#           as it does for 'O'; it says what that orderID refers to.
#     On an amendment the side details are "Required if changed" (Table 90,
#     PDF p.257): an MOFA that gives no firmDetails is not at fault under 'O',
#     'OML', 'OE' or 'OME'; one that gives them must give what its value asks.
#     Y, YS, YP, YE and FOR are "Allowed Values for Equity Events" only (PDF
#     p.420), and an option fulfillment that carries one is refused. A value
#     that is in neither list is not looked at here: CAT rejects it.
OPTION_TRADE = "MOOT"
OPTION_TRADE_CAPACITY_WITH_FDID = "P"
OPTION_LINK_TYPE_EVENTS = frozenset({"MOOF", "MOFA"})
OPTION_LINK_TYPES_WITHOUT_FIRM_DETAILS = {"OS": "with OS they go in MOOFS events"}
# (the value, whether the rule is the specification's own word or an inference from it)
OPTION_LINK_TYPES_WITH_FIRM_ORDER = {"O": "", "OML": " [INFERRED: Table 150 says the orderID in the firmDetails is that of a Multi-Leg New Order]"}
OPTION_LINK_TYPES_WITH_FIRM_ACCOUNT = ("OE", "OME")
FIRM_ACCOUNT_FIELDS = ("firmDesignatedID", "accountHolderType")
EQUITY_ONLY_LINK_TYPES = ("Y", "YS", "YP", "YE", "FOR")

# Fields the pinned specification has retired. "Retired Fields are grayed out
# and must remain blank" (PDF p.59). The field mapping still has a row for each,
# because Gold keeps the column for the records of before, so a value in one
# would be written. A record that holds one is refused. Which fields are
# retired, on which events, is read from the record of what the pinned version
# superseded, which guardrails/validate_field_requirements.py rebuilds from the
# two PDFs: the rows whose change is "field_retired".
FIELD_SUPERSEDED_FILE = "cat_im_field_requirements_superseded.csv"
FIELD_RETIRED = "field_retired"

# The rules on an equity quote that this module holds a record to (Section
# 4.10, PDF pp.148-166). Each is in the description of a field of the event's
# table, or in the error codes of Appendix E.
#   errorROEID       "Required when actionType is 'RPR'. Must be blank when
#                    actionType is 'NEW'." (row 2 of all eight tables)
#   bidPrice         "When unpricedInd is 'true', must be blank, or populated
#   askPrice         with a value of '0'. When unpricedInd is 'false', must be
#                    populated with a value greater than 0 if the askPrice
#                    field is blank", and the same of askPrice (MENQ pp.150-151,
#                    MERQ p.156, MEQR p.161, MEQM pp.164-165). A quote that is
#                    not unpriced therefore has a bid or an ask above 0.
#   bidQty, askQty   "Must be populated with a value greater than '0' if the
#                    bidPrice field is populated with a value greater than '0'."
#                    A price and its quantity go together (errors 2005, 2006,
#                    2009 and 2010, PDF p.386): bidPrice "must be populated if
#                    bidQty is populated", bidQty "must be populated if
#                    bidPrice is populated", askPrice "Required when askQty is
#                    populated", askQty "Required [when] askPrice is populated".
#                    Of an unpriced quote (PDF pp.149, 155, 159): "the price
#                    and quantity of the applicable side must be blank or must
#                    be populated with zero".
#   quoteWantedInd   MEQR, p.161: "When quoteWantedInd is populated, bid and ask
#                    fields are not required."
#   firmDesignatedID MENQ, p.151: "Required when representativeQuoteInd is
#                    null." accountHolderType: "Must be provided when
#                    firmDesignatedID is present. ... Must be blank when
#                    representativeQuoteInd is present." unsolicitedInd: "Must
#                    be blank when the representativeQuoteInd field is
#                    populated." And firmDesignatedID "Must be blank for an
#                    Industry Member generating quotes and displaying them on a
#                    Display-only Facility", the one that has a
#                    representativeQuoteInd.
#   askAggregatedOrders  MENQ p.152, MENQS p.154: "Required when
#   bidAggregatedOrders  representativeQuoteInd is 'A' or 'C'" (ask), "'B' or
#                    'C'" (bid). MENQ: "Must be blank when
#                    representativeQuoteInd is 'N' or 'S'." MENQS: "'S' or 'N'
#                    are not valid values for this event."
#   routedQuoteID    MERQ, p.156: "Required when manualFlag is 'false'."
#   receivedQuoteID  MEQR, p.160: "Required when manualFlag is 'false'."
#   session          MERQ p.157, MERQS p.159: "Required when destinationType is
#                    'D'."
#   senderIMID       Error 2189 (PDF p.394): on "Quote Received events,
#                    senderIMID must not equal receiverIMID."
#   priorQuoteID     MEQM, p.164: "When populated, the priorQuoteID must not be
#                    equal to the quoteID within the record." It and
#                    priorQuoteKeyDate are the Prior Quote Key (p.165): one is
#                    not given without the other.
QUOTE_EVENTS = frozenset({"MENQ", "MENQS", "MERQ", "MERQS", "MEQR", "MEQC", "MEQM", "MEQS"})
PRICED_QUOTE_EVENTS = frozenset({"MENQ", "MERQ", "MEQR", "MEQM"})
QUOTE_SIDES = (("bidPrice", "bidQty"), ("askPrice", "askQty"))
REPRESENTATIVE_NEEDS = {"A": ("askAggregatedOrders",), "B": ("bidAggregatedOrders",),
                        "C": ("askAggregatedOrders", "bidAggregatedOrders")}
REPRESENTATIVE_WITHOUT_ORDERS = ("N", "S")
MANUAL_FLAG_FALSE_NEEDS = {"MERQ": "routedQuoteID", "MEQR": "receivedQuoteID"}
DISPLAY_ONLY_FACILITY = "D"
SESSION_EVENTS = frozenset({"MERQ", "MERQS"})

# What the specification asks of a quote that cannot be told from one record,
# and is not checked here:
#   electronicTimestamp  "Required when manualFlag is 'true' and the event is
#                        systematized": whether it was systematized is not in
#                        the record.
#   seqNum               "Required if two MENQs are submitted ... using the
#                        onlyOneQuoteFlag method ... and both MENQ events have
#                        the same timestamp" (also MERQ); "Required for
#                        inter-dealer quotation systems only" (MEQC, MEQM,
#                        MEQS): needs the other record, or what the reporter is.
#   originatingIMID      "Must be provided to support linkage to an event that
#                        was reported with a different CATReporterIMID": needs
#                        the other event.
#   quantity             of an aggregated order, "Required when a partial
#                        quantity of the order is being represented": needs the
#                        order.
#   onlyOneQuoteFlag     that a Quote Modified event "must not be used" when the
#                        flag of the related New Quote is 'true', and that a
#                        quote cancelled and reported anew has another quoteID:
#                        need the quote's history.
#   the display-only     "An unpriced quote generated to cancel and clear an
#   clear                existing two-sided quotation in NMS Security on a
#                        Display-Only Facility must ... [have] the bidPrice,
#                        bidQty, askPrice and askQty fields all populated with
#                        a value of zero": that a record is such a quote is not
#                        in the record. An unpriced quote with blank prices and
#                        one with all four zeros are both written.

# The Multi-Leg Order Supplement (MLOS, Section 5.2.8, PDF p.313). "Multi-Leg
# Order Supplement events are considered as additions to a Multi-Leg Order
# event, not replacements or modifications", and when an order "has more legs
# than can be represented in an order event, additional legs must be
# represented in a Multi-Leg Order Supplement event": the legs of a supplement
# are the additional ones only. Gold gives a supplement all the legs of its
# order, and Silver does not tie a leg to an event, so which legs are the
# supplement's own cannot be told. They are never written.
# When a supplement must have legs is in its own table (Table 122, row 19, PDF
# p.316): legDetails "Must be populated when the aggregatedOrders and
# firmDesignatedID fields are blank and when the routeRejectedFlag is 'false'."
# Such a supplement is refused: its legs are required and cannot be written.
# The Route Linkage Key fields (routedOrderID and the rest) say which route a
# supplement is of; they do not take the place of legs.
# A supplement that has aggregated orders or an FDID, or whose
# routeRejectedFlag is 'true', is written without legs. If it adds legs as
# well, they are lost: nothing in Gold tells it from one that adds no legs.
MULTILEG_SUPPLEMENT = "MLOS"
SUPPLEMENT_CARRIES = ("aggregatedOrders", "firmDesignatedID")
SUPPLEMENT_FLAG = "routeRejectedFlag"

# A CAT Timestamp STRING (PDF pp.55-56): YYYYMMDD, then a space or the letter T,
# then HHMMSS, then up to nine fractional digits. A timestamp inside a
# Name/Value Pair or an aggregated order is held as text, and is written as it
# is if it has this form.
CAT_TIMESTAMP_TEXT = re.compile(r"\d{8}[T ]\d{6}(\.\d{1,9})?")

# Lines and files. Section 6.1.2.1 (PDF p.322): "Each line in a file must
# contain exactly one complete record", "The total maximum length of a line is
# 8190 bytes", and "Non-printable characters and whitespace are bytes that are
# included in the character count". The new-line that ends a record is counted
# here as one of the line's bytes: the specification does not say whether it
# is, and counting it cannot make a line too long.
MAX_RECORD_BYTES = 8190
# Section 6.1.3 (PDF p.325): "Files submitted through SFTP are limited to a
# maximum uncompressed size of 100GB." Taken as 100 x 10^9 bytes, the smaller
# reading of "GB". (Files entered through the CAT Reporter Portal have lower
# limits, 1GB and 100,000 records; this module writes files for SFTP.)
MAX_FILE_BYTES = 100 * 10 ** 9
# Table 126 (PDF p.321): File Number, "6-digits long".
MAX_FILE_NUMBER = 999_999
# Table 126: CAT Reporter IMID, Alphanumeric (7); Group, Alphanumeric (20).
REPORTER_IMID_TEXT = re.compile(r"[A-Za-z0-9]{1,7}")
GROUP_TEXT = re.compile(r"[A-Za-z0-9]{1,20}")

logger = logging.getLogger(__name__)


# ---- Exceptions ------------------------------------------------------------


class SubmissionError(Exception):
    """Raised when a submission cannot be produced safely."""


class FieldMappingError(SubmissionError):
    """Raised when the field-mapping CSV is missing or malformed."""


class RefusedRecordsError(SubmissionError):
    """Raised when records cannot go in a file. Lists every one of them; nothing was written.

    records holds one (source, CAT Reporter IMID, firmROEID, what is wrong) for each.
    """

    def __init__(self, summary: str, records: list[tuple[str, str, str, str]]):
        self.records = list(records)
        lines = [f"  {source} {reporter} firmROEID {firm_roe_id}: {problem}" for source, reporter, firm_roe_id, problem in self.records]
        super().__init__(f"{summary} No file was written. {len(self.records)} record(s):\n" + "\n".join(lines))


class OrderTypeError(RefusedRecordsError):
    """Raised when records carry an order type that is not one of CAT's."""


class RecordTooLongError(RefusedRecordsError):
    """Raised when records are longer than a line of a CAT file may be."""


class IncompleteRecordsError(RefusedRecordsError):
    """Raised when records lack a field their event requires, or cannot be written as the specification has them.

    Each record is listed once, with everything that is wrong with it.
    """


# ---- Field mapping --------------------------------------------------------


@dataclass(frozen=True)
class FieldMapping:
    gold_table: str
    gold_column: str
    cat_json_field: str
    cat_submission_file_type: str
    cat_event_codes: tuple[str, ...]
    data_type: str
    required: bool
    max_length: int | None
    description: str


def load_field_mappings(csv_path: Path) -> list[FieldMapping]:
    """Read the Gold-to-CAT field mapping CSV."""
    if not csv_path.exists():
        raise FieldMappingError(f"Field mapping CSV not found: {csv_path}")
    out: list[FieldMapping] = []
    with csv_path.open() as f:
        reader = csv.DictReader(f)
        for r in reader:
            codes = r.get("cat_event_codes", "")
            event_codes = (
                tuple()
                if codes in ("ALL", "")
                else tuple(c.strip() for c in codes.split(","))
            )
            try:
                max_length = int(r["max_length"]) if r.get("max_length") else None
            except ValueError:
                max_length = None
            out.append(FieldMapping(
                gold_table=r["gold_table"],
                gold_column=r["gold_column"],
                cat_json_field=r["cat_json_field"],
                cat_submission_file_type=r["cat_submission_file_type"],
                cat_event_codes=event_codes,
                data_type=r["data_type"],
                required=(r.get("required", "").upper() == "Y"),
                max_length=max_length,
                description=r.get("description", ""),
            ))
    if not out:
        raise FieldMappingError(f"No mappings loaded from {csv_path}")
    return out


def mappings_for(gold_table: str, event_code: str,
                 mappings: list[FieldMapping]) -> list[FieldMapping]:
    """Filter the mappings to those of one Gold table that apply to a specific event.

    The table is what selects the rows. The File Kind cannot: every Industry
    Member table has the same one, and a row that applies to all events of its
    own table must not be applied to the events of another.
    """
    return [
        m for m in mappings
        if m.gold_table == gold_table
        and (not m.cat_event_codes or event_code in m.cat_event_codes)
    ]


# ---- JSON serialization ---------------------------------------------------


def cat_timestamp(value: datetime) -> str:
    """A moment as a CAT Timestamp STRING: Eastern Time, 'YYYYMMDDTHHMMSS.CCCNNNNNN'.

    The value must say which moment it is. A datetime with no time zone does
    not: it could be Eastern Time, UTC or the time zone of the machine that
    read it from Spark, and writing it as any of those would be a guess. It is
    refused. Rows read with collect_rows_from_gold never get here as datetimes,
    because Spark has already written their timestamps as strings.
    """
    if value.tzinfo is None or value.utcoffset() is None:
        raise SubmissionError(
            f"Timestamp {value!r} has no time zone, so it cannot be placed in Eastern Time. "
            f"Read the rows with collect_rows_from_gold, or give the datetime its time zone."
        )
    eastern = value.astimezone(ZoneInfo(CAT_TIME_ZONE))
    return f"{eastern:%Y%m%dT%H%M%S}.{eastern.microsecond:06d}{NANOSECOND_PADDING}"


class CatNumber(str):
    """The exact text of a JSON NUMBER, written into a record as it is, without quotes."""


def cat_number(value: Any, cat_type: str, field_name: str = "value") -> CatNumber:
    """A value as the JSON NUMBER of its CAT data type, exactly.

    Nothing goes through a float. Zeros at the end of the fraction are left
    off, which changes no value: every type allows that, Real Quantity asks for
    it, and a type with no digits after the point must not have a decimal point
    at all. A value that does not fit its type is refused, with one exception
    the specification makes itself: a Real Quantity with more than six decimals
    is cut to six, and one too small for six decimals becomes 0.000001 (see
    REAL_QUANTITY_SMALLEST).
    """
    if cat_type not in CAT_NUMBER_TYPES:
        raise SubmissionError(f"{field_name}: {cat_type!r} is not a CAT number type this module knows")
    before, after, may_be_negative = CAT_NUMBER_TYPES[cat_type]
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        # A float has already lost the exact value: 0.1 is not one tenth. Text is not a number.
        raise SubmissionError(
            f"{field_name}: a {type(value).__name__} cannot be written as an exact {cat_type}; give a Decimal or an int")
    number = Decimal(value)
    if not number.is_finite():
        raise SubmissionError(f"{field_name}: {value!r} is not a finite number")
    if cat_type == "Real Quantity" and number > 0:
        number = REAL_QUANTITY_SMALLEST if number < REAL_QUANTITY_SMALLEST else number.quantize(REAL_QUANTITY_SMALLEST, rounding=ROUND_DOWN)
    text = format(number, "f")                      # plain digits, never an exponent
    negative = text.startswith("-")
    whole, _, fraction = text.lstrip("-").partition(".")
    whole, fraction = whole.lstrip("0") or "0", fraction.rstrip("0")
    if negative and (whole != "0" or fraction):
        if not may_be_negative:
            raise SubmissionError(f"{field_name}: {text} is negative, and a {cat_type} must not be")
    else:
        negative = False                            # minus zero is zero
    if len(whole) > before:
        raise SubmissionError(
            f"{field_name}: {text} has {len(whole)} digits before the decimal point; a {cat_type} has at most {before}")
    if len(fraction) > after:
        raise SubmissionError(
            f"{field_name}: {text} has {len(fraction)} digits after the decimal point; a {cat_type} has at most {after}")
    if cat_type == "Unsigned" and int(whole) > UNSIGNED_MAX:
        raise SubmissionError(f"{field_name}: {text} is above the largest Unsigned value, {UNSIGNED_MAX}")
    return CatNumber(("-" if negative else "") + whole + ("." + fraction if fraction else ""))


def cat_date(value: Any, field_name: str = "value") -> CatNumber:
    """A calendar date as the CAT Date: the 8-digit integer YYYYMMDD."""
    if isinstance(value, datetime) or not isinstance(value, date):
        raise SubmissionError(f"{field_name}: {value!r} is not a calendar date, so it cannot be written as a CAT Date")
    if value.year < 1000:
        # JSON does not allow a number to begin with a zero, so such a date has no 8-digit form.
        raise SubmissionError(f"{field_name}: {value.isoformat()} cannot be written as an 8-digit integer")
    return CatNumber(f"{value.year:04d}{value.month:02d}{value.day:02d}")


def _number_from_text(text: str, cat_type: str, where: str) -> CatNumber:
    """The number a text spells, as its CAT type: digits, with a decimal point if the type has decimals."""
    signed = "-?" if CAT_NUMBER_TYPES[cat_type][2] else ""
    if not re.fullmatch(signed + r"\d+(\.\d+)?", text):
        raise SubmissionError(f"{where}: {text!r} is not a number, so it cannot be written as a {cat_type}")
    try:
        number = Decimal(text)
    except InvalidOperation:
        raise SubmissionError(f"{where}: {text!r} is not a number, so it cannot be written as a {cat_type}") from None
    return cat_number(number, cat_type, where)


def _date_from_text(text: str, where: str) -> CatNumber:
    if not re.fullmatch(r"\d{8}", text):
        raise SubmissionError(f"{where}: {text!r} is not a CAT Date, the 8 digits YYYYMMDD")
    try:
        return cat_date(datetime.strptime(text, "%Y%m%d").date(), where)
    except ValueError:
        raise SubmissionError(f"{where}: {text!r} is not a calendar date") from None


def _timestamp_text(text: Any, where: str) -> str:
    if not isinstance(text, str) or not CAT_TIMESTAMP_TEXT.fullmatch(text):
        raise SubmissionError(
            f"{where}: {text!r} is not a CAT Timestamp STRING, 'YYYYMMDDTHHMMSS' with up to nine fractional digits")
    return text


def _attribute_value(text: str, cat_type: str, where: str) -> Any:
    """The Value of a Non-Boolean attribute, in the JSON form of its data type."""
    if cat_type in CAT_NUMBER_TYPES:
        return _number_from_text(text, cat_type, where)
    if cat_type == "Date":
        return _date_from_text(text, where)
    if cat_type == "Timestamp":
        return _timestamp_text(text, where)
    if cat_type == "Array":
        values = text.split("@")
        if not all(values):
            raise SubmissionError(f"{where}: {text!r} has an empty value between its '@' delimiters")
        return values
    length = int(re.search(r"\d+", cat_type).group(0))
    pattern = r"[A-Za-z0-9]+" if cat_type.startswith("Alphanumeric") else r"[\x20-\x7e]+"
    if not text or len(text) > length or not re.fullmatch(pattern, text) or any(c in text for c in ',|"@'):
        raise SubmissionError(f"{where}: {text!r} is not a value of type {cat_type}")
    return text


def cat_name_value_pairs(field_name: str, value: Any) -> dict:
    """A Name/Value Pairs field as the JSON OBJECT, from the form Gold holds it in.

    Gold holds the specification's CSV representation: attributes separated by
    a pipe, a Boolean attribute as its Name, a Non-Boolean one as Name=Value
    (see CAT_NAME_VALUE_FIELDS). A Boolean attribute becomes "Name": true; a
    Value is written as the JSON form of its data type.
    """
    typed = CAT_NAME_VALUE_FIELDS[field_name]
    if not isinstance(value, str) or not value:
        raise SubmissionError(
            f"{field_name}: {value!r} is not the text of a Name/Value Pairs field, such as 'IOC' or 'DAY=20190528'")
    pairs: dict = {}
    for attribute in value.split("|"):
        name, has_value, text = attribute.partition("=")
        if not re.fullmatch(r"[A-Za-z0-9]+", name):
            raise SubmissionError(f"{field_name}: {attribute!r} in {value!r} does not begin with the Name of an attribute")
        if name in pairs:
            raise SubmissionError(f"{field_name}: {name} is given twice in {value!r}")
        if has_value:
            if name not in typed:
                raise SubmissionError(
                    f"{field_name}: {name} is given the value {text!r}, and it is not a Non-Boolean attribute of the field "
                    f"(those are {', '.join(sorted(typed))})")
            pairs[name] = _attribute_value(text, typed[name], f"{field_name} {name}")
        elif name in typed:
            raise SubmissionError(f"{field_name}: {name} needs a value of type {typed[name]}, and {value!r} gives it none")
        else:
            pairs[name] = True
    if field_name in CAT_SINGLE_ATTRIBUTE_FIELDS and len(pairs) != 1:
        raise SubmissionError(f"{field_name}: only one attribute is applicable, and {value!r} has {len(pairs)}")
    return pairs


def cat_array(field_name: str, value: Any) -> list:
    """An Array field as the JSON ARRAY, from the pipe-delimited text Gold holds."""
    if not isinstance(value, str) or not value:
        raise SubmissionError(f"{field_name}: {value!r} is not the text of an Array field, such as 'PEG|midPEG'")
    values = value.split("|")
    if not all(values):
        raise SubmissionError(f"{field_name}: {value!r} has an empty element between its pipe delimiters")
    return values


def cat_aggregated_orders(field_name: str, value: Any) -> list:
    """An Aggregated Orders field as the JSON ARRAY of objects, from the JSON text Gold holds."""
    if not isinstance(value, str):
        raise SubmissionError(f"{field_name}: {value!r} is not the JSON text of an array of orders")
    try:
        orders = json.loads(value, parse_float=Decimal)
    except ValueError as error:
        raise SubmissionError(f"{field_name}: the text is not JSON ({error})") from None
    if not isinstance(orders, list) or not all(isinstance(order, dict) for order in orders):
        raise SubmissionError(f"{field_name}: the text is not a JSON array of objects")
    written = []
    for n, order in enumerate(orders, start=1):
        where = f"{field_name}, order {n}"
        unknown = sorted(set(order) - set(AGGREGATED_ORDER_ELEMENTS))
        missing = sorted(name for name, required in AGGREGATED_ORDER_ELEMENTS.items() if required and order.get(name) in (None, ""))
        if unknown or missing:
            raise SubmissionError(
                f"{where}: " + "; ".join(filter(None, [
                    f"{unknown} are not elements of an aggregated order" if unknown else "",
                    f"{missing} are required" if missing else ""])))
        out: dict = {}
        for name in AGGREGATED_ORDER_ELEMENTS:              # in the order of the specification's table
            element = order.get(name)
            if element is None:
                continue
            if name == "quantity":
                if isinstance(element, str):
                    out[name] = _number_from_text(element, "Real Quantity", f"{where} quantity")
                else:
                    out[name] = cat_number(element, "Real Quantity", f"{where} quantity")
            elif name == "orderKeyDate":
                out[name] = _timestamp_text(element, f"{where} orderKeyDate")
            elif not isinstance(element, str) or not element:
                raise SubmissionError(f"{where}: {name} is {element!r}, not text")
            else:
                out[name] = element
        written.append(out)
    return written


def cat_value(field_name: str, value: Any) -> Any:
    """A Gold value as the field's CAT data type gives it.

    A Decimal or a date in a field whose CAT type this module does not know is
    refused: written as text, as it used to be, it would be a guess, and CAT
    would reject it.
    """
    if field_name in CAT_NAME_VALUE_FIELDS:
        return cat_name_value_pairs(field_name, value)
    if field_name in CAT_ARRAY_FIELDS:
        return cat_array(field_name, value)
    if field_name in CAT_AGGREGATED_ORDERS_FIELDS:
        return cat_aggregated_orders(field_name, value)
    if field_name in CAT_TEXT_NUMBER_FIELDS and isinstance(value, str):
        return _number_from_text(value, CAT_NUMBER_FIELDS[field_name], field_name)
    if field_name in CAT_NUMBER_FIELDS:
        return cat_number(value, CAT_NUMBER_FIELDS[field_name], field_name)
    if field_name in CAT_DATE_FIELDS:
        return cat_date(value, field_name)
    if field_name in CAT_UNSETTLED_NUMBER_FIELDS:
        raise SubmissionError(
            f"{field_name}: the specification gives this field more than one data type "
            f"({' and '.join(CAT_UNSETTLED_NUMBER_FIELDS[field_name])}), so it is not written until that is settled")
    if isinstance(value, (Decimal, float)) or (isinstance(value, date) and not isinstance(value, datetime)):
        raise SubmissionError(
            f"{field_name}: a {type(value).__name__} was given, and this module does not know the CAT data type of the "
            f"field. Add it to CAT_NUMBER_FIELDS or CAT_DATE_FIELDS from the specification.")
    return value


def _encode_value(value: Any) -> str:
    """A value as JSON text. A CatNumber is the number it spells, at any depth of an object or an array."""
    if isinstance(value, CatNumber):
        return str(value)
    if isinstance(value, dict):
        return "{" + ",".join(f"{json.dumps(key)}:{_encode_value(item)}" for key, item in value.items()) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(_encode_value(item) for item in value) + "]"
    return json.dumps(value, default=_json_default, separators=(",", ":"))


def encode_record(record: dict) -> str:
    """One record as a line of JSON, with each CatNumber written as the number it spells."""
    return _encode_value(record)


def _json_default(obj: object) -> Any:
    """Render what JSON cannot: a timestamp, in the CAT form. Numbers and dates are written by cat_value."""
    if isinstance(obj, datetime):
        return cat_timestamp(obj)
    if isinstance(obj, (date, Decimal)):
        raise SubmissionError(
            f"A {type(obj).__name__} reached the JSON writer outside a field: it has no CAT data type there, "
            f"and writing it as text would be a guess")
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="replace")
    raise TypeError(f"Cannot serialize {type(obj).__name__}: {obj!r}")


def _drop_nulls(row_dict: dict) -> dict:
    """Remove keys whose value is None.

    Per CAT spec Section 6.1.4, non-required fields must be omitted (not
    rendered as null) when the firm has no value for them.
    """
    return {k: v for k, v in row_dict.items() if v is not None}


def shape_row(gold_row: dict, mappings: list[FieldMapping]) -> dict:
    """Project Gold-table columns into the CAT JSON field layout."""
    out: dict = {}
    for m in mappings:
        if m.gold_column not in gold_row:
            continue
        v = gold_row[m.gold_column]
        if v is None and not m.required:
            continue
        if m.required and v is None:
            raise SubmissionError(
                f"Required CAT field {m.cat_json_field} is null in Gold row"
            )
        out[m.cat_json_field] = v if v is None else cat_value(m.cat_json_field, v)
    return _drop_nulls(out)


def _shape_present(gold_row: dict, mappings: list[FieldMapping]) -> dict:
    """The CAT fields of a Gold row that have a value. A NULL or an empty text is no value, and is left out."""
    out: dict = {}
    for m in mappings:
        value = gold_row.get(m.gold_column)
        if value is None or value == "":
            continue
        written = cat_value(m.cat_json_field, value)
        if written == [] and m.cat_json_field in QUOTE_AGGREGATED_ORDERS_FIELDS:
            continue
        out[m.cat_json_field] = written
    return out


# ---- What an event requires -------------------------------------------------


@dataclass(frozen=True)
class EventRequirements:
    """The fields of one event, from the specification's table of it."""
    required: tuple[str, ...]                    # top-level fields with Include Key R
    parents: tuple[str, ...]                     # top-level fields that hold details: an array of objects
    nested_required: dict                        # {parent: the fields of each of its objects with Include Key R}
    retired: tuple[str, ...] = ()                # fields the pinned specification retired from the event


def default_requirements_directory() -> Path:
    return Path(__file__).resolve().parents[2] / "primary-sources"


def load_field_requirements(directory: Path | None = None) -> dict[str, EventRequirements]:
    """{event code: what it requires}, read from the extracts of the specification's event tables.

    A row whose Seq # is a number is a field of the event. A row 'N.n.k' is a
    field of each object of the field in row N (the legs, the aggregated
    orders). A row '<seq>.1.k' is a field of the side details of the event:
    of each of its side-detail fields.
    """
    directory = directory or default_requirements_directory()
    rows: list[dict] = []
    for name in FIELD_REQUIREMENT_FILES:
        path = directory / name
        if not path.exists():
            raise SubmissionError(f"Field requirements not found: {path}. Without them a record cannot be checked, so none is written")
        with path.open(newline="", encoding="utf-8") as handle:
            rows.extend(csv.DictReader(handle))
    top: dict[str, dict[str, tuple[str, str]]] = {}          # event -> seq -> (field, key)
    for row in rows:
        if row["seq"].isdigit() and row["field_name"] not in NO_FIELD_NAMES:
            top.setdefault(row["event_code"], {})[row["seq"]] = (row["field_name"], row["include_key"])
    nested: dict[str, dict[str, list[str]]] = {event: {} for event in top}
    parents: dict[str, list[str]] = {event: [] for event in top}
    for event, fields in top.items():
        for name, _key in fields.values():
            if name in SIDE_DETAIL_FIELDS or name == LEG_DETAIL_FIELD:
                parents[event].append(name)
    for row in rows:
        event, seq = row["event_code"], row["seq"]
        if seq.isdigit() or row["field_name"] in NO_FIELD_NAMES or event not in top:
            continue
        of_row = re.fullmatch(r"(\d+)\.n\.\d+", seq)
        if of_row:
            owners = [top[event][of_row.group(1)][0]] if of_row.group(1) in top[event] else []
        elif seq.startswith("<seq>."):
            owners = [name for name in parents[event] if name in SIDE_DETAIL_FIELDS]
        else:
            raise SubmissionError(f"{path.name}: {event} row {seq!r} is neither a field nor a field of a sub-table")
        for owner in owners:
            nested[event].setdefault(owner, [])
            if row["include_key"] == REQUIRED_KEY:
                nested[event][owner].append(row["field_name"])
    superseded = directory / FIELD_SUPERSEDED_FILE
    if not superseded.exists():
        raise SubmissionError(f"The record of retired fields was not found: {superseded}. Without it a retired field could be written")
    retired: dict[str, list[str]] = {}
    with superseded.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row["change"] == FIELD_RETIRED and row["field_name"] not in retired.setdefault(row["event_code"], []):
                retired[row["event_code"]].append(row["field_name"])
    for event, source in SIDE_DETAILS_BY_REFERENCE.items():
        if event in top and source in top:
            for owner in parents[event]:
                if owner in SIDE_DETAIL_FIELDS and owner not in nested[event]:
                    nested[event][owner] = list(next(iter(v for k, v in nested[source].items() if k in SIDE_DETAIL_FIELDS), []))
    return {event: EventRequirements(
        required=tuple(name for name, key in fields.values() if key == REQUIRED_KEY),
        parents=tuple(parents[event]),
        nested_required={owner: tuple(names) for owner, names in nested[event].items()},
        retired=tuple(retired.get(event, ())))
        for event, fields in top.items()}


def _lacks(record: dict, name: str) -> bool:
    """True when the record has no field of that name.

    Capitals are not told apart: the Route Modified table of v4.2.0r4 writes
    AffiliateFlag, IsoInd and DupROIDCond (PDF p.100) for the fields every
    other table, and the field mapping, write affiliateFlag, isoInd and
    dupROIDCond.
    """
    wanted = name.lower()
    return not any(key.lower() == wanted for key in record)


def side_detail_problems(event_code: str, record: dict) -> list[str]:
    """What breaks a rule of the specification on side details (see ONE_SIDED and the notes above it)."""
    problems: list[str] = []
    indicator = record.get("sideDetailsInd")
    if indicator in ONE_SIDED:
        wanted, barred = ONE_SIDED[indicator]
        if wanted not in record:
            problems.append(f"sideDetailsInd is {indicator}, and {wanted} are not given")
        if barred in record:
            problems.append(f"sideDetailsInd is {indicator}, and {barred} are given")
    if event_code in LINK_TYPE_EVENTS:
        link = record.get("fulfillmentLinkType")
        firm = record.get("firmDetails")
        if link in LINK_TYPES_WITHOUT_FIRM_DETAILS and firm is not None:
            problems.append(f"fulfillmentLinkType is {link}, and firmDetails are given: {LINK_TYPES_WITHOUT_FIRM_DETAILS[link]}")
        if link == LINK_TYPE_WITH_FIRM_ORDER:
            if firm is None and event_code not in RESTATES_DETAILS_IF_CHANGED:
                problems.append(f"fulfillmentLinkType is {link}, and firmDetails are not given: their orderID is required")
            elif firm is not None and any("orderID" not in details for details in firm):
                problems.append(f"fulfillmentLinkType is {link}, and firmDetails.orderID is not given")
    if event_code in OPTION_LINK_TYPE_EVENTS:
        link = record.get("fulfillmentLinkType")
        firm = record.get("firmDetails")
        amendment = event_code in RESTATES_DETAILS_IF_CHANGED
        if link in EQUITY_ONLY_LINK_TYPES:
            problems.append(f"fulfillmentLinkType is {link}, a value of equity events only: an option fulfillment has O, OS, OE, OML or OME")
        if link in OPTION_LINK_TYPES_WITHOUT_FIRM_DETAILS and firm is not None:
            problems.append(f"fulfillmentLinkType is {link}, and firmDetails are given: {OPTION_LINK_TYPES_WITHOUT_FIRM_DETAILS[link]}")
        if link in OPTION_LINK_TYPES_WITH_FIRM_ORDER:
            note = OPTION_LINK_TYPES_WITH_FIRM_ORDER[link]
            if firm is None and not amendment:
                problems.append(f"fulfillmentLinkType is {link}, and firmDetails are not given: their orderID is required{note}")
            elif firm is not None and any("orderID" not in details for details in firm):
                problems.append(f"fulfillmentLinkType is {link}, and firmDetails.orderID is not given{note}")
        if link in OPTION_LINK_TYPES_WITH_FIRM_ACCOUNT:
            if firm is None and not amendment:
                problems.append(f"fulfillmentLinkType is {link}, and firmDetails are not given: "
                                f"the FDID of the firm account and its accountHolderType are required")
            elif firm is not None:
                lacking = [name for name in FIRM_ACCOUNT_FIELDS if any(name not in details for details in firm)]
                if lacking:
                    problems.append(f"fulfillmentLinkType is {link}, and firmDetails.{' and firmDetails.'.join(lacking)} "
                                    f"{'is' if len(lacking) == 1 else 'are'} not given")
    if event_code == OPTION_TRADE:
        if indicator is not None and indicator not in ONE_SIDED:
            problems.append(f"sideDetailsInd is {indicator}: an Option Trade is one-sided, and its sideDetailsInd is BUY or SELL")
        if "manualFlag" in record and record["manualFlag"] is not True:
            problems.append("manualFlag is not true: on an Option Trade it must be")
        with_fdid = False
        for name in ("buyDetails", "sellDetails"):
            for details in record.get(name, ()):
                with_fdid = with_fdid or "firmDesignatedID" in details
                if "orderID" not in details and "firmDesignatedID" not in details:
                    problems.append(f"{name} has neither orderID nor firmDesignatedID: a side of an Option Trade has one of them")
        if with_fdid and record.get("capacity") != OPTION_TRADE_CAPACITY_WITH_FDID:
            problems.append(f"capacity is {record.get('capacity')}, and a side gives a firmDesignatedID: "
                            f"capacity must be {OPTION_TRADE_CAPACITY_WITH_FDID} then")
    if event_code == TRADE_SUPPLEMENT and "buyDetails" not in record and "sellDetails" not in record:
        problems.append("a Trade Supplement has neither buyDetails nor sellDetails")
    for details in record.get(CLIENT_DETAILS, ()):
        lacking = [f"{CLIENT_DETAILS}.{name}" for name in CLIENT_DETAILS_REQUIRED if name not in details]
        if lacking:
            problems.append(f"missing {', '.join(lacking)}")
        given = [name for name in CLIENT_DETAILS_BLANK if name in details]
        if given:
            problems.append(f"{CLIENT_DETAILS} has {' and '.join(given)}, which must be blank on the client side")
    for name in sorted((SIDE_DETAIL_FIELDS - {CLIENT_DETAILS}) & set(record)):
        for details in record[name]:
            if "firmDesignatedID" in details and "orderID" in details:
                problems.append(f"{name} has both firmDesignatedID and orderID")
            if "orderID" in details and "orderKeyDate" not in details:
                problems.append(f"missing {name}.orderKeyDate, required when orderID is given")
            if "firmDesignatedID" in details and "accountHolderType" not in details:
                problems.append(f"missing {name}.accountHolderType, required when firmDesignatedID is given")
    return problems


def _above_zero(record: dict, name: str) -> bool:
    """True when the record has the number and it is greater than 0."""
    return name in record and Decimal(str(record[name])) > 0


def quote_problems(event_code: str, record: dict) -> list[str]:
    """What breaks a rule of the specification on an equity quote (see QUOTE_EVENTS and the notes above it)."""
    problems: list[str] = []
    action = record.get("actionType")
    if action == "RPR" and "errorROEID" not in record:
        problems.append("actionType is RPR, and errorROEID is not given")
    if action == "NEW" and "errorROEID" in record:
        problems.append("actionType is NEW, and errorROEID is given")
    if event_code in PRICED_QUOTE_EVENTS:
        for price, quantity in QUOTE_SIDES:
            if price in record and quantity not in record:
                problems.append(f"{price} is given, and {quantity} is not")
            elif quantity in record and price not in record:
                problems.append(f"{quantity} is given, and {price} is not")
            elif _above_zero(record, price) and not _above_zero(record, quantity):
                problems.append(f"{price} is above 0, and {quantity} is not")
        unpriced = record.get("unpricedInd")
        priced = [price for price, _quantity in QUOTE_SIDES if _above_zero(record, price)]
        if unpriced is True:
            above = [name for side in QUOTE_SIDES for name in side if _above_zero(record, name)]
            if above:
                problems.append(f"unpricedInd is true, and {', '.join(above)} {'is' if len(above) == 1 else 'are'} above 0")
        if unpriced is False and not priced and "quoteWantedInd" not in record:
            problems.append("unpricedInd is false, and neither bidPrice nor askPrice is above 0")
    representative = record.get("representativeQuoteInd")
    if event_code == "MENQ":
        if representative is None:
            if "firmDesignatedID" not in record:
                problems.append("representativeQuoteInd is not given, and firmDesignatedID is missing")
        else:
            barred = [name for name in ("firmDesignatedID", "accountHolderType", "unsolicitedInd") if name in record]
            if barred:
                problems.append(f"representativeQuoteInd is given, and {', '.join(barred)} must be blank")
        if "firmDesignatedID" in record and "accountHolderType" not in record and representative is None:
            problems.append("firmDesignatedID is given, and accountHolderType is missing")
    if event_code in ("MENQ", "MENQS") and representative is not None:
        for name in REPRESENTATIVE_NEEDS.get(representative, ()):
            if not record.get(name):
                problems.append(f"representativeQuoteInd is {representative}, and {name} are not given")
        if representative in REPRESENTATIVE_WITHOUT_ORDERS:
            if event_code == "MENQS":
                problems.append(f"representativeQuoteInd is {representative}, which is not a value of a New Quote Supplement")
            else:
                given = [name for name in ("askAggregatedOrders", "bidAggregatedOrders") if record.get(name)]
                if given:
                    problems.append(f"representativeQuoteInd is {representative}, and {' and '.join(given)} are given")
    needs = MANUAL_FLAG_FALSE_NEEDS.get(event_code)
    if needs and record.get("manualFlag") is False and needs not in record:
        problems.append(f"manualFlag is false, and {needs} is missing")
    if event_code in SESSION_EVENTS and record.get("destinationType") == DISPLAY_ONLY_FACILITY and "session" not in record:
        problems.append(f"destinationType is {DISPLAY_ONLY_FACILITY}, and session is missing")
    if event_code == "MEQR" and "senderIMID" in record and record.get("senderIMID") == record.get("receiverIMID"):
        problems.append("senderIMID is the same as receiverIMID")
    if event_code == "MEQM":
        if "priorQuoteID" in record and record["priorQuoteID"] == record.get("quoteID"):
            problems.append("priorQuoteID is the same as quoteID")
        if ("priorQuoteID" in record) != ("priorQuoteKeyDate" in record):
            given, lacking = ("priorQuoteID", "priorQuoteKeyDate") if "priorQuoteID" in record else ("priorQuoteKeyDate", "priorQuoteID")
            problems.append(f"{given} is given, and {lacking} is missing")
    return problems


def record_problems(event_code: str, record: dict, requirements: dict[str, EventRequirements]) -> list[str]:
    """Everything that keeps a record from being written as its event requires. Empty when nothing does."""
    if event_code not in requirements:
        return [f"primary-sources has no field requirements for the event {event_code}, so the record cannot be checked"]
    wanted = requirements[event_code]
    missing = [name for name in wanted.required if _lacks(record, name)]
    for parent, names in wanted.nested_required.items():
        objects = record.get(parent)
        if not isinstance(objects, list):
            continue
        for n, details in enumerate(objects, start=1):
            where = f"{parent}[{n}]" if parent == LEG_DETAIL_FIELD or len(objects) > 1 else parent
            missing.extend(f"{where}.{name}" for name in names if isinstance(details, dict) and _lacks(details, name))
    problems = [f"missing {', '.join(missing)}"] if missing else []
    held = [name for name in wanted.retired if not _lacks(record, name)]
    if held:
        problems.append(f"{', '.join(held)} {'is' if len(held) == 1 else 'are'} retired and must be blank")
    problems.extend(side_detail_problems(event_code, record))
    if event_code in QUOTE_EVENTS:
        problems.extend(quote_problems(event_code, record))
    if event_code == MULTILEG_SUPPLEMENT:
        carries = any(name in record for name in SUPPLEMENT_CARRIES) or record.get(SUPPLEMENT_FLAG) is True
        if not carries:
            problems.append(
                "a supplement with no aggregated orders and no FDID, whose routeRejectedFlag is false, must have legDetails, "
                "and its legs cannot be written: Gold gives it all the legs of its order, not the additional ones")
    return problems


def nested_details(source: str, event_code: str, row: dict, detail_rows: list[dict],
                   mappings: list[FieldMapping], requirements: dict[str, EventRequirements]) -> tuple[dict, list[str]]:
    """The detail fields of a record, from the rows of the Gold side or leg table that belong to its event.

    Returns the fields, and what is wrong with the rows. Side details are an
    array of one object; leg details an array of the legs in leg_seq order.
    """
    if source not in DETAIL_TABLES:
        return {}, []
    table, _key, field_column, _fields, order_column = DETAIL_TABLES[source]
    parents = requirements[event_code].parents if event_code in requirements else ()
    shape = mappings_for(table, event_code, mappings)
    out: dict = {}
    problems: list[str] = []
    if field_column is None:
        if LEG_DETAIL_FIELD not in parents or event_code == MULTILEG_SUPPLEMENT or not detail_rows:
            return {}, []
        order = [leg.get(order_column) for leg in detail_rows]
        if any(not isinstance(n, int) or isinstance(n, bool) for n in order) or len(set(order)) != len(order):
            return {}, [f"the legs cannot be put in order: {order_column} is {order}"]
        out[LEG_DETAIL_FIELD] = [_shape_present(leg, shape) for leg in sorted(detail_rows, key=lambda leg: leg[order_column])]
        return out, []
    given: dict = {}
    for side in detail_rows:
        given.setdefault(side.get(field_column), []).append(side)
    for name in sorted(given, key=str):
        if name not in parents:
            problems.append(f"{name!r} is not a detail field of {event_code}")
        elif len(given[name]) > 1:
            problems.append(f"{name} has {len(given[name])} sets of details; a side is limited to 1")
        else:
            out[name] = [_shape_present(given[name][0], shape)]
    return out, problems


def rows_to_json_lines(rows: Iterable[dict],
                       gold_table: str,
                       mappings: list[FieldMapping]) -> Iterator[str]:
    """Yield one JSON object per line (newline-delimited JSON, NDJSON).

    The CAT submission format is NDJSON (one JSON object per line) inside
    a BZip2 wrapper. Section 6.1.2.2 of the spec.
    """
    for row in rows:
        event_code = row.get("cat_event_code") or row.get("event_code")
        if not event_code:
            raise SubmissionError("Row missing cat_event_code")
        ms = mappings_for(gold_table, event_code, mappings)
        shaped = shape_row(row, ms)
        yield encode_record(shaped)


# ---- Compression and checksum ---------------------------------------------


def write_compressed(lines: Iterable[str], output_path: Path) -> tuple[int, str]:
    """BZip2-compress the NDJSON stream to disk.

    Returns (uncompressed_byte_count, sha256_hex_of_uncompressed).
    """
    h = hashlib.sha256()
    uncompressed = 0
    with bz2.open(output_path, "wt", encoding="utf-8") as f:
        for line in lines:
            data = (line + "\n")
            h.update(data.encode("utf-8"))
            uncompressed += len(data.encode("utf-8"))
            f.write(data)
    return uncompressed, h.hexdigest()


# ---- File naming ----------------------------------------------------------


@dataclass
class SubmissionMetadata:
    submitter_id: str
    reporter_crd: str
    generation_date: date
    source: str
    group: str = ""
    file_number: int = 1
    spec_version: str = CAT_SPEC_VERSION
    record_count: int = 0
    uncompressed_size: int = 0
    sha256: str = ""
    file_type: str = field(init=False)      # the File Kind, from the source
    gold_table: str = field(init=False)
    deadline_et: str = field(init=False)

    def __post_init__(self):
        self.gold_table = source_table(self.source)
        self.file_type = source_file_kind(self.source)
        self.deadline_et = SUBMISSION_DEADLINES_BY_FILE_TYPE[self.file_type]

    def filename(self) -> str:
        if self.file_type == CAIS_FILE_KIND:
            return CAIS_FILE_NAME_TEMPLATE.format(
                submitter_id=self.submitter_id,
                reporter_crd=self.reporter_crd,
                gen_date=self.generation_date.strftime("%Y%m%d"),
                group=self.group or "0",
                file_no=self.file_number,
            ) + ".bz2"
        return FILE_NAME_TEMPLATE.format(
            submitter_id=self.submitter_id,
            reporter_crd=self.reporter_crd,
            gen_date=self.generation_date.strftime("%Y%m%d"),
            group=f"{self.group}_" if self.group else "",
            file_kind=self.file_type,
            file_no=self.file_number,
        ) + ".bz2"


# ---- Top-level entry point -------------------------------------------------


def generate_submission(rows: Iterable[dict],
                        meta: SubmissionMetadata,
                        mappings: list[FieldMapping],
                        output_dir: Path) -> SubmissionMetadata:
    """Produce a single CAIS file from an iterable of Gold rows.

    Industry Member events are not written here: three sources share one File
    Kind, so a file per source would give the same name to three files. Use
    generate_order_event_files.
    """
    if meta.file_type != CAIS_FILE_KIND:
        raise SubmissionError(
            f"{meta.source}: Industry Member events are written by generate_order_event_files, one combined file "
            f"per CAT Reporter IMID. A file per source would have the name of the other sources' files.")
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / meta.filename()

    counted_rows: list[dict] = list(rows)
    meta.record_count = len(counted_rows)

    if meta.record_count == 0:
        raise SubmissionError("Cannot produce empty submission")

    lines = rows_to_json_lines(counted_rows, meta.gold_table, mappings)
    uncompressed, sha = write_compressed(lines, out_path)
    meta.uncompressed_size = uncompressed
    meta.sha256 = sha

    logger.info(
        "Wrote %s (%d records, %d bytes uncompressed, sha256=%s)",
        out_path, meta.record_count, uncompressed, sha,
    )
    return meta


# ---- Industry Member files: one per CAT Reporter IMID -----------------------

IM_SOURCES = tuple(source for source, (_table, kind) in SOURCES.items() if kind == CAT_IM_FILE_KIND)


@dataclass
class OrderEventsFile:
    """One Industry Member file that was written."""
    submitter_id: str
    reporter_imid: str
    generation_date: date
    group: str
    file_number: int
    sources: tuple[str, ...]
    record_count: int
    uncompressed_size: int
    sha256: str
    path: Path
    file_type: str = CAT_IM_FILE_KIND
    spec_version: str = CAT_SPEC_VERSION
    deadline_et: str = SUBMISSION_DEADLINES_BY_FILE_TYPE[CAT_IM_FILE_KIND]

    def filename(self) -> str:
        return self.path.name


def order_events_file_name(submitter_id: str, reporter_imid: str, generation_date: date, group: str, file_number: int) -> str:
    return FILE_NAME_TEMPLATE.format(
        submitter_id=submitter_id, reporter_crd=reporter_imid, gen_date=generation_date.strftime("%Y%m%d"),
        group=f"{group}_" if group else "", file_kind=CAT_IM_FILE_KIND, file_no=file_number) + ".bz2"


def run_generation_date_and_group(run_at: datetime) -> tuple[date, str]:
    """The File Generation Date and the Group of the files of a run, from the moment the run began.

    File Generation Date (Table 126, PDF p.321): "The date the file was
    generated or reported", not the Event Date of the records in it. It is the
    date of the run in Eastern Time, the time CAT keeps. From 6 December 2026
    the specification refuses a date more than one calendar day after the
    upload, which a date of generation cannot be.

    Group (Table 126): "Reporter defined string to guarantee uniqueness of a
    file". It is the time of the run to the microsecond, as 'R' and twelve
    digits, so two runs on one day do not give a file the same name, wherever
    each run writes and whatever the other left behind. The base file name
    "must be globally unique among all other Data Files" (PDF p.322).
    """
    if run_at.tzinfo is None or run_at.utcoffset() is None:
        raise SubmissionError(f"The time of the run, {run_at!r}, has no time zone, so its date in Eastern Time cannot be told")
    eastern = run_at.astimezone(ZoneInfo(CAT_TIME_ZONE))
    return eastern.date(), f"R{eastern:%H%M%S}{eastern.microsecond:06d}"


def _field_column(gold_table: str, event_code: str, cat_field: str, mappings: list[FieldMapping]) -> str | None:
    for m in mappings_for(gold_table, event_code, mappings):
        if m.cat_json_field == cat_field:
            return m.gold_column
    return None


def generate_order_event_files(rows_by_source: dict[str, Iterable[dict]],
                               submitter_id: str,
                               run_at: datetime,
                               mappings: list[FieldMapping],
                               output_dir: Path,
                               group: str | None = None,
                               max_file_bytes: int = MAX_FILE_BYTES,
                               details_by_source: dict[str, Iterable[dict]] | None = None,
                               requirements: dict[str, EventRequirements] | None = None) -> list[OrderEventsFile]:
    """Write the Industry Member events of a run: one file per CAT Reporter IMID, split only at the size limit.

    rows_by_source gives the Gold rows of each source (IM_SOURCES). The records
    of all sources go in the same file: they have one File Kind, so a file per
    source would give several files one name (Section 6.1.1).

    details_by_source gives the rows of the Gold side or leg table of a source
    (DETAIL_TABLES): the sides of the trades and fulfillments, the legs of the
    multi-leg orders. A row belongs to the event whose row key it carries.

    requirements is what each event requires (load_field_requirements). Left
    out, it is read from primary-sources/.

    A file holds the records of one reporter only: "All events within the file
    must be for the same CAT Reporter IMID" (Section 6.1.3, PDF p.325). The
    reporter of a record is its cat_reporter_imid. A reporter's records fill
    file 000001; a file that would pass max_file_bytes uncompressed is closed
    and the next has the next File Number.

    Everything is checked before anything is written, and a run that cannot
    write every record writes none:
      an order type that is not CAB, LMT or MKT raises OrderTypeError, listing
        every such record by firmROEID and type;
      a record that lacks a field its event requires, at the top or inside its
        details, or that cannot be written as the specification has it, raises
        IncompleteRecordsError, listing every such record once with all that is
        wrong with it. A column that is not in a row is a field that is missing;
      a record longer than 8,190 bytes raises RecordTooLongError, listing every
        such record;
      a file of the run's name that is already in output_dir raises
        SubmissionError: a re-run does not reuse a name.
    The files are written under a temporary name and given their own only when
    all of them are complete.
    """
    for source in rows_by_source:
        if source not in IM_SOURCES:
            raise SubmissionError(f"{source!r} is not a source of Industry Member events; expected some of {list(IM_SOURCES)}")
    if not isinstance(max_file_bytes, int) or max_file_bytes < MAX_RECORD_BYTES:
        raise SubmissionError(f"A file must be allowed at least one record of {MAX_RECORD_BYTES} bytes; {max_file_bytes!r} was given")
    for source in details_by_source or {}:
        if source not in DETAIL_TABLES:
            raise SubmissionError(f"{source!r} has no details; expected some of {list(DETAIL_TABLES)}")
    if requirements is None:
        requirements = load_field_requirements()
    details: dict[str, dict] = {}
    for source, detail_rows in (details_by_source or {}).items():
        key = DETAIL_TABLES[source][1]
        for detail in detail_rows:
            details.setdefault(source, {}).setdefault(detail.get(key), []).append(detail)
    generation_date, run_group = run_generation_date_and_group(run_at)
    group = run_group if group is None else group
    if not GROUP_TEXT.fullmatch(group):
        raise SubmissionError(f"Group {group!r} is not Alphanumeric (20)")

    # 1. Every record with an order type CAT does not have, before anything else is looked at.
    held: list[tuple[str, str, dict]] = []          # (source, event code, row), in the order given
    bad_types: list[tuple[str, str, str, str]] = []
    for source in IM_SOURCES:
        table = source_table(source)
        for row in rows_by_source.get(source, ()):
            event_code = row.get("cat_event_code") or row.get("event_code")
            if not event_code:
                raise SubmissionError(f"{source}: a row has no cat_event_code (firmROEID {row.get(FIRM_ROE_ID_COLUMN)!r})")
            held.append((source, event_code, row))
            column = _field_column(table, event_code, ORDER_TYPE_FIELD, mappings)
            order_type = row.get(column) if column else None
            if order_type is not None and order_type not in CAT_ORDER_TYPES:
                bad_types.append((source, str(row.get(REPORTER_COLUMN)), str(row.get(FIRM_ROE_ID_COLUMN)), f"order type {order_type!r}"))
    if bad_types:
        raise OrderTypeError(
            f"CAT's order types are {', '.join(CAT_ORDER_TYPES)} (Appendix G, orderType). These records carry another.", bad_types)
    if not held:
        raise SubmissionError("Cannot produce empty submission")

    # 2. Every record as its line, by reporter, with its details. Every record that cannot be written
    #    as its event requires is found before the run stops, and each is listed with all that is wrong.
    lines: dict[str, list[tuple[str, bytes]]] = {}
    too_long: list[tuple[str, str, str, str]] = []
    incomplete: list[tuple[str, str, str, str]] = []
    for source, event_code, row in held:
        reporter, firm_roe_id = row.get(REPORTER_COLUMN), row.get(FIRM_ROE_ID_COLUMN)
        faults: list[str] = []
        line = b""
        if not isinstance(reporter, str) or not REPORTER_IMID_TEXT.fullmatch(reporter):
            faults.append(f"{REPORTER_COLUMN} is {reporter!r}, not a CAT Reporter IMID (Alphanumeric (7)), so the record has no file to go in")
        try:
            shaped = _shape_present(row, mappings_for(source_table(source), event_code, mappings))
            own = details.get(source, {}).get(row.get(DETAIL_TABLES[source][1]), []) if source in DETAIL_TABLES else []
            nested, nested_faults = nested_details(source, event_code, row, own, mappings, requirements)
            shaped.update(nested)
            faults.extend(nested_faults)
            faults.extend(record_problems(event_code, shaped, requirements))
            line = (encode_record(shaped) + "\n").encode("utf-8")
        except SubmissionError as error:
            faults.append(str(error))
        if faults:
            incomplete.append((source, str(reporter), str(firm_roe_id), "; ".join(faults)))
            continue
        if len(line) > MAX_RECORD_BYTES:
            too_long.append((source, reporter, str(firm_roe_id), f"{len(line)} bytes"))
        lines.setdefault(reporter, []).append((source, line))
    if incomplete:
        raise IncompleteRecordsError(
            "These records lack a field their event requires, or cannot be written as the specification has them.", incomplete)
    if too_long:
        raise RecordTooLongError(
            f"A line of a CAT file is at most {MAX_RECORD_BYTES} bytes (Section 6.1.2.1). These records are longer.", too_long)

    # 3. The files of each reporter: split only where the next record would pass the limit.
    planned: list[tuple[str, int, list[tuple[str, bytes]]]] = []
    for reporter in sorted(lines):
        file_number, size, batch = 1, 0, []
        for source, line in lines[reporter]:
            if batch and size + len(line) > max_file_bytes:
                planned.append((reporter, file_number, batch))
                file_number, size, batch = file_number + 1, 0, []
            batch.append((source, line))
            size += len(line)
        planned.append((reporter, file_number, batch))
        if file_number > MAX_FILE_NUMBER:
            raise SubmissionError(f"Reporter {reporter} needs {file_number} files; a File Number has six digits")

    # 4. No name of this run may be in use.
    output_dir.mkdir(parents=True, exist_ok=True)
    targets = [output_dir / order_events_file_name(submitter_id, reporter, generation_date, group, number)
               for reporter, number, _batch in planned]
    in_use = sorted(path.name for path in targets if path.exists())
    if in_use:
        raise SubmissionError(
            f"{output_dir} already holds {in_use}. A file name is used once: a re-run takes another Group. No file was written.")

    # 5. Write all of them under a temporary name, and name them only when all are complete.
    written: list[OrderEventsFile] = []
    parts: list[Path] = []
    named: list[Path] = []
    try:
        for (reporter, number, batch), target in zip(planned, targets):
            part = target.with_name("." + target.name + ".part")
            parts.append(part)
            digest, size = hashlib.sha256(), 0
            with bz2.open(part, "xb") as handle:
                for _source, line in batch:
                    handle.write(line)
                    digest.update(line)
                    size += len(line)
            written.append(OrderEventsFile(
                submitter_id=submitter_id, reporter_imid=reporter, generation_date=generation_date, group=group,
                file_number=number, sources=tuple(s for s in IM_SOURCES if any(source == s for source, _line in batch)),
                record_count=len(batch), uncompressed_size=size, sha256=digest.hexdigest(), path=target))
        for part, target in zip(parts, targets):
            os.link(part, target)                   # fails if the name was taken meanwhile; never overwrites
            named.append(target)
            part.unlink()
    except BaseException:
        for path in parts + named:
            path.unlink(missing_ok=True)
        raise
    for item in written:
        logger.info("Wrote %s (%d records, %d bytes uncompressed, sha256=%s)",
                    item.path, item.record_count, item.uncompressed_size, item.sha256)
    return written


# ---- Spark integration -----------------------------------------------------


def with_cat_timestamps(df: Any) -> Any:
    """df with every TIMESTAMP column written as a CAT Timestamp STRING.

    A Gold TIMESTAMP is an instant. date_format writes it in the session's
    time zone, so this must be called, and its result collected, while the
    session's time zone is Eastern Time: collect_cat_rows does that. Doing the
    conversion in Spark matters. Collected to Python, a TIMESTAMP becomes a
    datetime with no time zone, in the time zone of the driver's operating
    system, and the moment can no longer be told.
    A TIMESTAMP_NTZ column is left alone: it is not an instant.
    """
    from pyspark.sql import functions as F  # type: ignore
    return df.select(*[
        F.concat(F.date_format(F.col(f.name), SPARK_TIMESTAMP_PATTERN), F.lit(NANOSECOND_PADDING)).alias(f.name)
        if f.dataType.typeName() == "timestamp" else F.col(f.name)
        for f in df.schema.fields
    ])


def collect_cat_rows(spark: Any, df: Any) -> list[dict]:
    """Rows of df as dicts, with their timestamps as CAT Timestamp STRINGs in Eastern Time."""
    setting = "spark.sql.session.timeZone"
    before = spark.conf.get(setting)
    spark.conf.set(setting, CAT_TIME_ZONE)
    try:
        return [r.asDict(recursive=True) for r in with_cat_timestamps(df).collect()]
    finally:
        spark.conf.set(setting, before)


def collect_rows_from_gold(spark: Any, source: str, event_date: date) -> list[dict]:
    """Pull rows from the Gold fact of a source for one event-date partition.

    This is a thin wrapper around spark.sql; in production you'd push
    the column projection and filter into the SQL rather than collecting
    everything client-side. The structure is included to make the unit
    of work visible.
    """
    table = f"{GOLD_SCHEMA}.{source_table(source)}"
    df = spark.table(table).filter(
        f"event_date = '{event_date.strftime('%Y-%m-%d')}'"
    )
    return collect_cat_rows(spark, df)


def collect_details_from_gold(spark: Any, source: str, event_date: date) -> list[dict]:
    """The rows of a source's side or leg table that belong to the events of one event-date partition."""
    table, key, _field, _fields, _order = DETAIL_TABLES[source]
    events = spark.table(f"{GOLD_SCHEMA}.{source_table(source)}").filter(
        f"event_date = '{event_date.strftime('%Y-%m-%d')}'").select(key)
    return collect_cat_rows(spark, spark.table(f"{GOLD_SCHEMA}.{table}").join(events, key, "left_semi"))


# ---- CLI -------------------------------------------------------------------


def _build_argparser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--submitter-id", required=True)
    p.add_argument("--source", nargs="+", default=list(IM_SOURCES), choices=sorted(SOURCES),
                   help="the Gold tables the records come from. Default: every source of Industry Member events, "
                        "which are written together. cais_submission is written alone")
    p.add_argument("--event-date", required=True,
                   help="YYYY-MM-DD; the Gold partition to submit. It is not the date in the file name: "
                        "that is the date of the run")
    p.add_argument("--reporter-crd",
                   help="CAIS only: the reporter of the file. An Industry Member file takes its reporter from its records")
    p.add_argument("--group", default=None,
                   help="Group of the file name. Industry Member files: default, the time of the run, so that no run "
                        "reuses a name. CAIS: left out of the name when empty")
    p.add_argument("--file-number", type=int, default=1, help="CAIS only")
    p.add_argument("--max-file-bytes", type=int, default=MAX_FILE_BYTES,
                   help="uncompressed size above which an Industry Member file is split")
    p.add_argument("--output-dir", required=True, type=Path)
    p.add_argument("--field-mapping",
                   default="ddl/gold/06_cat_field_mapping.csv",
                   type=Path)
    p.add_argument("--field-requirements", default=None, type=Path,
                   help="folder of the extracts of the specification's event tables; default, primary-sources/ of this repository")
    p.add_argument("--dry-run", action="store_true",
                   help="Validate inputs and exit without writing")
    return p


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    args = _build_argparser().parse_args(argv)
    run_at = datetime.now(ZoneInfo(CAT_TIME_ZONE))

    try:
        evt_date = datetime.strptime(args.event_date, "%Y-%m-%d").date()
    except ValueError as e:
        logger.error("Invalid --event-date: %s", e)
        return 2
    sources = list(dict.fromkeys(args.source))
    cais = "cais_submission" in sources
    if cais and len(sources) > 1:
        logger.error("cais_submission is written alone, not with %s", [s for s in sources if s != "cais_submission"])
        return 2
    if cais and not args.reporter_crd:
        logger.error("--reporter-crd is required for cais_submission")
        return 2
    if not cais and (args.reporter_crd or args.file_number != 1):
        logger.error("--reporter-crd and --file-number are for cais_submission. An Industry Member file takes its "
                     "reporter from its records, and its File Number from their size")
        return 2

    mappings = load_field_mappings(args.field_mapping)
    logger.info("Loaded %d field mappings from %s", len(mappings), args.field_mapping)

    if args.dry_run:
        logger.info("Dry-run OK. sources=%s file_kind=%s event_date=%s mappings=%d",
                    sources, source_file_kind(sources[0]), evt_date, len(mappings))
        return 0

    # In production this would obtain a Spark session; for unit tests the
    # caller injects rows directly via the module API rather than the CLI.
    try:
        from pyspark.sql import SparkSession  # type: ignore
        spark = SparkSession.builder.appName(
            f"cat-submission-{'-'.join(sources)}-{evt_date}"
        ).getOrCreate()
    except ImportError:
        logger.error(
            "PySpark not available. Use this CLI inside a Databricks job, "
            "or call generate_order_event_files() directly with pre-fetched rows."
        )
        return 3

    if cais:
        rows = collect_rows_from_gold(spark, "cais_submission", evt_date)
        meta = SubmissionMetadata(
            submitter_id=args.submitter_id,
            reporter_crd=args.reporter_crd,
            generation_date=evt_date,
            source="cais_submission",
            group=args.group or "",
            file_number=args.file_number,
        )
        generate_submission(rows, meta, mappings, args.output_dir)
        report = [{"filename": meta.filename(), "file_kind": meta.file_type, "record_count": meta.record_count,
                   "uncompressed_size": meta.uncompressed_size, "sha256": meta.sha256,
                   "deadline_et": meta.deadline_et, "spec_version": meta.spec_version}]
    else:
        rows_by_source = {source: collect_rows_from_gold(spark, source, evt_date) for source in sources}
        details_by_source = {source: collect_details_from_gold(spark, source, evt_date) for source in sources if source in DETAIL_TABLES}
        try:
            files = generate_order_event_files(rows_by_source, args.submitter_id, run_at, mappings, args.output_dir,
                                               group=args.group, max_file_bytes=args.max_file_bytes,
                                               details_by_source=details_by_source,
                                               requirements=load_field_requirements(args.field_requirements))
        except RefusedRecordsError as error:
            logger.error("%s", error)
            return 4
        report = [{"filename": f.filename(), "file_kind": f.file_type, "reporter": f.reporter_imid,
                   "file_number": f.file_number, "sources": list(f.sources), "record_count": f.record_count,
                   "uncompressed_size": f.uncompressed_size, "sha256": f.sha256,
                   "deadline_et": f.deadline_et, "spec_version": f.spec_version} for f in files]

    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
