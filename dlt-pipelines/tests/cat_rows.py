# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-data-model contributors
"""Gold rows for the submission generator's tests: a row with every field of an event, and the record it should give.

A row is built from the field mapping (which Gold column holds which CAT
field) and one table of values, by CAT field name or by the Gold data type.
The record expected of it is built from the same table's JSON side and the
specification's own list of the event's fields, so a field the generator
drops, renames or writes in another JSON type shows.

The values are placeholders of the right type. They are not a realistic
event: CAT's rules between fields (a tapeTradeID and a reportingExceptionCode
together, say) are not what these rows are for.
"""
from __future__ import annotations

import csv
import datetime
import decimal
import pathlib

REPO = pathlib.Path(__file__).resolve().parents[2]
D = decimal.Decimal
EVENT_DAY = "20260306"
TIMESTAMP = "20260306T100000.000000000"          # as Spark hands a Gold TIMESTAMP to the generator

# CAT field -> (the value Gold holds, the value the JSON record has)
BY_FIELD = {
    "actionType": ("RPR", "RPR"),
    "errorROEID": ("12345678", 12345678),
    "CATReporterIMID": ("ABCD", "ABCD"),
    "orderType": ("LMT", "LMT"),
    "timeInForce": ("DAY=20260306", {"DAY": 20260306}),
    "handlingInstructions": ("AOK|DISP=10.00", {"AOK": True, "DISP": 10}),
    "atsOrderType": ("PEG|midPEG", ["PEG", "midPEG"]),
    "aggregatedOrders": ('[{"orderID":"AGG1","orderKeyDate":"20260306T000000","quantity":"800"}]',
                         [{"orderID": "AGG1", "orderKeyDate": "20260306T000000", "quantity": 800}]),
    "sideDetailsInd": ("NA", "NA"),
    "fulfillmentLinkType": ("Y", "Y"),
    # Equity quotes. A quote that is priced, on both sides, representing customer orders on both.
    "unpricedInd": (False, False),
    "representativeQuoteInd": ("C", "C"),
    "askAggregatedOrders": ('[{"orderID":"ASK1","orderKeyDate":"20260306T000000","quantity":"300"}]',
                            [{"orderID": "ASK1", "orderKeyDate": "20260306T000000", "quantity": 300}]),
    "bidAggregatedOrders": ('[{"orderID":"BID1","orderKeyDate":"20260306T000000"},{"orderID":"BID2","orderKeyDate":"20260306T000000"}]',
                            [{"orderID": "BID1", "orderKeyDate": "20260306T000000"}, {"orderID": "BID2", "orderKeyDate": "20260306T000000"}]),
    "receiverIMID": ("123:RCVR", "123:RCVR"),        # not the sender
    "priorQuoteID": ("PRIORQ1", "PRIORQ1"),          # not the quoteID
}
# Gold data type of the field mapping -> (the value Gold holds, the value the JSON record has)
BY_TYPE = {
    "STRING": ("X", "X"),
    "TIMESTAMP": (TIMESTAMP, TIMESTAMP),
    "DATETIME": (TIMESTAMP, TIMESTAMP),              # the multi-leg rows of the mapping call a timestamp DATETIME
    "DECIMAL": (D("12.000000000000000000"), 12),
    "BIGINT": (7, 7),
    "INT": (7, 7),
    "DATE": (datetime.date(2026, 3, 6), 20260306),
    "BOOLEAN": (True, True),
}
NO_FIELD_NAMES = {"retiredFieldPosition", "reservedForFutureUse"}
DETAIL_FIELDS = {"buyDetails", "sellDetails", "clientDetails", "firmDetails", "legDetails"}
# The three names the Route Modified table of v4.2.0r4 writes with a capital (PDF p.100).
SPELLED = {"AffiliateFlag": "affiliateFlag", "IsoInd": "isoInd", "DupROIDCond": "dupROIDCond"}


def mapping_rows() -> list[dict]:
    with (REPO / "ddl" / "gold" / "06_cat_field_mapping.csv").open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _applies(row: dict, table: str, event: str) -> bool:
    codes = row["cat_event_codes"]
    return row["gold_table"] == table and (codes in ("ALL", "") or event in [c.strip() for c in codes.split(",")])


def _values(row: dict, event: str, n: int):
    field = row["cat_json_field"]
    if field == "firmROEID":
        return f"{EVENT_DAY}_{event}{n}", f"{EVENT_DAY}_{event}{n}"
    if field == "type":
        return event, event
    return BY_FIELD.get(field) or BY_TYPE[row["data_type"]]


def full_row(table: str, event: str, n: int = 1, **overrides) -> dict:
    """A Gold row of the table with a value in every column that holds a field of the event's table.

    A column the mapping keeps for a field the specification has retired (the
    RFQ fields of the equity quotes) has no value: such a field must be blank.
    """
    fields = set(spec_fields(event))
    row = {m["gold_column"]: _values(m, event, n)[0] for m in mapping_rows()
           if _applies(m, table, event) and m["cat_json_field"] in fields}
    row.update(overrides)
    return row


def spec_fields(event: str) -> list[str]:
    """The top-level fields of the event in the specification's table of it, as the field mapping spells them."""
    family = "multileg" if event.startswith("ML") else "option" if event.startswith("MO") else "equity"
    with (REPO / "primary-sources" / f"cat_im_{family}_field_requirements.csv").open(newline="", encoding="utf-8") as handle:
        return [SPELLED.get(r["field_name"], r["field_name"]) for r in csv.DictReader(handle)
                if r["event_code"] == event and r["seq"].isdigit() and r["field_name"] not in NO_FIELD_NAMES]


def expected_record(table: str, event: str, n: int = 1, **details) -> dict:
    """The JSON record a full row should give: every field of the specification's table, in its JSON type.

    details gives the nested fields (buyDetails=[...], legDetails=[...]) the
    test supplied through the side or leg table. A detail field of the event
    that is not given is not expected.
    """
    by_field = {m["cat_json_field"]: _values(m, event, n)[1] for m in mapping_rows() if _applies(m, table, event)}
    record = {}
    for field in spec_fields(event):
        if field in DETAIL_FIELDS:
            if field in details:
                record[field] = details[field]
        else:
            record[field] = by_field[field]         # a KeyError here: the specification has a field the mapping lacks
    return record
