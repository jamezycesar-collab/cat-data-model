# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-pretrade-data-model contributors
"""Tests for the order-system fit-gap: it covers every field, names real columns and is up to date."""
from __future__ import annotations

import csv

import build_oms_fit_gap as fit_gap


def test_every_active_event_has_a_table():
    events = fit_gap.active_events()
    assert len(events) == 88
    tables = {code: fit_gap.table_of(code) for code in events}
    assert set(tables.values()) == set(fit_gap.TABLE_BY_SUFFIX)


def test_every_field_of_every_event_is_covered():
    events = fit_gap.active_events()
    rows = fit_gap.build_rows()
    covered = {(r["product"], code, r["cat_field"]) for r in rows for code in r["events"].split()}
    expected = set()
    for product in fit_gap.EXTRACTS:
        for code, event_rows in fit_gap.read_extract(product).items():
            if code in events:
                expected |= {(product, code, field) for field, _ in fit_gap.qualified_fields(event_rows)}
    assert covered == expected
    assert {code for _, code, _ in covered} == set(events)


def test_placeholders_are_left_out_and_nothing_else():
    rows = fit_gap.build_rows()
    assert not [r for r in rows if r["cat_field"].split(".")[-1] in fit_gap.PLACEHOLDERS]
    for product in fit_gap.EXTRACTS:
        with fit_gap.EXTRACTS[product].open(encoding="utf-8", newline="") as handle:
            names = {r["field_name"] for r in csv.DictReader(handle)} - set(fit_gap.PLACEHOLDERS)
        found = {r["cat_field"].split(".")[-1] for r in rows if r["product"] == product}
        assert names == found


def test_sources_name_columns_the_ddl_has():
    assert fit_gap.check_rows(fit_gap.build_rows(), fit_gap.ddl_columns()) == []


def test_a_wrong_column_or_kind_is_reported():
    tables = fit_gap.ddl_columns()
    row = dict(fit_gap.build_rows()[0])
    assert fit_gap.check_rows([dict(row, how="direct", source_columns="order_event.no_such_column")], tables)
    assert fit_gap.check_rows([dict(row, how="none", source_columns="order_event.symbol")], tables)
    assert fit_gap.check_rows([dict(row, how="direct", source_columns="")], tables)
    assert fit_gap.check_rows([dict(row, how="guess", source_columns="order_event.symbol")], tables)


def test_required_on_matches_the_extract():
    rows = {(r["product"], r["table"], r["cat_field"]): r for r in fit_gap.build_rows()}
    assert "MENO" in rows[("equity", "order_event", "firmROEID")]["required_on"].split()
    assert rows[("equity", "order_event", "errorROEID")]["required_on"] == ""
    assert rows[("multileg", "order_event", "legDetails.legRatioQuantity")]["how"] == "direct"
    assert rows[("equity", "execution", "sideDetails.side")]["events"].split() == ["MEOT", "MEOTS", "MEOF", "MEOFS"]


def test_every_gap_has_an_owner_and_nothing_else_does():
    rows = fit_gap.build_rows()
    for row in rows:
        assert (row["owner"] in fit_gap.OWNERS) == (row["how"] in ("none", "partial")), row
    owners = {r["cat_field"]: r["owner"] for r in rows if r["owner"]}
    assert owners["firmROEID"] == "reporting"
    assert owners["openCloseIndicator"] == "order_system"
    assert owners["nbbPrice"] == "market_data"
    assert owners["sideDetails.originatingIMID"] == "reference_data"
    assert set(fit_gap.OWNER_NOTES) <= set(fit_gap.OWNER_OF)


def test_ats_only_fields_are_the_twelve_of_the_dictionary():
    assert len(fit_gap.ATS_ONLY_FIELDS) == 12
    rows = fit_gap.build_rows()
    flagged = {r["cat_field"] for r in rows if r["ats_only"]}
    assert flagged == set(fit_gap.ATS_ONLY_FIELDS)
    assert all(r["owner"] == "market_data" for r in rows if r["cat_field"].startswith(("nbb", "nbo")))


def test_ats_only_fields_are_out_of_scope_except_the_quote_sequence_number():
    rows = fit_gap.build_rows()
    out = {(r["table"], r["cat_field"]) for r in rows if r["in_scope"] == "N"}
    assert {field for _, field in out} == set(fit_gap.ATS_ONLY_FIELDS)
    assert ("quote_event", "seqNum") not in out
    assert ("order_event", "seqNum") in out
    assert [r for r in rows if r["table"] == "quote_event" and r["cat_field"] == "seqNum"][0]["how"] == "direct"
    assert not [r for r in rows if r["owner"] == "market_data" and r["in_scope"] == "Y"]


def test_equity_has_no_order_system_gap_left():
    rows = fit_gap.build_rows()
    left = [r for r in rows if r["product"] == "equity" and r["owner"] == "order_system" and r["in_scope"] == "Y"]
    assert left == []
    by_key = {(r["product"], r["table"], r["cat_field"]): r for r in rows}
    assert by_key[("equity", "order_event", "orderKeyDate")]["source_columns"] == "order_event.order_key_date"
    assert by_key[("equity", "execution", "buyDetails")]["source_columns"].startswith("execution_side.")
    assert by_key[("equity", "quote_event", "routedQuoteID")]["source_columns"] == "quote_route.routed_quote_id"
    assert by_key[("equity", "order_modification", "aggregatedOrders")]["source_columns"] == "order_aggregation.order_modification_id"
    # what the reporting step and reference data supply is still a gap, by design
    assert by_key[("equity", "order_event", "firmROEID")]["owner"] == "reporting"
    assert by_key[("equity", "execution", "sideDetails.originatingIMID")]["owner"] == "reference_data"


def test_the_six_ddl_copies_agree_on_the_tables_the_events_use():
    import re
    from pathlib import Path

    repo = Path(fit_gap.__file__).resolve().parents[1]
    tables = list(fit_gap.TABLE_BY_SUFFIX) + ["execution_side", "order_aggregation", "quote_route"]

    def columns(text: str, table: str) -> list[str]:
        start = text.index(f"CREATE TABLE IF NOT EXISTS {table} (\n")
        return re.findall(r"^ (\w+) ", text[start:text.index("\n)", start)], re.M)

    main = {name: (repo / "ddl" / f"CAT_PreTrade_DDL_{name}.sql").read_text(encoding="utf-8")
            for name in ("DeltaLake", "Hive", "Fabric_Lakehouse", "Fabric_Warehouse")}
    split = {"expanded-model": "delta", "expanded-model-hive": "hive"}
    for table in tables:
        expected = columns(main["DeltaLake"], table)
        assert len(expected) == len(set(expected)), table
        for name, text in main.items():
            assert columns(text, table) == expected, (name, table)
        for folder in split:
            holders = [p for p in sorted((repo / "ddl" / folder).glob("*.sql"))
                       if f"CREATE TABLE IF NOT EXISTS {table} (\n" in p.read_text(encoding="utf-8")]
            assert len(holders) == 1, (folder, table)
            assert columns(holders[0].read_text(encoding="utf-8"), table) == expected, (folder, table)


def test_comment_codes_that_are_not_events_are_found():
    notes = fit_gap.event_code_notes(fit_gap.ddl_columns())
    assert ("order_event", "EOA", "not a CAT IM event code") in notes
    assert all(table in fit_gap.ddl_columns() for table, _, _ in notes)


def test_outputs_are_up_to_date():
    assert fit_gap.main(["--check"]) == 0


if __name__ == "__main__":
    import sys

    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_") and callable(value)]
    failed = 0
    for test in tests:
        try:
            test()
            print(f"  PASS  {test.__name__}")
        except AssertionError as error:
            failed += 1
            print(f"  FAIL  {test.__name__}: {error}")
    print()
    print(f"{len(tests) - failed}/{len(tests)} tests passed")
    sys.exit(1 if failed else 0)
