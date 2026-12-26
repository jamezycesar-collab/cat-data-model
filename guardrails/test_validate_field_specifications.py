# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 cat-pretrade-data-model contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests of the File Kind check of validate_field_specifications.py, and of the submission generator's use of it."""
from __future__ import annotations

import datetime
import importlib.util
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import validate_field_specifications as v  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
KIND = "OrderEvents"


@pytest.fixture(scope="module")
def cat_pdf_text() -> str:
    pins = json.loads(v.PINS_FILE.read_text(encoding="utf-8"))
    return v.extract_pdf_text(pins["cat_im_spec"]["filename"])


@pytest.fixture(scope="module")
def previous_pdf_text() -> str:
    """The version before the pinned one: where a field the pinned version retired still has its data type."""
    pins = json.loads(v.PINS_FILE.read_text(encoding="utf-8"))
    return v.extract_pdf_text(pins["cat_im_spec_previous"]["filename"])


@pytest.fixture(scope="module")
def generator():
    spec = importlib.util.spec_from_file_location("submission_generator", v.SUBMISSION_GENERATOR)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module          # dataclasses look the module up by name
    spec.loader.exec_module(module)
    return module


# ---------------------------------------------------------------- what the specification says

def test_the_pinned_specification_gives_one_file_kind(cat_pdf_text):
    assert v.im_file_kinds_in_spec(cat_pdf_text) == {KIND}
    flat = " ".join(cat_pdf_text.split())
    assert "The events within this Technical Specifications are assigned to File Kind" in flat


def test_a_specification_with_another_kind_or_none_is_reported():
    two = "File Kind Alphanumeric (20) Set to 'OrderEvents'. ... File Kind Alphanumeric (20) Set to 'QuoteEvents'."
    assert v.im_file_kinds_in_spec(two) == {"OrderEvents", "QuoteEvents"}
    assert "expected exactly one value" in v.check_file_kinds(two, [])[0]
    assert "expected exactly one value" in v.check_file_kinds("no such table", [])[0]


# ---------------------------------------------------------------- the repository as it is

def test_the_repository_uses_only_that_file_kind(cat_pdf_text):
    assert v.check_file_kinds(cat_pdf_text, v.load_field_mapping()) == []


def test_every_mapping_row_of_an_industry_member_table_is_order_events():
    rows = v.load_field_mapping()
    kinds = {(r["gold_table"].startswith("fact_cais_"), r["cat_submission_file_type"]) for r in rows}
    assert kinds == {(False, KIND), (True, "CAIS")}


# ---------------------------------------------------------------- what each check reports

def test_a_mapping_row_with_another_kind_is_reported_with_its_line():
    rows = [
        {"gold_table": "fact_equity_order_events", "gold_column": "side", "cat_submission_file_type": "OrderEvents"},
        {"gold_table": "fact_equity_allocation_events", "gold_column": "price", "cat_submission_file_type": "Allocations"},
        {"gold_table": "fact_cais_fdid", "gold_column": "fdid", "cat_submission_file_type": "CAIS"},
        {"gold_table": "fact_cais_customer", "gold_column": "x", "cat_submission_file_type": "OrderEvents"},
        {"gold_table": "fact_option_order_events", "gold_column": "y", "cat_submission_file_type": "CAIS"},
    ]
    errors = v.check_mapping_file_kinds(rows, KIND)
    assert len(errors) == 3
    assert errors[0].startswith("06_cat_field_mapping.csv:3 (fact_equity_allocation_events.price)") and "'Allocations'" in errors[0]
    assert "06_cat_field_mapping.csv:5" in errors[1] and "'CAIS'" in errors[1]      # a CAIS table must be CAIS
    assert "06_cat_field_mapping.csv:6" in errors[2]                                 # and nothing else may be


def test_the_seed_as_it_was_is_reported():
    before = '''
for r in reader:
    file_type = "OptionEvents" if is_options else "OrderEvents"
RULE = {"e": "submission_file_type IN ('OrderEvents','OptionEvents','QuoteEvents','Allocations','CAIS')"}
'''
    errors = v.check_seed_file_kinds(before, KIND)
    assert len(errors) == 2
    assert "['OptionEvents', 'OrderEvents']" in errors[0]
    assert "['Allocations', 'OptionEvents', 'QuoteEvents']" in errors[1]
    assert v.check_seed_file_kinds(v.EVENT_TYPE_SEED.read_text(encoding="utf-8"), KIND) == []


def test_the_generator_as_it_was_is_reported():
    before = '''
FILE_NAME_TEMPLATE = "{submitter_id}_{reporter_crd}_{gen_date}_{group}_{file_no:04d}.json"
SUBMISSION_DEADLINES_BY_FILE_TYPE = {"OrderEvents": "08:00", "OptionEvents": "08:00", "Allocations": "08:00", "CAIS": "08:00"}
'''
    errors = v.check_generator_file_kinds(before, KIND)
    assert len(errors) == 3
    assert "CAT_IM_FILE_KIND" in errors[0]
    assert "['Allocations', 'OptionEvents']" in errors[1]
    assert "FILE_NAME_TEMPLATE has no File Kind" in errors[2]


def test_a_column_comment_that_lists_another_kind_is_reported():
    ddl = {"01_dim_tables.sql": "CREATE TABLE t (\n submission_file_type STRING NOT NULL COMMENT 'OrderEvents | QuoteEvents | Allocations | CAIS',\n"
                                " other STRING COMMENT 'A | B')\n",
           "03.sql": " submission_file_type STRING NOT NULL COMMENT 'OrderEvents | CAIS',\n file_type STRING COMMENT 'free text'\n"}
    errors = v.check_comment_file_kinds(ddl, KIND)
    assert errors == ["01_dim_tables.sql:2 lists the file kinds ['Allocations', 'QuoteEvents'] for submission_file_type, "
                      "which the specification does not have"]


# ---------------------------------------------------------------- the submission generator

def test_every_industry_member_source_has_the_one_file_kind(generator):
    assert generator.CAT_IM_FILE_KIND == KIND
    kinds = {source: generator.source_file_kind(source) for source in generator.SOURCES}
    assert kinds == {"equity_order_events": KIND, "equity_quote_events": KIND, "equity_trade_events": KIND, "equity_fulfillment_events": KIND,
                     "equity_allocation_events": KIND, "multileg_order_events": KIND,
                     # The simple option events have the same File Kind: there is no OptionEvents kind (Table 143).
                     "option_order_events": KIND, "option_trade_events": KIND, "option_fulfillment_events": KIND,
                     "option_allocation_events": KIND, "cais_submission": "CAIS"}
    assert set(generator.VALID_FILE_TYPES) == {KIND, "CAIS"}
    with pytest.raises(generator.SubmissionError):
        generator.source_file_kind("OptionEvents")


def test_a_file_name_follows_table_143(generator):
    day = datetime.date(2017, 1, 1)
    meta = generator.SubmissionMetadata("SUBID", "MYID", day, "equity_allocation_events", group="FileGroup1", file_number=123)
    # The specification's own example is SUBID_MYID_20170101_FileGroup1_OrderEvents_000123.csv.bz2
    assert meta.filename() == "SUBID_MYID_20170101_FileGroup1_OrderEvents_000123.json.bz2"
    assert (meta.file_type, meta.gold_table, meta.deadline_et) == (KIND, "fact_equity_allocation_events", "08:00")
    # The Group is optional.
    assert generator.SubmissionMetadata("SUBID", "MYID", day, "multileg_order_events").filename() == "SUBID_MYID_20170101_OrderEvents_000001.json.bz2"


def test_a_cais_file_keeps_its_name(generator):
    meta = generator.SubmissionMetadata("SUBID", "MYID", datetime.date(2017, 1, 1), "cais_submission", group="0", file_number=7)
    assert (meta.filename(), meta.file_type) == ("SUBID_MYID_20170101_0_0007.json.bz2", "CAIS")


def test_field_mappings_are_chosen_by_table_now_that_the_kind_is_shared(generator):
    mappings = generator.load_field_mappings(v.FIELD_MAPPING)
    for source in ("equity_order_events", "equity_allocation_events", "multileg_order_events"):
        table = generator.source_table(source)
        code = {"equity_order_events": "MENO", "equity_allocation_events": "MEPA", "multileg_order_events": "MLNO"}[source]
        chosen = generator.mappings_for(table, code, mappings)
        assert chosen and {m.gold_table for m in chosen} == {table}, source
        # No CAT field is given by two columns: a row of another table has not been taken.
        fields = [m.cat_json_field for m in chosen]
        assert len(fields) == len(set(fields)), (source, sorted(f for f in set(fields) if fields.count(f) > 1))


def test_an_allocation_is_written_with_the_allocation_tables_columns(generator, tmp_path):
    mappings = generator.load_field_mappings(v.FIELD_MAPPING)
    chosen = generator.mappings_for("fact_equity_allocation_events", "MEPA", mappings)
    import decimal
    values = {"DECIMAL": decimal.Decimal("100.500000000000000000"), "BIGINT": 7, "INT": 7, "DATE": datetime.date(2017, 1, 3),
              "BOOLEAN": True}
    row = {m.gold_column: values.get(m.data_type, "x") for m in chosen}
    row.update(cat_event_code="MEPA", firm_roe_id="20170101_1", cat_reporter_imid="MYID", error_roe_id=None)
    run_at = datetime.datetime(2017, 1, 2, 9, 0, tzinfo=datetime.timezone.utc)
    [meta] = generator.generate_order_event_files({"equity_allocation_events": [row]}, "SUBID", run_at, mappings, tmp_path)
    import bz2
    written = json.loads(bz2.open(meta.path, "rt", encoding="utf-8").read())
    assert meta.filename().startswith("SUBID_MYID_20170102_") and meta.filename().endswith("_OrderEvents_000001.json.bz2")
    assert written["type"] == "MEPA" and written["firmROEID"] == "20170101_1" and "allocationID" in written
    # Numbers and dates are JSON NUMBERs, not text.
    assert (written["price"], written["quantity"], written["tradeDate"]) == (100.5, 100.5, 20170103)


# ---------------------------------------------------------------- number and date fields (check 5)

def test_the_generator_types_every_number_and_date_field_as_the_specification_does(cat_pdf_text, previous_pdf_text):
    source = v.SUBMISSION_GENERATOR.read_text(encoding="utf-8")
    assert v.check_number_fields(cat_pdf_text, v.load_field_mapping(), source, previous_pdf_text) == []
    # validUntilDuration is retired from every table of the pinned version. Without the version before,
    # nothing gives it a type, and that is reported.
    assert any("validUntilDuration" in e for e in v.check_number_fields(cat_pdf_text, v.load_field_mapping(), source))


def test_the_specification_gives_each_typed_field_one_type_and_one_field_two(cat_pdf_text, previous_pdf_text, generator):
    for field, cat_type in generator.CAT_NUMBER_FIELDS.items():
        if field not in generator.CAT_SUPERSEDED_NUMBER_TYPES:
            assert v.number_types_in_spec(cat_pdf_text, field) == {cat_type}, field
    for field in generator.CAT_DATE_FIELDS:
        assert v.number_types_in_spec(cat_pdf_text, field) == {"Date"}, field
    # v4.2.0 retired validUntilDuration from every table, so the pinned version gives it no type. In
    # v4.1.0 r15, Table 134 (MLQR) still showed the type the field had before that version changed it.
    assert v.number_types_in_spec(cat_pdf_text, "validUntilDuration") == set()
    assert v.number_types_in_spec(previous_pdf_text, "validUntilDuration") == {"Numeric (4,6)", "Real Quantity"}
    assert v.number_types_in_spec(cat_pdf_text, "notAField") == set()
    assert list(generator.CAT_SUPERSEDED_NUMBER_TYPES) == ["validUntilDuration"]


def test_the_specification_says_it_changed_valid_until_duration(cat_pdf_text, generator):
    old_type, change = generator.CAT_SUPERSEDED_NUMBER_TYPES["validUntilDuration"]
    flat = " ".join(cat_pdf_text.split())
    assert change in flat and old_type == "Numeric (4,6)"
    # The sentence goes on to name the Data Dictionary, which shows Real Quantity.
    assert change + " and clarified the description on applicable events and in Appendix G: Data Dictionary" in flat


def test_a_superseded_type_is_allowed_only_on_the_specifications_own_word(previous_pdf_text):
    # The field's types are read from v4.1.0 r15: the pinned version has retired it.
    cat_pdf_text = previous_pdf_text
    mapping = [{"gold_table": "fact_equity_quote_events", "cat_json_field": "validUntilDuration", "data_type": "DECIMAL"}]
    base = ('CAT_NUMBER_FIELDS = {"validUntilDuration": "Real Quantity"}\nCAT_DATE_FIELDS = frozenset()\n'
            'CAT_UNSETTLED_NUMBER_FIELDS = {}\n')
    quote = "Changed the validUntilDuration field from Numeric (4, 6) to Real Quantity data type"
    good = base + f'CAT_SUPERSEDED_NUMBER_TYPES = {{"validUntilDuration": ("Numeric (4,6)", "{quote}")}}\n'
    assert v.check_number_fields(cat_pdf_text, mapping, good) == []
    # Without the entry, the two types the PDF shows are an error again.
    assert any("['Numeric (4,6)', 'Real Quantity']" in e for e in v.check_number_fields(cat_pdf_text, mapping, base))
    # Words the specification does not contain do not excuse anything.
    invented = good.replace(quote, "The validUntilDuration field is now a Real Quantity")
    assert any("does not contain them" in e for e in v.check_number_fields(cat_pdf_text, mapping, invented))
    # Nor does an old type that no table shows.
    gone = good.replace('("Numeric (4,6)"', '("Numeric (9,9)"')
    errors = v.check_number_fields(cat_pdf_text, mapping, gone)
    assert any("shows it any more" in e for e in errors)
    # And the superseded type must not be the one the field is given.
    backwards = good.replace('"validUntilDuration": "Real Quantity"', '"validUntilDuration": "Numeric (4,6)"')
    assert v.check_number_fields(cat_pdf_text, mapping, backwards) != []


def test_the_clearing_firm_and_the_correspondent_crd_are_numbers_in_the_mapping_and_the_ddl():
    rows = [r for r in v.load_field_mapping() if r["cat_json_field"] in ("clearingFirm", "correspondentCRD")]
    assert sorted((r["gold_table"], r["cat_json_field"], r["data_type"], r["max_length"]) for r in rows) == [
        ("fact_equity_allocation_events", "correspondentCRD", "BIGINT", ""),
        ("fact_equity_trade_events", "clearingFirm", "BIGINT", ""),
        ("fact_option_allocation_events", "correspondentCRD", "BIGINT", ""),
        ("fact_option_trade_events", "clearingFirm", "BIGINT", ""),
    ]
    import re
    for folder in ("option", "equity"):
        for path in sorted((REPO / "ddl" / folder).glob("*.sql")):
            for line in path.read_text(encoding="utf-8").splitlines():
                found = re.match(r"\s*(clearing_firm|correspondent_crd)\s+([A-Z]+)", line)
                if found:
                    assert found.group(2) == "BIGINT", (path.name, line.strip())


def test_a_wrong_type_a_missing_field_and_a_needless_hold_are_each_reported(cat_pdf_text):
    mapping = [
        {"gold_table": "fact_equity_order_events", "cat_json_field": "price", "data_type": "DECIMAL"},
        {"gold_table": "fact_equity_order_events", "cat_json_field": "minQty", "data_type": "DECIMAL"},
        {"gold_table": "fact_equity_allocation_events", "cat_json_field": "tradeDate", "data_type": "DATE"},
        {"gold_table": "fact_equity_order_events", "cat_json_field": "side", "data_type": "STRING"},
        {"gold_table": "fact_cais_fdid", "cat_json_field": "birthYear", "data_type": "INT"},        # CAIS is not checked here
    ]
    good = 'CAT_NUMBER_FIELDS = {"price": "Price", "minQty": "Whole Quantity"}\nCAT_DATE_FIELDS = frozenset({"tradeDate"})\nCAT_UNSETTLED_NUMBER_FIELDS = {}\n'
    assert v.check_number_fields(cat_pdf_text, mapping, good) == []
    wrong_type = good.replace('"minQty": "Whole Quantity"', '"minQty": "Real Quantity"')
    assert any("minQty" in e and "['Whole Quantity']" in e for e in v.check_number_fields(cat_pdf_text, mapping, wrong_type))
    missing = good.replace('"price": "Price", ', "")
    assert any(e.startswith("price is a DECIMAL") for e in v.check_number_fields(cat_pdf_text, mapping, missing))
    date_as_number = good.replace('frozenset({"tradeDate"})', "frozenset()").replace('"price": "Price"', '"price": "Price", "tradeDate": "Price"')
    assert any("tradeDate is a DATE" in e for e in v.check_number_fields(cat_pdf_text, mapping, date_as_number))
    needless = good.replace("CAT_UNSETTLED_NUMBER_FIELDS = {}", 'CAT_UNSETTLED_NUMBER_FIELDS = {"leavesQty": ("Price", "Real Quantity")}')
    assert any("holds leavesQty back" in e for e in v.check_number_fields(cat_pdf_text, mapping, needless))
    assert "does not define" in v.check_number_fields(cat_pdf_text, mapping, "X = 1")[0]



# ---------------------------------------------------------------- Name/Value attributes and order types (check 6)

def test_the_generator_types_every_name_value_attribute_and_order_type_as_the_specification_does(cat_pdf_text):
    assert v.check_structured_fields(cat_pdf_text, v.SUBMISSION_GENERATOR.read_text(encoding="utf-8")) == []


def test_the_non_boolean_attributes_are_read_from_the_data_dictionary(cat_pdf_text):
    # Appendix G of v4.2.0 r4: timeInForce (PDF p.438) and handlingInstructions (PDF pp.424-425).
    assert v.name_value_types_in_spec(cat_pdf_text, "timeInForce") == {
        "DAY": "Date", "GFD": "Unsigned", "GTD": "Date", "GTT": "Timestamp", "GTX": "Date"}
    handling = v.name_value_types_in_spec(cat_pdf_text, "handlingInstructions")
    assert handling == {"AucResp": "Alphanumeric (40)", "APCL": "Price", "CASH": "Price", "DISP": "Price", "DISQ": "Real Quantity",
                        "DLVF": "Text 16", "DLVT": "Array", "STOP": "Price", "SW": "Price", "SWQ": "Whole Quantity", "TMO": "Timestamp"}
    # APCL's entry runs over a page break; the page heading inside it is not taken for its type.
    assert handling["APCL"] == "Price"
    assert v.name_value_types_in_spec(cat_pdf_text, "notAField") == {}
    assert v.order_types_in_spec(cat_pdf_text) == ["CAB", "LMT", "MKT"]


def test_a_generator_that_differs_from_the_data_dictionary_is_reported(cat_pdf_text):
    source = v.SUBMISSION_GENERATOR.read_text(encoding="utf-8")
    # An attribute the generator would write as a Boolean, though the specification gives it a value.
    without = source.replace('        "GTT": "Timestamp",\n', "")
    assert without != source
    assert any("GTT a value of type Timestamp" in e and "Boolean" in e for e in v.check_structured_fields(cat_pdf_text, without))
    # A wrong type.
    wrong = source.replace('"SWQ": "Whole Quantity"', '"SWQ": "Price"')
    assert any("gives SWQ the type 'Price'" in e and "'Whole Quantity'" in e for e in v.check_structured_fields(cat_pdf_text, wrong))
    # An attribute the specification does not have.
    extra = source.replace('        "TMO": "Timestamp",\n', '        "TMO": "Timestamp",\n        "XYZ": "Price",\n')
    assert any("gives XYZ a value; the specification does not" in e for e in v.check_structured_fields(cat_pdf_text, extra))
    # An order type the specification does not allow.
    more = source.replace('CAT_ORDER_TYPES = ("CAB", "LMT", "MKT")', 'CAT_ORDER_TYPES = ("CAB", "LMT", "MKT", "STP")')
    assert any("allows the order types ['CAB', 'LMT', 'MKT', 'STP']" in e for e in v.check_structured_fields(cat_pdf_text, more))
    # The tables gone.
    gone = source.replace("CAT_NAME_VALUE_FIELDS = {", "OTHER = {")
    assert v.check_structured_fields(cat_pdf_text, gone) == ["07_submission_generator.py no longer defines CAT_NAME_VALUE_FIELDS as a literal"]


def test_error_roe_id_is_typed_as_the_event_tables_type_it(cat_pdf_text, generator):
    assert v.number_types_in_spec(cat_pdf_text, "errorROEID") == {"Unsigned"}
    assert generator.CAT_NUMBER_FIELDS["errorROEID"] == "Unsigned" and generator.CAT_TEXT_NUMBER_FIELDS == {"errorROEID"}
