"""
Tests for scripts/extract_model.py (the P0 extractor).

The parsing helpers are tested on small SQL snippets that reproduce the shapes
found in this repository's DDL: per-column COMMENT clauses, commas and
parentheses inside comments, `/* ... */` comments (Fabric Warehouse), `--`
comments, DEFAULT and GENERATED clauses, and semicolons inside quoted text.
The last tests run the extractor on the repository itself and check that the
committed files under ontology/extract/ are current and self-consistent.

Run: python3 scripts/test_extract_model.py
"""
import csv
import io
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import extract_model as em  # noqa: E402

REPO = Path(__file__).resolve().parents[1]


def _columns(body):
    return [c for _, item in em.split_top_level(em.blank_comments(body)) for c in [em.parse_column(item)] if c]


def test_column_with_comment_containing_commas_and_parentheses():
    cols = _columns(" party_type STRING NOT NULL COMMENT 'Enum: LEGAL_ENTITY, NATURAL_PERSON (see ref)',\n"
                    " amount DECIMAL(38, 18) COMMENT 'two-tuple (a, b)'")
    assert [c["name"] for c in cols] == ["party_type", "amount"], cols
    assert cols[0]["data_type"] == "STRING" and cols[0]["nullable"] is False, cols[0]
    assert cols[0]["comment"] == "Enum: LEGAL_ENTITY, NATURAL_PERSON (see ref)", cols[0]
    assert cols[1]["data_type"] == "DECIMAL(38, 18)" and cols[1]["nullable"] is True, cols[1]


def test_block_comments_do_not_create_columns():
    # The Fabric Warehouse dialect describes columns in /* ... */ comments.
    cols = _columns(" party_id NVARCHAR(MAX) NOT NULL /* UUID v4, primary key */,\n"
                    " status NVARCHAR(MAX) /* ACTIVE, INACTIVE, DECEASED */")
    assert [c["name"] for c in cols] == ["party_id", "status"], cols
    assert cols[0]["data_type"] == "NVARCHAR(MAX)", cols[0]


def test_line_comments_do_not_create_columns():
    cols = _columns(" leg_count INT NOT NULL, -- legs[] array (row 32.n.X), see spec\n"
                    " -- a whole-line comment, with a comma\n"
                    " leg_side STRING")
    assert [c["name"] for c in cols] == ["leg_count", "leg_side"], cols


def test_comment_markers_inside_a_string_are_kept():
    cols = _columns(" note STRING COMMENT 'uses -- and /* inside the text */, still one column'")
    assert len(cols) == 1 and "/* inside the text */" in cols[0]["comment"], cols


def test_default_generated_and_escaped_quote():
    cols = _columns(" end_date DATE NOT NULL DEFAULT DATE'9999-12-31' COMMENT 'SCD2 end date',\n"
                    " _created_at TIMESTAMP GENERATED ALWAYS AS (current_timestamp) COMMENT 'it''s audit'")
    assert cols[0]["default"] == "DATE'9999-12-31'" and cols[0]["nullable"] is False, cols[0]
    assert cols[1]["generated"] is True and cols[1]["data_type"] == "TIMESTAMP", cols[1]
    assert cols[1]["comment"] == "it's audit", cols[1]


def test_constraint_rows_are_not_columns():
    cols = _columns(" a INT,\n CONSTRAINT chk_a CHECK (a >= 2),\n PRIMARY KEY (a),\n"
                    " FOREIGN KEY (a) REFERENCES t(a)")
    assert [c["name"] for c in cols] == ["a"], cols


def test_nested_types_stay_one_column():
    cols = _columns(" legs ARRAY<STRUCT<side: STRING, qty: DECIMAL(18,4)>>,\n tags MAP<STRING, STRING>")
    assert [c["name"] for c in cols] == ["legs", "tags"], cols
    assert cols[0]["data_type"].startswith("ARRAY<STRUCT<"), cols[0]


def test_a_check_described_in_a_comment_is_not_a_constraint():
    described = (" risk_framework STRING NOT NULL COMMENT 'Framework. CHECK (risk_framework IN (''FRTB'', ''CRR''))',\n"
                 " leg_side STRING, -- CHECK (leg_side IN ('X', 'Y')) mentioned in a line comment\n"
                 " CONSTRAINT chk_side CHECK (leg_side IN ('BUY', 'SELL'))")
    cleaned = em.blank_check_text_in_literals(em.blank_comments(described))
    assert len(cleaned) == len(described), "offsets must be kept"
    assert em.extract_check_constraints(cleaned) == [("leg_side", ["BUY", "SELL"])], em.extract_check_constraints(cleaned)


def test_find_unquoted_skips_semicolons_in_text():
    text = "COMMENT 'first; second' TBLPROPERTIES ('k' = 'v');"
    assert em.find_unquoted(text, ";") == len(text) - 1


def test_foreign_key_and_primary_key_patterns():
    assert em._FK_IN_COMMENT.findall("FK to party.party_id - PK of 1:1 subtype") == [("party", "party_id")]
    assert em._FK_IN_COMMENT.findall("FK to ref_country") == [("ref_country", "")]
    assert em._PK_IN_COMMENT.search("UUID v4 - Primary key") and em._PK_IN_COMMENT.search("PK of 1:1 subtype")
    assert not em._PK_IN_COMMENT.search("Pickup location"), "PK must match as a whole word"


def test_inline_comments_and_declared_foreign_keys_are_kept():
    rendered, summary = em.render()
    load = lambda name: list(csv.DictReader(io.StringIO(rendered[name])))  # noqa: E731
    said = {(a["source_table"], a["attribute"]): a["inline_comment"] for a in load("hub_concept_attributes.csv")}
    # The `--` comment that follows a hub column is kept: it is where two hubs state their key.
    assert said[("hub_multileg_leg", "multileg_leg_hk")] == "SHA-256(multileg_order_hk || leg_seq)"
    assert said[("hub_cais_customer", "cais_customer_bk_recordid")] == "customerRecordID, unique per CAT Reporter CRD"
    assert said[("hub_cais_customer", "cais_customer_bk_catreportercrd")] == ""
    # A foreign key one hub declares to another is a reference. A satellite's key to its own hub is not.
    references = load("hub_concept_references.csv")
    assert [(r["concept"], r["column"], r["target_concept"], r["nullable"]) for r in references] == \
        [("multileg_leg", "multileg_order_hk", "multileg_order", "no")]
    assert summary["scope"]["hub_concept_references"] == len(references)


def test_core_hubs_and_declared_names_are_extracted():
    rendered, summary = em.render()
    load = lambda name: list(csv.DictReader(io.StringIO(rendered[name])))  # noqa: E731
    hubs = {h["hub"]: h for h in load("core_hubs.csv")}
    assert summary["scope"]["core_hubs"] == len(hubs) and len(hubs) >= 20
    assert (hubs["hub_instrument"]["hash_key"], hubs["hub_instrument"]["business_key_columns"]) == \
        ("instrument_hk", "instrument_bk")
    assert hubs["hub_instrument"]["entity_of_the_same_name"] == "instrument" and "ISIN" in hubs["hub_instrument"]["business_key_comment"]
    assert all(h["hash_key"].endswith("_hk") and len(h["business_key_columns"].split()) == 1 for h in hubs.values())
    # The name as the DDL writes it is kept beside the lower-case name the rest of the extract uses.
    attributes = load("hub_concept_attributes.csv")
    mixed = {a["attribute"]: a["declared_name"] for a in attributes if a["attribute"] != a["declared_name"]}
    # Twelve since 2026-12-26: hub_option_order gained option_order_bk_optionID, the optionID of its Order Key.
    assert len(mixed) == 12 and mixed["cais_customer_bk_recordid"] == "cais_customer_bk_recordID"
    assert mixed["option_order_bk_optionid"] == "option_order_bk_optionID"
    assert all(a["declared_name"].lower() == a["attribute"] for a in attributes)


def test_inline_comment_reads_only_a_real_comment():
    line = " leg_seq INT NOT NULL COMMENT 'a -- b', -- 1..N within the parent order\n next_col STRING -- other"
    assert em.inline_comment(line, 0) == "1..N within the parent order"
    assert em.inline_comment(" status STRING COMMENT 'ACTIVE -- or not',\n", 0) == ""
    # A commented-out constraint is not a declared foreign key.
    assert em._FK_DECLARED.findall(em.blank_comments(
        "-- CONSTRAINT fk_a FOREIGN KEY (a_hk) REFERENCES silver.hub_a (a_hk)\n"
        "CONSTRAINT fk_b FOREIGN KEY (b_hk)\n REFERENCES silver.hub_b (b_hk)")) == [("fk_b", "b_hk", "hub_b", "b_hk")]


def test_structure_classification():
    assert em.structure_of("party", "ddl/CAT_PreTrade_DDL_DeltaLake.sql") == ("entity", "transactional")
    assert em.structure_of("ref_mic", "ddl/expanded-model/13_reference_tables_delta.sql") == \
        ("reference_entity", "transactional")
    assert em.structure_of("ref_mic", "ddl/dv2/dv2_reference.sql") == ("reference", "silver_dv2")
    assert em.structure_of("hub_party", "ddl/dv2/dv2_hubs.sql") == ("hub", "silver_dv2")
    assert em.structure_of("fact_cat_customer_records", "ddl/gold/02_fact_tables.sql") == ("fact", "gold")
    assert em.dialect_of("ddl/cais/04_cais_fabric_warehouse.sql") == "fabric_warehouse"
    assert em.dialect_of("ddl/expanded-model-hive/01_party_model_hive.sql") == "hive"
    assert em.dialect_of("ddl/dv2/dv2_hubs.sql") == "delta"


def test_committed_extract_is_current():
    rendered, _ = em.render()
    for name, content in rendered.items():
        path = REPO / "ontology" / "extract" / name
        assert path.exists(), f"{name} is missing; run python3 scripts/extract_model.py"
        assert path.read_text(encoding="utf-8") == content, f"{name} is stale; run python3 scripts/extract_model.py"


def test_extract_is_self_consistent():
    rendered, summary = em.render()
    load = lambda name: list(csv.DictReader(io.StringIO(rendered[name])))  # noqa: E731
    entities, attributes = load("entities.csv"), load("attributes.csv")
    names = [e["entity"] for e in entities]
    assert len(names) == len(set(names)) == summary["entities"]["in_canonical_delta_ddl"], len(names)
    # every attribute belongs to an entity, and the per-entity counts add up
    assert {a["entity"] for a in attributes} == set(names)
    assert sum(int(e["column_count"]) for e in entities) == len(attributes) == summary["attributes"]["total"]
    assert all(a["attribute"] and a["data_type"] for a in attributes)
    # ordinals are 1..n within each entity
    for e in entities:
        ordinals = [int(a["ordinal"]) for a in attributes if a["entity"] == e["entity"]]
        assert ordinals == list(range(1, int(e["column_count"]) + 1)), e["entity"]
    # a relationship row marked as resolving must point at real attributes
    columns = {(a["entity"], a["attribute"]) for a in attributes}
    for r in load("relationships.csv"):
        if r["source_resolves"] == "yes":
            assert (r["source_entity"], r["source_attribute"]) in columns, r
        if r["target_resolves"] == "yes" and r["target_attribute"]:
            assert (r["target_entity"], r["target_attribute"]) in columns, r


def test_scope_is_entities_plus_hub_only_concepts():
    rendered, summary = em.render()
    load = lambda name: list(csv.DictReader(io.StringIO(rendered[name])))  # noqa: E731
    scope, entities = load("scope.csv"), load("entities.csv")
    concepts = [r["concept"] for r in scope]
    assert len(concepts) == len(set(concepts)) == summary["scope"]["concepts"], len(concepts)
    assert [r["concept"] for r in scope if r["kind"] == "transactional_entity"] == [e["entity"] for e in entities]
    hub_concepts = [r for r in scope if r["kind"] == "hub_concept"]
    assert len(scope) == len(entities) + len(hub_concepts)
    # a hub concept is in scope only because no transactional entity carries it
    assert summary["scope"]["concept_names_that_are_also_entities"] == []
    assert summary["scope"]["satellites_without_a_parent"] == []
    attributes = load("hub_concept_attributes.csv")
    for r in hub_concepts:
        own = [a for a in attributes if a["concept"] == r["concept"]]
        assert r["source_table"] == "hub_" + r["concept"] and own, r
        assert int(r["attribute_count"]) == sum(a["technical"] == "no" for a in own), r
        assert {a["structure"] for a in own} <= {"hub", "satellite"}, r


def test_link_references_and_attributes_are_extracted():
    rendered, summary = em.render()
    load = lambda name: list(csv.DictReader(io.StringIO(rendered[name])))  # noqa: E731
    references, attributes = load("hub_link_references.csv"), load("hub_link_attributes.csv")
    by_link = {}
    for r in references:
        by_link.setdefault(r["link"], []).append((r["column"], r["references_hub"], r["target_concept"]))
    # Both ends of a self-referencing link are kept, each under its own column.
    assert by_link["link_option_child_order"] == [("parent_option_order_hk", "hub_option_order", "option_order"),
                                                  ("child_option_order_hk", "hub_option_order", "option_order")]
    # A core hub resolves to the transactional entity of the same name.
    assert ("venue_hk", "hub_venue", "venue") in by_link["link_multileg_event"]
    assert all(r["target_kind"] in ("hub_concept", "transactional_entity", "none") for r in references)
    assert summary["scope"]["link_references"] == len(references)
    own = {(a["link"], a["attribute"]) for a in attributes if a["technical"] == "no"}
    assert ("link_cais_fdid_customer", "customer_role") in own
    assert ("link_cais_fdid_customer", "cais_fdid_hk") not in own, "hash keys are technical"
    # A satellite hung on a link contributes its columns to that link.
    assert any(a["structure"] == "satellite" and a["link"] == "link_option_event" for a in attributes)


def test_a_link_names_the_hub_with_the_longest_matching_key():
    # multileg_order_hk must be read as hub_multileg_order, never as hub_order.
    rendered, _ = em.render()
    links = {r["link"]: r["references_hubs"].split()
             for r in csv.DictReader(io.StringIO(rendered["hub_concept_links.csv"]))}
    assert links["link_multileg_child_order"] == ["hub_multileg_order"], links["link_multileg_child_order"]
    assert "hub_order" not in links["link_multileg_event"], links["link_multileg_event"]
    assert links["link_multileg_order_leg"] == ["hub_instrument", "hub_multileg_leg", "hub_multileg_order"]
    assert "hub_instrument" not in links["link_option_event"], links["link_option_event"]
    assert "hub_party" in links["link_option_event"], "role-prefixed keys (sender_party_hk) name their hub"


def test_standing_rules_hold_in_the_extract():
    _, summary = em.render()
    # CAT event codes are case-sensitive and come from the pinned primary source.
    events = summary["primary_sources"]["cat_event_types"]
    assert events["codes_not_upper_case"] == [], events["codes_not_upper_case"]
    assert events["rows"] == events["distinct_codes"] == events["active"] + events["retired"], events
    assert events["active"] == events["pinned_expected_count"], events
    # Position is Gold-layer only: never a Silver (Data Vault) structure.
    silver_position = [t for t in summary["data_vault"]["tables_named_position_in_silver_or_gold"]
                       if t.startswith(("hub_", "link_", "sat_", "pit_", "bridge_"))]
    assert silver_position == [], silver_position


if __name__ == "__main__":
    tests = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    failed = 0
    for t in tests:
        try:
            t()
            print(f"  PASS  {t.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"  FAIL  {t.__name__}: {e}")
    print()
    print(f"{len(tests) - failed}/{len(tests)} tests passed")
    sys.exit(1 if failed else 0)


def test_the_option_event_hubs_are_listed_as_the_equity_hubs_are_and_are_not_concepts():
    rendered, summary = em.render()
    outside = summary["data_vault"]["hubs_outside_the_core_files"]
    new = ["hub_option_allocation", "hub_option_fulfillment", "hub_option_trade"]
    equity = ["hub_equity_allocation", "hub_equity_fulfillment", "hub_equity_order", "hub_equity_quote", "hub_equity_trade"]
    assert set(new) <= set(outside) and set(equity) <= set(outside)
    # Neither the equity hubs nor the option event hubs are concepts: they are the keys of event families.
    concepts = set(summary["scope"]["hub_concepts"])
    assert not concepts & {h[len("hub_"):] for h in new + equity}
    scope = list(csv.DictReader(io.StringIO(rendered["scope.csv"])))
    assert not [r for r in scope if r["source_table"] in new + equity]
    # hub_option_order was a concept before the event model, and still is, with the optionID of its key.
    assert "option_order" in concepts
    attributes = [a["attribute"] for a in csv.DictReader(io.StringIO(rendered["hub_concept_attributes.csv"])) if a["source_table"] == "hub_option_order"]
    assert "option_order_bk_optionid" in attributes
    # The tables of the option event model are in the table list, in all four dialects.
    tables = list(csv.DictReader(io.StringIO(rendered["tables.csv"])))
    for name in new + ["link_option_order_event", "sat_option_order_event_state", "sat_option_trade_side"]:
        assert len([t for t in tables if t["table"] == name]) == 4, name
