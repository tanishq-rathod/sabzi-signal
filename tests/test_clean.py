"""Tests for cleaning raw records into staging rows."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from pipeline.transform.clean import (
    clean_records,
    load_state_mapping,
    normalise_column_name,
)

FIXTURES = Path(__file__).parent / "fixtures"
STATE_MAP = {"Keralam": "Kerala", "Odisha": "Odisha", "Maharashtra": "Maharashtra"}


def records(name: str) -> list[dict]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))["records"]


def row(**changes) -> dict:
    """A real daily-feed record (Tomato) with some fields changed."""
    base = records("daily_page.json")[0]
    return {**base, **changes}


def clean(rows, commodities=("Tomato",), state_map=None):
    return clean_records(rows, "daily_api", "run1", commodities, state_map or STATE_MAP)


def assert_counts_add_up(result):
    c = result.counts
    assert c["input"] == c["out_of_scope"] + c["duplicates"] + c["rejected"] + c["clean"]


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("Min_x0020_Price", "min_price"),
        ("Modal Price", "modal_price"),
        ("Arrival_Date", "arrival_date"),
        (" State ", "state"),
        ("min_price", "min_price"),
    ],
)
def test_normalise_column_name(raw, expected):
    assert normalise_column_name(raw) == expected


def test_real_daily_records_come_through_clean():
    result = clean(records("daily_page.json"))
    assert result.counts["clean"] == 3
    first = result.clean.iloc[0]
    assert isinstance(first["arrival_date"], dt.date)
    assert first["modal_price_per_kg"] == first["modal_price"] / 100
    assert first["source"] == "daily_api"
    assert first["run_id"] == "run1"
    assert_counts_add_up(result)


def test_history_prices_as_text_are_parsed():
    # Old history rows have prices as strings ("2862") and TitleCase column names.
    result = clean_records(records("history_page_old.json"), "history_api", "r", ["Mataki"], {})
    assert result.counts["clean"] == 3
    assert result.clean["modal_price"].tolist() == [2862, 2900, 3211]


def test_history_decimal_price_is_kept():
    result = clean_records(records("history_page_recent.json"), "history_api", "r", ["Tomato"], {})
    assert 1250.51 in result.clean["modal_price"].tolist()


def test_other_commodities_are_out_of_scope_not_rejected():
    rows = [row(commodity="Tomato"), row(commodity="Onion Green"), row(commodity="Sweet Potato")]
    result = clean(rows)
    assert result.counts["out_of_scope"] == 2
    assert result.counts["rejected"] == 0
    assert result.clean["commodity"].tolist() == ["Tomato"]


def test_exact_copies_are_dropped_and_counted():
    result = clean(records("daily_page_repeated_row.json"))
    assert result.counts["duplicates"] == 1
    assert result.counts["clean"] == 2
    assert_counts_add_up(result)


def test_same_key_with_different_prices_rejects_both():
    rows = [
        row(min_price=500, modal_price=1000, max_price=1500),
        row(min_price=500, modal_price=1200, max_price=1500),
    ]
    result = clean(rows)
    assert result.counts["clean"] == 0
    assert result.counts["rejected"] == 2
    assert set(result.rejected["reject_reason"]) == {"different prices for the same key"}


@pytest.mark.parametrize(
    "change, reason",
    [
        ({"modal_price": "NA"}, "price is not a number"),
        ({"min_price": None}, "missing required field"),
        ({"market": "  "}, "missing required field"),
        ({"arrival_date": "2026-12-21"}, "arrival_date is not dd/mm/yyyy"),
        ({"arrival_date": "31/02/2026"}, "arrival_date is not dd/mm/yyyy"),
        ({"max_price": 0}, "price is zero or negative"),
        ({"min_price": 5000, "modal_price": 4000, "max_price": 6000}, "min/modal/max out of order"),
    ],
)
def test_unusable_rows_are_rejected_with_a_reason(change, reason):
    result = clean([row(), row(variety="Other", **change)])
    assert result.counts["clean"] == 1
    assert result.rejected["reject_reason"].tolist() == [reason]
    assert_counts_add_up(result)


def test_text_is_trimmed():
    result = clean([row(market="APMC Nagpur ", state=" Maharashtra")])
    assert result.clean.loc[0, "market"] == "APMC Nagpur"
    assert result.clean.loc[0, "state"] == "Maharashtra"


def test_state_names_are_standardised_and_raw_name_kept():
    result = clean([row(state="Keralam")])
    assert result.clean.loc[0, "state"] == "Kerala"
    assert result.clean.loc[0, "state_raw"] == "Keralam"
    assert result.unmapped_states == []


def test_unknown_state_is_kept_and_reported():
    result = clean([row(state="Atlantis")])
    assert result.clean.loc[0, "state"] == "Atlantis"
    assert result.unmapped_states == ["Atlantis"]


def test_empty_input():
    result = clean([])
    assert result.counts == {
        "input": 0,
        "out_of_scope": 0,
        "duplicates": 0,
        "rejected": 0,
        "clean": 0,
    }


def test_mapping_file_covers_known_messy_names():
    mapping = load_state_mapping()
    assert mapping["Keralam"] == "Kerala"
    assert mapping["Chattisgarh"] == "Chhattisgarh"
    assert mapping["Uttrakhand"] == "Uttarakhand"
    assert mapping["Pondicherry"] == "Puducherry"


def test_two_spellings_of_one_state_are_one_key():
    # Same market and prices, state spelled two ways: one report, not a conflict.
    result = clean(
        [row(state="Keralam"), row(state="Kerala")],
        state_map={"Keralam": "Kerala", "Kerala": "Kerala"},
    )
    assert result.counts["clean"] == 1
    assert result.counts["duplicates"] == 1
    assert result.counts["rejected"] == 0


def test_price_as_text_and_as_number_is_the_same_price():
    prices = {"min_price": 500, "max_price": 1500}
    result = clean([row(modal_price=1000, **prices), row(modal_price="1000", **prices)])
    assert result.counts["clean"] == 1
    assert result.counts["duplicates"] == 1
