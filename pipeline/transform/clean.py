"""Turn raw API records into clean rows for the staging table.

Takes a plain list of records (as the API returned them), so it can be tested
without a database. Every input row ends up in exactly one place:

    input = out_of_scope + duplicates + rejected + clean

which is what the reconciliation check relies on later.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from pipeline import config

TEXT_COLUMNS = ["state", "district", "market", "commodity", "variety", "grade"]
PRICE_COLUMNS = ["min_price", "max_price", "modal_price"]
NATURAL_KEY = ["arrival_date", *TEXT_COLUMNS]


@dataclass
class CleanResult:
    clean: pd.DataFrame  # rows ready for staging
    rejected: pd.DataFrame  # rows that couldn't be used, with a reject_reason column
    counts: dict[str, int]
    unmapped_states: list[str]  # state names missing from mappings/states.csv


def normalise_column_name(name: str) -> str:
    """'Min_x0020_Price', 'Min Price', 'Min_Price' -> 'min_price'.

    '_x0020_' is how the publisher encodes a space in field names.
    """
    name = name.replace("_x0020_", "_").strip().lower()
    return re.sub(r"[^a-z0-9]+", "_", name).strip("_")


def load_state_mapping(path: Path = config.STATE_MAPPING_FILE) -> dict[str, str]:
    """Raw state spelling -> the name we use, e.g. 'Keralam' -> 'Kerala'."""
    with path.open(encoding="utf-8", newline="") as f:
        return {row["raw_name"]: row["standard_name"] for row in csv.DictReader(f)}


def clean_records(
    records: list[dict],
    source: str,
    run_id: str,
    commodities: Iterable[str] = config.COMMODITIES,
    state_map: dict[str, str] | None = None,
) -> CleanResult:
    """Clean one run's records. `source` is 'daily_api' or 'history_api'."""
    state_map = load_state_mapping() if state_map is None else state_map
    df = pd.DataFrame(records).rename(columns=normalise_column_name)
    counts = {"input": len(df)}
    for col in NATURAL_KEY + PRICE_COLUMNS:
        if col not in df.columns:
            df[col] = None
    for col in TEXT_COLUMNS + ["arrival_date"]:
        # Some market names come with trailing spaces ("APMC Nagpur ").
        df[col] = df[col].astype("string").str.strip()
    # Map state spellings first, so "Kerala" and "Keralam" are the same key below.
    df["state_raw"] = df["state"]
    df["state"] = df["state"].map(lambda s: state_map.get(s, s), na_action="ignore")

    # The API's commodity filter matches words, so "Onion Green" arrives with Onion.
    in_scope = df["commodity"].isin(list(commodities))
    counts["out_of_scope"] = int((~in_scope).sum())
    df = df[in_scope]

    reasons = pd.Series("", index=df.index, dtype="string")

    def reject(mask: pd.Series, reason: str) -> None:
        # Keep the first reason found for a row.
        reasons[mask & (reasons == "")] = reason

    missing = df[NATURAL_KEY + PRICE_COLUMNS].isna().any(axis=1) | (df[TEXT_COLUMNS] == "").any(
        axis=1
    )
    reject(missing, "missing required field")
    dates = pd.to_datetime(df["arrival_date"], format="%d/%m/%Y", errors="coerce")
    reject(dates.isna(), "arrival_date is not dd/mm/yyyy")
    # Prices arrive as int, float or text ("2862") depending on the source and year.
    prices = df[PRICE_COLUMNS].apply(pd.to_numeric, errors="coerce")
    reject(prices.isna().any(axis=1), "price is not a number")
    # Real rows sometimes have a 0 price or min > modal (about 2 a day in the history
    # data): reject those rows rather than let them block the whole day.
    reject((prices <= 0).any(axis=1), "price is zero or negative")
    in_order = (prices.min_price <= prices.modal_price) & (prices.modal_price <= prices.max_price)
    reject(~in_order, "min/modal/max out of order")

    # Same key and same prices: copies of one report (the API sends some twice).
    # Compared after parsing, so "2862" and 2862 count as the same price.
    usable = reasons == ""
    keyed = df[NATURAL_KEY].assign(**{c: prices[c] for c in PRICE_COLUMNS})
    copies = keyed[usable].duplicated(keep="first").reindex(df.index, fill_value=False)
    counts["duplicates"] = int(copies.sum())
    df, dates, prices, reasons = df[~copies], dates[~copies], prices[~copies], reasons[~copies]

    # Same key but different prices: we can't tell which is right, so neither is used.
    usable = reasons == ""
    conflict = df[usable].duplicated(NATURAL_KEY, keep=False)
    reject(conflict.reindex(df.index, fill_value=False), "different prices for the same key")

    good = reasons == ""
    rejected = df[~good].astype("string").assign(reject_reason=reasons[~good])
    counts["rejected"] = len(rejected)

    kept = df[good]
    clean = pd.DataFrame(
        {
            "source": source,
            "run_id": run_id,
            "arrival_date": dates[good].dt.date,
            "state": kept["state"],
            "state_raw": kept["state_raw"],
            "district": kept["district"],
            "market": kept["market"],
            "commodity": kept["commodity"],
            "variety": kept["variety"],
            "grade": kept["grade"],
            "min_price": prices.loc[good, "min_price"],
            "max_price": prices.loc[good, "max_price"],
            "modal_price": prices.loc[good, "modal_price"],
            "modal_price_per_kg": prices.loc[good, "modal_price"] / 100,  # Rs per quintal -> kg
        },
        index=kept.index,
    ).reset_index(drop=True)
    counts["clean"] = len(clean)

    unmapped = sorted(set(clean["state_raw"]) - set(state_map))
    return CleanResult(clean, rejected.reset_index(drop=True), counts, unmapped)
