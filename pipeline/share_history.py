"""Match disclosed holdings and share counts to trading dates."""

import hashlib
import json
import math
import re
from datetime import date

import pandas as pd

FILING_URL = re.compile(
    r"https://(?:dart\.fss\.or\.kr/dsaf001/main\.do\?rcpNo=\d{14}"
    r"|kind\.krx\.co\.kr/external/[\d/]+\.htm)"
)
MAX_DISCLOSURE_AGE_DAYS = 190


def align_share_history(rows, dates):
    aligned = rows.reindex(dates, method="ffill")
    return aligned[(dates - aligned["observedAt"]).dt.days <= MAX_DISCLOSURE_AGE_DAYS]


def _statement_date(value):
    if date.fromisoformat(value).isoformat() != value:
        raise ValueError(f"invalid share history date: {value}")
    return value


def load_share_histories(path, pairs, disclosures_path=None):
    """Load complete baskets. Historical quantities must match the configured securities."""
    source = json.loads(path.read_text(encoding="utf-8"))
    collected = {}
    if disclosures_path and disclosures_path.exists():
        collected = json.loads(disclosures_path.read_text(encoding="utf-8")).get("pairs", {})
    for pair in pairs:
        pid = pair["id"]
        automatic = collected.get(pid, {})
        tickers = {sub["ticker"] for sub in pair["subsidiaries"]}
        ambiguous = set(automatic.get("unverifiedBasisDates", []))
        snapshots = {
            row["date"]: row for row in automatic.get("snapshots", [])
            if row["shares"].keys() == tickers and row["date"] not in ambiguous
        }
        if not snapshots:
            continue
        reviewed = source.get(pid, {})
        snapshots.update((row["date"], row) for row in reviewed.get("snapshots", []))
        splits = {ticker: dict(events) for ticker, events in automatic.get("splits", {}).items() if ticker in tickers}
        for ticker, events in reviewed.get("splits", {}).items():
            splits.setdefault(ticker, {}).update(events)
        source[pid] = {
            "snapshots": [snapshots[day] for day in sorted(snapshots)], "splits": splits,
            "parentSplits": {**automatic.get("parentSplits", {}), **reviewed.get("parentSplits", {})},
        }
        if reviewed.get("estimateFrom"):
            source[pid]["estimateFrom"] = reviewed["estimateFrom"]
    ticker_sets = {
        pair["id"]: {sub["ticker"] for sub in pair["subsidiaries"]} for pair in pairs
    }
    histories = {}
    for pair_id, record in source.items():
        if pair_id not in ticker_sets:  # Keep source data if the pair is removed in admin.
            continue
        tickers = ticker_sets[pair_id]
        split_factors = record.get("splits", {})
        if split_factors.keys() - tickers:
            raise ValueError(f"{pair_id}: split ticker is missing from config")
        parent_splits = record.get("parentSplits", {})
        for splits in [*split_factors.values(), parent_splits]:
            for day, factor in splits.items():
                _statement_date(day)
                if not math.isfinite(factor) or factor <= 0:
                    raise ValueError(f"{pair_id}: invalid split factor on {day}")

        snapshots = record["snapshots"]
        if not snapshots:
            raise ValueError(f"{pair_id}: empty share history")
        days = []
        rows = []
        for snapshot in snapshots:
            day = _statement_date(snapshot["date"])
            shares = snapshot["shares"]
            treasury_adjusted = snapshot["adjustedShares"]
            if (
                (days and day <= days[-1])
                or not FILING_URL.fullmatch(snapshot["source"])
                or shares.keys() != tickers
                or any(type(qty) is not int or qty < 0 for qty in shares.values())
                or type(treasury_adjusted) is not int
                or treasury_adjusted <= 0
            ):
                raise ValueError(f"{pair_id}: invalid or incomplete share history on {day}")
            days.append(day)
            # Historical closes are split-adjusted. Convert the reported raw shares
            # with only the splits that followed each balance-sheet date.
            normalized = {
                ticker: qty * math.prod(
                    factor for split_day, factor in split_factors.get(ticker, {}).items()
                    if day < split_day
                )
                for ticker, qty in shares.items()
            }
            normalized_parent = treasury_adjusted * math.prod(
                factor for split_day, factor in parent_splits.items() if day < split_day
            )
            rows.append({"adjustedShares": normalized_parent, "observedAt": pd.Timestamp(day), **normalized})

        revision = hashlib.sha256(json.dumps([MAX_DISCLOSURE_AGE_DAYS, record], sort_keys=True).encode()).hexdigest()
        histories[pair_id] = (
            pd.DataFrame(rows, index=pd.to_datetime(days)),
            {"from": days[0], "asOf": days[-1], "source": snapshots[-1]["source"], "revision": revision,
             "maxAgeDays": MAX_DISCLOSURE_AGE_DAYS},
        )
        if record.get("estimateFrom"):
            histories[pair_id][1]["estimateFrom"] = _statement_date(record["estimateFrom"])
    return histories
