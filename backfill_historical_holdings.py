"""Rebuild a closed corporate-structure period from filings and unadjusted closes."""

import argparse
import json
import re
from bisect import bisect_right
from datetime import date
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from fetch_data import DATA_DIR, OUTPUT_PATH, PAIRS, parse_existing_data, write_split_outputs
from pipeline.core import downsample_history, write_atomic
from pipeline.share_history import FILING_URL, MAX_DISCLOSURE_AGE_DAYS


def load_unadjusted_closes(ticker):
    if not re.fullmatch(r"\d{6}\.(?:KS|KQ)", ticker):
        raise ValueError(f"Unsupported historical quote ticker: {ticker}")
    symbol = f"A{ticker[:6]}"
    quote_url = f"https://finance.daum.net/quotes/{symbol}"
    query = urlencode({"symbolCode": symbol, "page": 1, "perPage": 10000})
    request = Request(
        f"https://finance.daum.net/api/quote/{symbol}/days?{query}",
        headers={"Referer": quote_url, "User-Agent": "Mozilla/5.0"},
    )
    with urlopen(request, timeout=30) as response:
        data = json.load(response)["data"]
    if not data or any(row["symbolCode"] != symbol for row in data):
        raise ValueError(f"Missing or mismatched historical quotes: {ticker}")
    return {
        date.fromisoformat(row["date"][:10]): row["tradePrice"] for row in data
        if row["accTradeVolume"] > 0 and row["tradePrice"] > 0
    }


def build_history(record, parent, closes):
    """Value positive holdings only, stopping at breaks until a new snapshot."""
    snapshots = record["snapshots"]
    names = record["names"]
    end = date.fromisoformat(record["until"])
    days = [date.fromisoformat(row["date"]) for row in snapshots]
    breaks = sorted(date.fromisoformat(day) for day in record.get("breaks", []))
    if not days or days != sorted(set(days)) or days[-1] > end:
        raise ValueError("Invalid historical snapshot dates")
    for row in snapshots:
        shares = row["shares"]
        if (not FILING_URL.fullmatch(row["source"]) or not shares or shares.keys() - names.keys()
                or any(type(qty) is not int or qty <= 0 for qty in shares.values())
                or type(row["adjustedShares"]) is not int or row["adjustedShares"] <= 0):
            raise ValueError(f"Invalid historical holdings on {row['date']}")

    history = []
    for trading_day, holding_price in sorted(closes[parent].items()):
        if not days[0] <= trading_day <= end:
            continue
        index = bisect_right(days, trading_day) - 1
        observed = days[index]
        if (trading_day - observed).days > MAX_DISCLOSURE_AGE_DAYS or (
                bisect_right(breaks, observed) != bisect_right(breaks, trading_day)):
            continue
        row = snapshots[index]
        if any(trading_day not in closes[ticker] for ticker in row["shares"]):
            continue
        market_cap = holding_price * row["adjustedShares"]
        subsidiaries = []
        total_value = 0
        for ticker, shares in row["shares"].items():
            price = closes[ticker][trading_day]
            value = price * shares
            total_value += value
            subsidiaries.append({
                "name": names[ticker], "price": price, "value": round(value / 1e8, 1),
                "ratio": round(value / market_cap * 100, 2),
            })
        history.append({
            "date": trading_day.isoformat(), "holdingPrice": holding_price, "subsidiaryPrice": 0,
            "holdingValue": round(total_value / 1e8, 1), "marketCap": round(market_cap / 1e8, 1),
            "ratio": round(total_value / market_cap * 100, 2), "subsidiaries": subsidiaries,
            "shareDate": row["date"], "historyBasis": "preChange",
        })
    return history


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pair_id", help="종목 ID (config.json)")
    args = parser.parse_args()
    records = json.loads((DATA_DIR / "historical_holdings.json").read_text(encoding="utf-8"))
    record = records[args.pair_id]
    config = next(pair for pair in PAIRS if pair["id"] == args.pair_id)
    stock_data = parse_existing_data()
    pair = next(pair for pair in stock_data["pairs"] if pair["id"] == args.pair_id)
    current_start = next(row["date"] for row in pair["history"] if row.get("historyBasis") != "preChange")
    if record["until"] >= current_start:
        raise ValueError("Historical basket overlaps the current structure")

    parent = config["holdingTicker"]
    closes = {ticker: load_unadjusted_closes(ticker) for ticker in [parent, *record["names"]]}
    rebuilt = build_history(record, parent, closes)
    if (not rebuilt or (date.fromisoformat(rebuilt[0]["date"]) - date.fromisoformat(record["snapshots"][0]["date"])).days > 7
            or (date.fromisoformat(record["until"]) - date.fromisoformat(rebuilt[-1]["date"])).days > 7):
        raise ValueError("Missing prices at the start or end of the reconstruction")
    old = [row for row in pair["history"] if not rebuilt[0]["date"] <= row["date"] <= record["until"]]
    pair["history"] = downsample_history(sorted([*rebuilt, *old], key=lambda row: row["date"]))
    payload = json.dumps(stock_data, ensure_ascii=False, separators=(",", ":"))
    write_atomic(OUTPUT_PATH, f"const STOCK_DATA = {payload};\n")
    write_split_outputs(stock_data)
    print(f"{pair['name']}: {rebuilt[0]['date']} ~ {rebuilt[-1]['date']} ({len(rebuilt)} 거래일)")


if __name__ == "__main__":
    main()
