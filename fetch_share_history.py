#!/usr/bin/env python3
"""Collect same-date holdings from periodic disclosures for every configured parent."""

import argparse
import hashlib
import json
import math
import os
import re
from calendar import monthrange
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import yfinance as yf
from fin_commons.jsonio import atomic_write_text
from fin_commons.timeutil import KST

from fetch_data import alternate_korean_ticker
from fetch_fundamentals import CONFIG_PATH, OVERRIDES_PATH, ROOT, load_corp_codes, request_bytes, request_json
from pipeline.dart_investments import DART_URL, read_original_share_inputs
from pipeline.dart_original_archive import read_archive_inputs
from pipeline.fundamentals import DART_MIN_YEAR, apply_overrides, match_investment_rows, to_amount

OUTPUT_PATH = ROOT / "data" / "disclosed_holdings.json"
PERIOD_CODES = {3: "11013", 6: "11012", 9: "11014", 12: "11011"}
FILING_TITLE = re.compile(r"(?:사업|반기|분기)보고서\s*\((\d{4})\.(\d{2})\)")
ALLOWED_LISTINGS = {"상장", "유가증권시장", "코스닥시장", "코넥스시장", "해외상장", "상장법인"}


def dart_rows(endpoint, params, key):
    result = request_json(endpoint, params, key)
    status = result.get("status")
    if status not in {"000", "013"}:
        raise RuntimeError(f"OpenDART {endpoint}: {status} {result.get('message')}")
    return result


def periodic_filings(corp_code, since, today, key):
    params = {
        "corp_code": corp_code, "bgn_de": f"{since}0101", "end_de": today.strftime("%Y%m%d"),
        "last_reprt_at": "Y", "pblntf_ty": "A", "page_count": "100",
    }
    chosen = {}
    page = 1
    while True:
        result = dart_rows("list", {**params, "page_no": page}, key)
        for row in (result.get("list") or []):
            match = FILING_TITLE.search(row.get("report_nm", ""))
            if not match:
                continue
            year, month = map(int, match.groups())
            receipt = row.get("rcept_no", "")
            if month not in PERIOD_CODES or year < since or not re.fullmatch(r"\d{14}", receipt):
                continue
            day = f"{year}-{month:02}-{monthrange(year, month)[1]:02}"
            if day <= today.isoformat():
                chosen[day] = max(chosen.get(day, ""), receipt)
        if page >= int(result.get("total_page") or 0):
            return chosen
        page += 1


def integer_quantity(value):
    amount = to_amount(value)
    if amount is not None and math.isfinite(amount) and amount >= 0 and amount.is_integer():
        return int(amount)
    return None


def common_shares(rows, day, receipt):
    # Use the common-share class used to calculate the parent market cap.
    common = [
        row for row in rows
        if row.get("stlm_dt") == day and row.get("rcept_no") == receipt
        and re.sub(r"\s", "", row.get("se", "")) in {"보통주", "보통주식"}
    ]
    if len(common) != 1:
        return None
    row = common[0]
    issued = integer_quantity(row.get("istc_totqy"))
    treasury = integer_quantity(row.get("tesstk_co"))
    circulating = integer_quantity(row.get("distb_stock_co"))
    if issued and circulating and (treasury == issued - circulating or
                                    (treasury is None and issued == circulating)):
        return circulating
    return None


def direct_positions(pair, rows, codes):
    quantities = {}
    used = set()
    for sub in pair["subsidiaries"]:
        if sub.get("skipQtyCheck"):
            continue  # A carrying-value alias can point to a different, indirect holding.
        if sub.get("dartPositionSource") == "shareholder":
            continue  # The parent's investment row combines multiple share classes.
        ticker = sub["ticker"]
        dart_name = codes.get(ticker.split(".")[0], {}).get("corpName")
        matched = match_investment_rows(sub, rows, dart_name)
        names = matched["matchedNames"]
        if matched["how"] != "name" or len(names) != 1 or names[0] in used:
            continue
        hits = [row for row in rows if row["inv_prm"] == names[0]]
        if len(hits) != 1 or hits[0].get("share_unit") != "주":
            continue
        if not sub.get("dartInvestmentShareClass") and re.search(r"우선주|전환주|\bclass\s+b\b", names[0], re.I):
            continue
        if re.sub(r"\s", "", hits[0].get("listing", "")) not in ALLOWED_LISTINGS:
            continue
        qty = integer_quantity(hits[0].get("trmend_blce_qy"))
        if qty is None:
            continue
        quantities[ticker] = qty
        used.add(names[0])
    return quantities


def ownership_name(value):
    legal = r"주식회사|㈜|\(주\)|유한회사|\(유\)"
    return re.sub(r"\s", "", re.sub(legal, "", value or "")).casefold()


def shareholder_position(rows, day, names, share_class):
    matches = [row for row in rows if row.get("stlm_dt") == day
               and ownership_name(row.get("nm")) in names
               and re.sub(r"\s", "", row.get("stock_knd", "")) in share_class]
    if len(matches) != 1:
        return None
    row = matches[0]
    qty = integer_quantity(row.get("trmend_posesn_stock_co"))
    receipt = row.get("rcept_no", "")
    if qty is not None and re.fullmatch(r"\d{14}", receipt):
        return qty, receipt
    return None


def filing_url(receipt):
    return f"{DART_URL}/dsaf001/main.do?rcpNo={receipt}"


def fetch_snapshot(pair, day, receipt, key, corp_code, codes):
    params = {"bsns_year": day[:4], "reprt_code": PERIOD_CODES[int(day[5:7])]}
    denominator = None
    unavailable = None
    if key:
        data = dart_rows("stockTotqySttus", {**params, "corp_code": corp_code}, key)
        denominator = common_shares(data.get("list") or [], day, receipt)
    try:
        rows, original_denominator = read_original_share_inputs(receipt, day, include_denominator=not denominator)
    except (OSError, UnicodeError) as exc:
        unavailable = exc
        if key:
            rows, original_denominator = read_archive_inputs(
                request_bytes("document.xml", {"rcept_no": receipt}, key), receipt, day,
            )
        else:
            raise
    denominator = denominator or original_denominator
    if not denominator:
        if unavailable and not rows:
            raise unavailable
        return None
    shares = direct_positions(pair, rows, codes)
    sources = {ticker: filing_url(receipt) for ticker in shares}
    if key:
        parent_name = codes.get(pair["holdingTicker"].split(".")[0], {}).get("corpName")
        names = {ownership_name(value) for value in (parent_name, pair["holdingName"]) if value}
        for sub in pair["subsidiaries"]:
            ticker = sub["ticker"]
            code = codes.get(ticker.split(".")[0], {}).get("corpCode")
            if ticker in shares or not code or sub.get("skipQtyCheck"):
                continue
            share_class = sub.get("dartInvestmentShareClass")
            kinds = {share_class} if share_class else {"보통주", "보통주식"}
            data = dart_rows("hyslrSttus", {**params, "corp_code": code}, key)
            position = shareholder_position(data.get("list") or [], day, names, kinds)
            if position is not None:
                shares[ticker], sub_receipt = position
                sources[ticker] = filing_url(sub_receipt)
    if shares.keys() != {sub["ticker"] for sub in pair["subsidiaries"]}:
        if unavailable:
            raise unavailable
        return None
    return {
        "date": day, "shares": shares, "adjustedShares": denominator,
        "source": filing_url(receipt), "positionSources": sources,
    }


def download_split_events(tickers, start):
    """The action series and the historical price workflow use the same Yahoo price basis."""
    events = {}
    gaps = {}
    tickers = sorted(tickers)
    for offset in range(0, len(tickers), 20):
        frame = yf.download(tickers[offset:offset + 20], start=start, actions=True,
                            auto_adjust=True, progress=False)
        if frame.empty or any(field not in frame for field in ("Close", "Stock Splits", "Volume")):
            continue
        closes, splits, volume = frame["Close"], frame["Stock Splits"], frame["Volume"]
        for ticker in closes.columns.intersection(splits.columns).intersection(volume.columns):
            if not closes[ticker].notna().any() or not splits[ticker].notna().any():
                continue
            events[ticker] = {
                day.strftime("%Y-%m-%d"): float(factor)
                for day, factor in splits[ticker].dropna().items() if math.isfinite(factor) and factor > 0
            }
            traded = volume.index[volume[ticker].gt(0)].strftime("%Y-%m-%d")
            gaps[ticker] = [
                [max((day for day in traded if day < split_date), default=start), split_date]
                for split_date in events[ticker]
            ]
    return events, gaps


def price_split_events(tickers, start):
    events, gaps = download_split_events(tickers, start)
    alternatives = {ticker: other for ticker in sorted(tickers - events.keys())
                    if (other := alternate_korean_ticker(ticker))}
    if alternatives:
        alternative_events, alternative_gaps = download_split_events(set(alternatives.values()), start)
        for ticker, other in alternatives.items():
            if other in alternative_events:
                events[ticker], gaps[ticker] = alternative_events[other], alternative_gaps[other]
    return events, gaps


def ambiguous_basis_dates(snapshots, parent, gaps):
    """An exchange's split-adjusted trading date may follow the legal share change."""
    ambiguous = []
    for snapshot in snapshots:
        day = snapshot["date"]
        tickers = [parent, *(ticker for ticker, qty in snapshot["shares"].items() if qty)]
        if any(start <= day < end for ticker in tickers for start, end in gaps[ticker]):
            ambiguous.append(day)
    return ambiguous


def refresh_pair(pair, previous, filings, key, corp_code, codes, *, rescan=False):
    match_fields = [{k: v for k, v in sub.items() if k not in {"sharesHeld", "note"}}
                    for sub in pair["subsidiaries"]]
    match_key = hashlib.sha256(json.dumps([1, pair["holdingTicker"], match_fields], sort_keys=True).encode()).hexdigest()
    if previous.get("matchKey") != match_key:
        previous = {}
    checked = dict(previous.get("checked", {}))
    snapshots = {s["date"]: s for s in previous.get("snapshots", [])}
    recent_days = set(sorted(filings)[-4:])
    for day, receipt in sorted(filings.items()):
        if checked.get(day) == receipt and not rescan and day not in recent_days:
            continue
        try:
            snapshot = fetch_snapshot(pair, day, receipt, key, corp_code, codes)
        except (OSError, UnicodeError) as exc:
            print(f"{pair['id']} {day}: 공시 원문 조회 실패 ({type(exc).__name__})")
            continue  # Keep the previous verified observation and retry next time.
        if snapshot is not None:
            snapshots[day] = snapshot
        elif key and snapshots.get(day, {}).get("source") != filing_url(receipt):
            snapshots.pop(day, None)  # A final correction can withdraw previous numbers.
        if key:
            checked[day] = receipt
    return {**previous, "matchKey": match_key, "checked": checked,
            "snapshots": [snapshots[day] for day in sorted(snapshots)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", type=int, default=DART_MIN_YEAR)
    parser.add_argument("--only", nargs="+")
    parser.add_argument("--rescan", action="store_true", help="재검토할 공시를 접수번호가 같아도 수집")
    parser.add_argument("--public-recent", action="store_true", help="기존 재무 데이터의 최근 접수번호만 원문 조회")
    parser.add_argument("--output", default=OUTPUT_PATH, type=Path)
    args = parser.parse_args()
    today = datetime.now(KST).date()
    if not DART_MIN_YEAR <= args.since <= today.year:
        parser.error(f"시작 사업연도는 {DART_MIN_YEAR}~{today.year} 사이여야 합니다")
    key = os.environ.get("DART_API_KEY") or os.environ.get("OPENDART_API_KEY")
    if not key and not args.public_recent:
        raise SystemExit("DART_API_KEY 환경변수가 필요합니다")
    config = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    rules = json.loads(OVERRIDES_PATH.read_text(encoding="utf-8"))
    known_pairs = {pair["id"] for pair in config}
    selected = set(args.only or known_pairs)
    if unknown := selected - known_pairs:
        parser.error(f"알 수 없는 종목: {', '.join(sorted(unknown))}")
    previous = json.loads(args.output.read_text(encoding="utf-8")).get("pairs", {}) if args.output.exists() else {}
    if args.public_recent:
        fundamentals = json.loads((ROOT / "data" / "fundamentals.json").read_text(encoding="utf-8"))["pairs"]
        codes, key = {}, None
    else:
        codes = load_corp_codes(key)
    updated = {pid: row for pid, row in previous.items() if pid in known_pairs}

    def collect_pair(raw_pair):
        pair = apply_overrides(raw_pair, rules)
        pid = pair["id"]
        if args.public_recent:
            facts = fundamentals.get(pid, {})
            filings = {facts["equityDate"]: facts["equityRceptNo"]} if facts.get("equityRceptNo") else {}
            corp_code = None
        else:
            corp_code = codes.get(pair["holdingTicker"].split(".")[0], {}).get("corpCode")
            filings = periodic_filings(corp_code, args.since, today, key) if corp_code else {}
        row = refresh_pair(pair, previous.get(pid, {}), filings, key, corp_code, codes, rescan=args.rescan)
        print(f"{pid}: 조회 {len(filings)}건, 동일 결산일 수량 {len(row['snapshots'])}건", flush=True)
        return pid, row

    with ThreadPoolExecutor(max_workers=4) as pool:
        staged = dict(pool.map(collect_pair, [pair for pair in config if pair["id"] in selected]))

    tickers_by_pair = {
        pair["id"]: (pair["holdingTicker"], [sub["ticker"] for sub in pair["subsidiaries"]])
        for pair in config if pair["id"] in staged and staged[pair["id"]]["snapshots"]
    }
    events = {}
    gaps = {}
    if tickers_by_pair:
        tickers = {ticker for parent, subs in tickers_by_pair.values() for ticker in [parent, *subs]}
        start = min(staged[pid]["snapshots"][0]["date"] for pid in tickers_by_pair)
        events, gaps = price_split_events(tickers, start)
    for pid, record in staged.items():
        if pid in tickers_by_pair:
            parent, subs = tickers_by_pair[pid]
            if {parent, *subs} - events.keys():
                print(f"{pid}: 수정주가 기준 확인 실패, 기존 이력 유지")
                continue
            record["splits"] = {ticker: events[ticker] for ticker in subs if events[ticker]}
            record["parentSplits"] = events[parent]
            record["unverifiedBasisDates"] = ambiguous_basis_dates(record["snapshots"], parent, gaps)
            if record["unverifiedBasisDates"]:
                print(f"{pid}: 분할·병합 거래 공백의 기준일 제외 {record['unverifiedBasisDates']}")
        updated[pid] = record
    payload = json.dumps({"pairs": updated}, sort_keys=True, ensure_ascii=False, indent=2) + "\n"
    atomic_write_text(args.output, payload)


if __name__ == "__main__":
    main()
