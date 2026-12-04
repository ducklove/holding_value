"""fetch_data.py의 병합·평균·품질 가드 회귀 테스트."""

import fetch_data


def entry(date, ratio, **extra):
    base = {
        "date": date,
        "holdingPrice": 1000,
        "subsidiaryPrice": 500,
        "holdingValue": 10.0,
        "marketCap": 20.0,
        "ratio": ratio,
    }
    base.update(extra)
    return base


def pair(pair_id, history):
    return {"id": pair_id, "name": pair_id, "history": history}


# --- merge_pair_history ---

def test_merge_keeps_old_and_replaces_overlap():
    old = [entry("2026-01-02", 50.0), entry("2026-01-03", 51.0)]
    new = [entry("2026-01-03", 99.0), entry("2026-01-06", 52.0)]
    merged, _ = fetch_data.merge_pair_history(new, old)
    assert [e["date"] for e in merged] == ["2026-01-02", "2026-01-03", "2026-01-06"]
    assert merged[1]["ratio"] == 99.0  # 중첩 날짜는 새 값이 우선


def test_merge_without_old_returns_new():
    new = [entry("2026-01-02", 50.0)]
    merged, idx = fetch_data.merge_pair_history(new, None)
    assert merged == new
    assert idx == 0


def test_merge_valid_from_drops_both_sides():
    old = [entry("2019-12-30", 40.0), entry("2026-01-02", 50.0)]
    new = [entry("2019-12-31", 41.0), entry("2026-01-03", 51.0)]
    merged, _ = fetch_data.merge_pair_history(new, old, valid_from="2020-01-01")
    assert [e["date"] for e in merged] == ["2026-01-02", "2026-01-03"]


def test_merge_trend_recompute_idx_floors_at_zero():
    old = [entry(f"2026-01-{d:02d}", 50.0) for d in range(2, 6)]
    new = [entry("2026-01-05", 55.0)]
    merged, idx = fetch_data.merge_pair_history(new, old)
    assert idx == 0  # 변경 지점 - (SMA_WINDOW - 1) 이 음수면 0


# --- build_average_history / build_average_pair ---

def test_average_uses_median_and_count_filter():
    pairs_result = [
        pair("a", [entry("2026-01-02", 10.0)]),
        pair("b", [entry("2026-01-02", 20.0)]),
        pair("c", [entry("2026-01-02", 4000.0)]),  # 이상치가 중앙값을 지배하지 못함
        pair("d", [entry("2026-01-03", 30.0)]),     # 단독 날짜 → min_count 미달
    ]
    history = fetch_data.build_average_history(pairs_result, min_count=3)
    assert len(history) == 1
    assert history[0]["date"] == "2026-01-02"
    assert history[0]["ratio"] == 20.0  # median(10, 20, 4000)
    assert history[0]["mean"] == round((10 + 20 + 4000) / 3, 2)
    assert history[0]["count"] == 3


def test_average_pair_metadata():
    pairs_result = [
        pair("a", [entry("2026-01-02", 10.0), entry("2026-01-03", 12.0)]),
        pair("b", [entry("2026-01-02", 20.0), entry("2026-01-03", 24.0)]),
    ]
    avg_pair = fetch_data.build_average_pair(pairs_result, min_count=2)
    assert avg_pair["id"] == "_average"
    assert avg_pair["isAverage"] is True
    assert avg_pair["current"]["ratio"] == 18.0       # median(12, 24)
    assert avg_pair["current"]["count"] == 2
    assert avg_pair["current"]["ratioChange"] == 3.0  # 18.0 - 15.0


def test_average_pair_empty_when_below_min_count():
    pairs_result = [pair("a", [entry("2026-01-02", 10.0)])]
    assert fetch_data.build_average_pair(pairs_result, min_count=2) is None


# --- check_history_regressions ---

def long_history(start_day, count, ratio=50.0):
    return [entry(f"2026-01-{d:02d}", ratio) for d in range(start_day, start_day + count)]


def test_guard_flags_start_regression_as_error():
    previous = {"a": pair("a", [entry("2025-12-01", 50.0), entry("2026-01-02", 50.0)])}
    result = [pair("a", [entry("2026-01-02", 50.0)])]
    errors, _ = fetch_data.check_history_regressions(previous, result, set(), {})
    assert any("시작일 후퇴" in e for e in errors)


def test_guard_relaxes_rebuild_pairs_to_warning():
    previous = {"a": pair("a", [entry("2025-12-01", 50.0), entry("2026-01-02", 50.0)])}
    result = [pair("a", [entry("2026-01-02", 50.0)])]
    errors, warnings = fetch_data.check_history_regressions(previous, result, {"a"}, {})
    assert not errors
    assert any("시작일 후퇴" in w for w in warnings)


def test_guard_allows_valid_from_truncation():
    previous = {"a": pair("a", [entry("2025-12-01", 50.0), entry("2026-01-02", 50.0)])}
    result = [pair("a", [entry("2026-01-02", 50.0)])]
    errors, _ = fetch_data.check_history_regressions(
        previous, result, set(), {"a": "2026-01-01"}
    )
    assert not any("시작일 후퇴" in e for e in errors)


def test_guard_flags_point_shrink_as_error():
    previous = {"a": pair("a", long_history(2, 20))}
    result = [pair("a", long_history(2, 10))]
    errors, _ = fetch_data.check_history_regressions(previous, result, set(), {})
    assert any("포인트 급감" in e for e in errors)


def test_guard_warns_on_insane_ratio_and_stale_pair():
    fresh = pair("fresh", [entry("2026-01-02", 50.0), entry("2026-03-02", 50.0)])
    insane = pair("insane", [entry("2026-03-02", fetch_data.MAX_SANE_RATIO + 1)])
    stale = pair("stale", [entry("2026-01-02", 50.0)])
    errors, warnings = fetch_data.check_history_regressions({}, [fresh, insane, stale], set(), {})
    assert not errors
    assert any("insane" in w and "validFrom" in w for w in warnings)
    assert any("stale" in w and "뒤처짐" in w for w in warnings)


# --- trailing_percentile ---

def test_trailing_percentile_ranks_current_within_window():
    history = [entry(f"2026-01-{d:02d}", float(d)) for d in range(1, 31)]  # 1..30
    history.append(entry("2026-01-31", 15.5))
    pct = fetch_data.trailing_percentile(history, days=365, min_points=10)
    # 창 31개 중 이하인 값 = 1..15 (15개) + 자기 자신 = 16개 (renderStats와 동일 관례)
    assert pct == round(16 / 31 * 100)


def test_trailing_percentile_excludes_entries_before_cutoff():
    old = [entry("2020-01-01", 1000.0)] * 5
    recent = [entry(f"2026-05-{d:02d}", 50.0) for d in range(1, 31)]
    history = old + recent + [entry("2026-05-31", 60.0)]
    pct = fetch_data.trailing_percentile(history, days=60, min_points=10)
    assert pct == 100  # 1000짜리 옛 표본은 창 밖 — 최근 창에서는 최고치


def test_trailing_percentile_requires_min_points():
    history = [entry("2026-06-01", 50.0), entry("2026-06-02", 51.0)]
    assert fetch_data.trailing_percentile(history, days=365, min_points=30) is None


def test_annotate_current_percentiles_omits_when_unavailable():
    history = [entry("2026-06-01", 50.0)]
    current = fetch_data.annotate_current_percentiles({"ratio": 50.0}, history)
    assert "pctile1y" not in current and "pctile3y" not in current


# --- incremental_start (M5) ---

def test_incremental_start_uses_most_lagging_pair():
    start = fetch_data.incremental_start(["2026-06-09", "2026-05-25", "2026-06-09"])
    assert start.strftime("%Y-%m-%d") == "2026-05-20"  # 가장 뒤처진 날짜 - 5일


def test_incremental_start_caps_lookback_for_dead_pairs():
    start = fetch_data.incremental_start(["2026-06-09", "2025-01-01"])
    assert start.strftime("%Y-%m-%d") == "2026-03-11"  # 최신 - 90일 하한


def test_incremental_start_all_fresh():
    start = fetch_data.incremental_start(["2026-06-09", "2026-06-09"])
    assert start.strftime("%Y-%m-%d") == "2026-06-04"


# --- history_to_columnar 왕복 (JS rowsFromColumnar의 역변환과 동치) ---

def rows_from_columnar(columnar):
    """index.html rowsFromColumnar와 동일한 복원 규칙 (테스트용 역변환)."""
    dates = columnar.get("dates") or []
    sub_names = list((columnar.get("subs") or {}).keys())
    rows = []
    for i in range(len(dates)):
        row = {"date": dates[i]}
        for key in fetch_data.HISTORY_COLUMNS:
            if key in columnar:
                row[key] = columnar[key][i]
        if sub_names:
            subs = []
            for name in sub_names:
                series = columnar["subs"][name]
                if series["price"][i] is None and series["value"][i] is None and series["ratio"][i] is None:
                    continue
                subs.append({
                    "name": name,
                    "price": series["price"][i],
                    "value": series["value"][i],
                    "ratio": series["ratio"][i],
                })
            if subs:
                row["subsidiaries"] = subs
        rows.append(row)
    return rows


def strip_nones(rows):
    """null과 미존재 키는 렌더 코드에서 동치이므로 비교 전 제거한다."""
    return [{k: v for k, v in row.items() if v is not None} for row in rows]


def test_columnar_roundtrip_single_subsidiary():
    history = [
        dict(entry("2026-01-02", 50.0), sma250=None, ema01=49.5),
        dict(entry("2026-01-03", 51.0), sma250=50.5, ema01=49.7),
    ]
    columnar = fetch_data.history_to_columnar("demo", history)
    assert columnar["id"] == "demo"
    assert "mean" not in columnar  # 등장하지 않는 컬럼은 생략
    assert strip_nones(rows_from_columnar(columnar)) == strip_nones(history)


def test_columnar_roundtrip_multi_subsidiary_with_gaps():
    history = [
        {
            "date": "2026-01-02", "holdingPrice": 1000, "subsidiaryPrice": 0,
            "holdingValue": 10.0, "marketCap": 20.0, "ratio": 50.0,
            "subsidiaries": [
                {"name": "A", "price": 100, "value": 5.0, "ratio": 25.0},
                {"name": "B", "price": 200, "value": 5.0, "ratio": 25.0},
            ],
        },
        {
            "date": "2026-01-03", "holdingPrice": 1010, "subsidiaryPrice": 0,
            "holdingValue": 11.0, "marketCap": 20.0, "ratio": 55.0,
            "subsidiaries": [
                {"name": "A", "price": 101, "value": 11.0, "ratio": 55.0},
            ],
        },
    ]
    columnar = fetch_data.history_to_columnar("multi", history)
    assert list(columnar["subs"].keys()) == ["A", "B"]
    assert columnar["subs"]["B"]["price"] == [200, None]
    assert strip_nones(rows_from_columnar(columnar)) == strip_nones(history)


def test_columnar_roundtrip_average_with_mean_count():
    history = [
        {"date": "2026-01-02", "holdingPrice": 0, "subsidiaryPrice": 0, "holdingValue": 0,
         "marketCap": 0, "ratio": 50.0, "mean": 60.0, "count": 30, "sma250": None, "ema01": 50.0},
    ]
    columnar = fetch_data.history_to_columnar("_average", history)
    assert columnar["mean"] == [60.0]
    assert columnar["count"] == [30]
    assert strip_nones(rows_from_columnar(columnar)) == strip_nones(history)


# --- downsample_history ---

def test_downsample_collapses_old_region_to_weekly():
    history = (
        # 2020년 1월: 보존 기간(730일) 밖 — 주 단위 마지막 값만 유지
        [entry("2020-01-06", 1.0), entry("2020-01-07", 2.0), entry("2020-01-08", 3.0),
         entry("2020-01-13", 4.0), entry("2020-01-14", 5.0)]
        # 최근 구간 — 그대로 유지
        + [entry("2026-01-05", 10.0), entry("2026-01-06", 11.0)]
    )
    result = fetch_data.downsample_history(history)
    dates = [e["date"] for e in result]
    assert dates == ["2020-01-06", "2020-01-08", "2020-01-14", "2026-01-05", "2026-01-06"]
    assert fetch_data.downsample_history(result) == result


def test_weekly_history_prefers_disclosed_quantity_over_later_estimate():
    history = [
        entry("2020-01-06", 10.0, historyBasis="archive"),
        entry("2020-01-08", 20.0, shareDate="2019-12-31"),
        entry("2020-01-10", 30.0, historyBasis="archive"),
        entry("2026-01-05", 50.0),
    ]
    result = fetch_data.downsample_history(history)
    assert [row["date"] for row in result] == ["2020-01-06", "2020-01-08", "2026-01-05"]
    assert fetch_data.downsample_history(result) == result


def test_split_summary_contains_only_recent_percentile_dates_and_ratios(tmp_path, monkeypatch):
    import json

    monkeypatch.setattr(fetch_data, "DATA_DIR", tmp_path)
    monkeypatch.setattr(fetch_data, "HISTORY_DIR", tmp_path / "history")
    history = [
        entry("2023-01-30", 999),
        entry("2023-01-31", 200),
        entry("2026-01-30", 100),
    ]
    fetch_data.write_split_outputs({"lastUpdated": "2026-01-30", "pairs": [
        pair("demo", history),
        {**pair("_average", history), "isAverage": True},
        pair("empty", []),
    ]})
    summary = json.loads((tmp_path / "summary.json").read_text())
    assert summary["pairs"][0]["percentileHistory"] == {
        "dates": ["2023-01-31", "2026-01-30"], "ratio": [200, 100],
    }
    assert "history" not in summary["pairs"][0]
    assert "percentileHistory" not in summary["pairs"][1]
    assert "percentileHistory" not in summary["pairs"][2]
    full = json.loads((tmp_path / "history" / "demo.json").read_text())
    assert len(full["dates"]) == 3


def test_disclosed_shares_rebuild_and_apply_from_each_balance_date(tmp_path, monkeypatch):
    import json
    import sys

    import pandas as pd

    pair_config = {
        "id": "demo", "name": "demo", "holdingName": "demo", "holdingTicker": "000001.KS",
        "holdingTotalShares": 100000, "holdingTreasuryShares": 0,
        "subsidiaries": [{"name": "Investee", "ticker": "AAPL", "sharesHeld": 45}],
    }
    filing = "https://dart.fss.or.kr/dsaf001/main.do?rcpNo=20250201000001"
    snapshots = [
        {"date": "2025-01-02", "source": filing, "shares": {"AAPL": 10}, "adjustedShares": 100000},
        {"date": "2025-01-04", "source": filing, "shares": {"AAPL": 45}, "adjustedShares": 90000},
    ]
    prices = pd.DataFrame(
        {"000001.KS": 1000.0, "AAPL": 1000.0, "USDKRW=X": 1000.0},
        index=pd.to_datetime(["2024-12-31", "2025-01-02", "2025-01-03", "2025-01-06"]),
    )
    baseline = pair("demo", [
        entry("2024-12-31", 32.0, historyBasis="archive"),
        entry("2025-01-02", 45.0, historyBasis="archive"),
        entry("2025-01-06", 45.0),
    ])
    output = tmp_path / "data.js"
    source = tmp_path / "share_history.json"
    source.write_text(json.dumps({"demo": {"snapshots": snapshots, "splits": {"AAPL": {"2025-01-03": 4}}}}))
    output.write_text("const STOCK_DATA = " + json.dumps({"pairs": [baseline]}) + ";")
    monkeypatch.setattr(sys, "argv", ["fetch_data.py"])
    monkeypatch.setattr(fetch_data, "PAIRS", [pair_config])
    monkeypatch.setattr(fetch_data, "SHARE_HISTORY_PATH", source)
    monkeypatch.setattr(fetch_data, "OUTPUT_PATH", output)
    monkeypatch.setattr(fetch_data, "DATA_DIR", tmp_path)
    monkeypatch.setattr(fetch_data, "HISTORY_DIR", tmp_path / "history")
    monkeypatch.setattr(fetch_data, "download_close_prices", lambda tickers, options: prices)

    fetch_data.main()

    result = fetch_data.parse_existing_data()["pairs"][0]
    assert result["shareHistory"]["asOf"] == "2025-01-04"
    assert [(row["date"], row["ratio"]) for row in result["history"]] == [
        ("2024-12-31", 32.0), ("2025-01-02", 40.0), ("2025-01-03", 40.0), ("2025-01-06", 50.0),
    ]
    assert result["history"][0]["historyBasis"] == "archive"
    assert result["history"][1]["shareDate"] == "2025-01-02"
    assert result["current"]["holdingValue"] == 0.5  # 억 원
    assert result["current"]["marketCap"] == 0.9

    # A corrected report may replace a date before the incremental price window.
    snapshots[0]["shares"]["AAPL"] = 9
    source.write_text(json.dumps({"demo": {"snapshots": snapshots, "splits": {"AAPL": {"2025-01-03": 4}}}}))
    fetch_data.main()
    result = fetch_data.parse_existing_data()["pairs"][0]
    assert [row["ratio"] for row in result["history"]] == [32.0, 36.0, 36.0, 50.0]


def test_prior_structure_survives_rebuild_without_entering_current_benchmark():
    from pipeline.core import build_average_history, restore_archived_rows

    previous = [entry("2026-07-29", 125.0, historyBasis="preChange")]
    current = [entry("2026-08-25", 172.0)]
    restored = restore_archived_rows(current, previous)
    assert [row["date"] for row in restored] == ["2026-07-29", "2026-08-25"]
    assert [row["date"] for row in build_average_history([pair("demo", restored)], min_count=1)] == [
        "2026-08-25",
    ]
