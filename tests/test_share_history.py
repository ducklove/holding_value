from datetime import date
from io import BytesIO
from zipfile import ZipFile

from fetch_share_history import (
    ambiguous_basis_dates, common_shares, direct_positions, filing_url, periodic_filings, refresh_pair,
    shareholder_position,
)
from pipeline.dart_original_archive import read_archive_inputs


def test_periodic_filings_use_balance_date_and_latest_correction(monkeypatch):
    def request(_endpoint, params, _key):
        page = params["page_no"]
        assert params["last_reprt_at"] == "Y"
        reports = {
            1: [("사업보고서 (2025.12)", "20260318001001")],
            2: [("[기재정정]사업보고서 (2025.12)", "20260409001234")],
        }
        return {"total_page": 2, "list": [
            {"report_nm": name, "rcept_no": receipt} for name, receipt in reports[page]
        ]}

    monkeypatch.setattr("fetch_share_history.dart_rows", request)
    assert periodic_filings("00000001", 2025, date(2026, 10, 1), "key") == {
        "2025-12-31": "20260409001234",
    }


def test_stock_count_reconciles_common_shares_from_same_filing():
    row = {"stlm_dt": "2026-06-30", "rcept_no": "20260814000001", "se": "보통주",
           "istc_totqy": "1,000", "tesstk_co": "100", "distb_stock_co": "900"}
    choices = [row, {**row, "se": "합계", "distb_stock_co": "1100"}]
    assert common_shares(choices, "2026-06-30", "20260814000001") == 900
    assert common_shares(choices, "2026-06-30", "20260814000002") is None
    assert common_shares(choices, "2026-03-31", "20260814000001") is None
    assert common_shares([{**row, "tesstk_co": "101"}], "2026-06-30", "20260814000001") is None


def test_disclosed_positions_never_use_current_quantity_to_identify_holding():
    sub = {"ticker": "A.KS", "name": "투자법인", "sharesHeld": 100}
    row = {"inv_prm": "투자법인(주)", "share_unit": "주", "listing": "상장", "trmend_blce_qy": "12"}
    pair = {"subsidiaries": [sub]}
    assert direct_positions(pair, [row], {}) == {"A.KS": 12}
    assert direct_positions(pair, [{**row, "trmend_blce_qy": "0"}], {}) == {"A.KS": 0}
    assert not direct_positions(pair, [{**row, "inv_prm": "타법인", "trmend_blce_qy": "100"}], {})
    assert not direct_positions(pair, [{**row, "share_unit": "천주"}], {})
    assert not direct_positions(pair, [{**row, "inv_prm": "투자법인(우선주)"}], {})
    assert not direct_positions(pair, [row, {**row, "inv_prm": "투자법인(우선주)"}], {})
    assert not direct_positions({"subsidiaries": [{**sub, "skipQtyCheck": True}]}, [row], {})
    assert not direct_positions({"subsidiaries": [{**sub, "dartPositionSource": "shareholder"}]}, [row], {})


def test_secondary_source_uses_direct_owner_class_and_date():
    row = {"stlm_dt": "2026-06-30", "rcept_no": "20260814000001", "nm": "주식회사 모회사",
           "stock_knd": "보통주", "trmend_posesn_stock_co": "23"}
    kinds = {"보통주"}
    rows = [row, {**row, "nm": "모회사 계열사"}, {**row, "stock_knd": "우선주"}]
    assert shareholder_position(rows, "2026-06-30", {"모회사"}, kinds) == (23, "20260814000001")
    assert shareholder_position(rows, "2026-03-31", {"모회사"}, kinds) is None


def test_verified_basket_stops_carrying_forward_when_filing_is_too_old():
    import pandas as pd

    from pipeline.share_history import align_share_history

    snapshots = pd.to_datetime(["2025-01-01", "2026-01-01"])
    rows = pd.DataFrame({"observedAt": snapshots, "AAPL": [10, 12]}, index=snapshots)
    requested = pd.to_datetime(["2025-01-02", "2025-06-30", "2025-07-11", "2026-01-01"])
    assert align_share_history(rows, requested)["AAPL"].tolist() == [10, 10, 12]


def test_suspended_trading_can_hide_the_legal_split_date():
    dates = ["2026-06-30", "2026-09-30", "2026-10-20", "2026-12-31"]
    statements = [{"date": day, "shares": {"INVESTEE": 10}} for day in dates]
    gaps = {"PARENT": [], "INVESTEE": [("2026-09-14", "2026-10-20")]}
    assert ambiguous_basis_dates(statements, "PARENT", gaps) == ["2026-09-30"]
    assert ambiguous_basis_dates([{"date": dates[1], "shares": {"INVESTEE": 0}}], "PARENT", gaps) == []


def test_missing_repeat_of_same_report_preserves_verified_position(monkeypatch):
    day, receipt = "2026-06-30", "20260814000001"
    pair = {"holdingTicker": "PARENT", "subsidiaries": [{"ticker": "INVESTEE"}]}
    snapshot = {"date": day, "shares": {"INVESTEE": 10}, "source": filing_url(receipt)}
    monkeypatch.setattr("fetch_share_history.fetch_snapshot", lambda *args: snapshot)
    first = refresh_pair(pair, {}, {day: receipt}, "key", "corp", {})
    monkeypatch.setattr("fetch_share_history.fetch_snapshot", lambda *args: None)
    second = refresh_pair(pair, first, {day: receipt}, "key", "corp", {})
    assert second["snapshots"] == [snapshot]
    corrected = refresh_pair(pair, first, {day: "20260814000002"}, "key", "corp", {})
    assert not corrected["snapshots"]


def test_archive_reads_original_tables_without_public_viewer():
    receipt = "20261116000731"
    cells = ["투자처㈜", "상장", "2012.01.27", "경영참여", "20", "102", "10", "32",
             "-", "-", "-", "101", "10", "50", "50", "60"]
    investment = "".join(f"<TU>{cell}</TU>" for cell in cells)
    report = f"""<DOCUMENT>
      <SECTION-2><TITLE>4. 주식의 총수 등</TITLE><TABLE>
        <TR><TH>보통주</TH><TH>종류주</TH><TH>합계</TH></TR>
        <TR><TD>Ⅳ. 발행주식의 총수</TD><TU>300</TU><TU>0</TU><TU>300</TU></TR>
        <TR><TD>Ⅴ. 자기주식수</TD><TU>50</TU><TU>0</TU><TU>50</TU></TR>
        <TR><TD>Ⅵ. 유통주식수</TD><TU>250</TU><TU>0</TU><TU>250</TU></TR>
      </TABLE></SECTION-2>
      <SECTION-2><TITLE>3. 타법인출자 현황(상세)</TITLE><TABLE>
        <TR><TD>(기준일 :</TD><TD>2026년 09월 30일</TD><TD>(단위 : 백만원, 주, %)</TD></TR>
        <TR><TH>기말잔액</TH></TR><TR>{investment}</TR>
      </TABLE></SECTION-2></DOCUMENT>"""
    packed = BytesIO()
    with ZipFile(packed, "w") as archive:
        archive.writestr("attachment.xml", "<DOCUMENT/>")
        archive.writestr(f"{receipt}.xml", report)
    rows, denominator = read_archive_inputs(packed.getvalue(), receipt, "2026-09-30")
    assert denominator == 250
    assert rows[0]["share_unit"] == "주"
    assert rows[0]["trmend_blce_qy"] == 101
    assert not read_archive_inputs(packed.getvalue(), receipt, "2026-06-30")[0]


def test_korea_circuit_share_classes_reconcile_youngpoong_fair_values():
    # Closing prices in KRW, reported aggregate fair value in thousands of KRW.
    import json
    from pathlib import Path

    snapshots = json.loads((Path(__file__).parents[1] / "share_history.json").read_text())[
        "youngpoong_koreazinc"
    ]["snapshots"]
    by_date = {row["date"]: row["shares"] for row in snapshots}
    for day, common, preferred, second, reported in [
        ("2025-12-31", 48300, 14000, 10500, 474929778),
        ("2026-03-31", 70000, 16760, 13200, 707947696),
        ("2026-06-30", 95500, 24300, 21450, 968831835),
        ("2026-09-30", 74300, 20200, 14690, 754753829),
    ]:
        shares = by_date[day]
        assert shares["007815.KS"] + shares["00781K.KS"] == 1616323
        value = common * shares["007810.KS"] + preferred * shares["007815.KS"] + second * shares["00781K.KS"]
        assert abs(value - reported * 1000) <= 500
    assert by_date["2026-02-25"]["007810.KS"] - by_date["2025-12-31"]["007810.KS"] == 354914
