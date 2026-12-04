from datetime import date

from backfill_historical_holdings import build_history
from pipeline.core import comparable_history, restore_archived_rows


def test_earlier_basket_does_not_require_later_listings_and_survives_refresh():
    def day(number):
        return date(2024, 1, number)

    filing = "https://dart.fss.or.kr/dsaf001/main.do?rcpNo=20240110000001"
    record = {
        "until": "2024-01-08",
        "breaks": ["2024-01-03"],
        "names": {"old": "Old", "new": "New"},
        "snapshots": [
            {"date": "2024-01-01", "source": filing, "adjustedShares": 10, "shares": {"old": 4}},
            {"date": "2024-01-04", "source": filing, "adjustedShares": 8, "shares": {"old": 2, "new": 3}},
        ],
    }
    closes = {
        "parent": {day(i): 10 for i in (2, 3, 4, 5, 8, 9)},
        "old": {day(i): 5 for i in (2, 3, 4, 5, 8, 9)},
        "new": {day(i): 10 for i in (5, 8, 9)},
    }

    history = build_history(record, "parent", closes)

    assert [(row["date"], row["shareDate"], row["ratio"]) for row in history] == [
        ("2024-01-02", "2024-01-01", 20.0),
        ("2024-01-05", "2024-01-04", 50.0),
        ("2024-01-08", "2024-01-04", 50.0),
    ]
    assert [sub["name"] for sub in history[0]["subsidiaries"]] == ["Old"]
    current = {"date": "2024-01-09", "ratio": 75.0}
    restored = restore_archived_rows([current], history, "2024-01-09")
    assert restored == [*history, current]
    assert comparable_history(restored) == [current]
