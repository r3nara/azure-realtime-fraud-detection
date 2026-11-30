
import csv

import pytest

from scripts.gold_data_access import GoldDataAccess


def write_csv(directory, filename, headers, rows):
    """Create a small CSV fixture for testing."""

    file_path = directory / f"{filename}.csv"

    with file_path.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(file, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)

    return file_path


@pytest.fixture
def gold_data(tmp_path):
    """Create isolated sample Gold CSV tables."""

    write_csv(
        tmp_path,
        "customer_fraud_risk_summary",
        ["customer_id", "high_risk_count"],
        [
            {"customer_id": "C001", "high_risk_count": "2"},
            {"customer_id": "C002", "high_risk_count": "0"},
            {"customer_id": "C003", "high_risk_count": "1"},
        ]
    )

    write_csv(
        tmp_path,
        "daily_fraud_metrics",
        [
            "scored_transaction_count",
            "high_risk_count",
            "flagged_transaction_count"
        ],
        [
            {
                "scored_transaction_count": "100",
                "high_risk_count": "2",
                "flagged_transaction_count": "5"
            },
            {
                "scored_transaction_count": "50",
                "high_risk_count": "1",
                "flagged_transaction_count": "3"
            }
        ]
    )

    write_csv(
        tmp_path,
        "fraud_rule_distribution",
        ["fraud_rule", "triggered_transaction_count"],
        [
            {
                "fraud_rule": "F01_HIGH_VALUE",
                "triggered_transaction_count": "2"
            },
            {
                "fraud_rule": "F03_LOCATION_CHANGE",
                "triggered_transaction_count": "5"
            },
            {
                "fraud_rule": "F02_HIGH_VELOCITY",
                "triggered_transaction_count": "3"
            }
        ]
    )

    return GoldDataAccess(data_path=tmp_path)


def test_count_high_risk_customers(gold_data):
    result = gold_data.count_high_risk_customers()

    assert result["value"] == 2
    assert result["source_table"] == "customer_fraud_risk_summary"


def test_get_fraud_overview(gold_data):
    result = gold_data.get_fraud_overview()

    assert result["scored_transactions"] == 150
    assert result["high_risk_transactions"] == 3
    assert result["flagged_transactions"] == 8
    assert result["source_table"] == "daily_fraud_metrics"


def test_get_top_fraud_rules(gold_data):
    result = gold_data.get_top_fraud_rules(limit=2)

    assert len(result["rules"]) == 2

    assert result["rules"][0] == {
        "fraud_rule": "F03_LOCATION_CHANGE",
        "triggered_transaction_count": 5
    }

    assert result["rules"][1] == {
        "fraud_rule": "F02_HIGH_VELOCITY",
        "triggered_transaction_count": 3
    }


def test_missing_table_raises_error(tmp_path):
    gold = GoldDataAccess(data_path=tmp_path)

    with pytest.raises(FileNotFoundError):
        gold.load_table("missing_table")


@pytest.mark.parametrize("invalid_limit", [0, -1, 1.5, "3", True])
def test_invalid_limit_raises_error(gold_data, invalid_limit):
    with pytest.raises(ValueError):
        gold_data.get_top_fraud_rules(limit=invalid_limit)
