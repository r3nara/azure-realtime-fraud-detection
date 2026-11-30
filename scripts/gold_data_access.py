
import csv
from pathlib import Path


# =========================================================
# PROJECT PATHS
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

GOLD_CSV_PATH = PROJECT_ROOT / "data" / "output" / "powerbi"


# =========================================================
# GOLD DATA ACCESS
# =========================================================

class GoldDataAccess:
    """
    Provides controlled access to Gold analytical data
    exported as CSV files.
    """

    def __init__(self, data_path=GOLD_CSV_PATH):
        self.data_path = Path(data_path)

    def load_table(self, table_name):
        """
        Load a Gold CSV table and return its records.

        Args:
            table_name: Gold table name without .csv

        Returns:
            List of dictionaries.
        """

        file_path = self.data_path / f"{table_name}.csv"

        if not file_path.exists():
            raise FileNotFoundError(
                f"Gold CSV table not found: {file_path}"
            )

        with file_path.open(
            mode="r",
            newline="",
            encoding="utf-8"
        ) as file:

            reader = csv.DictReader(file)
            return list(reader)

    @staticmethod
    def to_int(value):
        """Convert a CSV value to an integer."""

        return int(float(value or 0))

    @staticmethod
    def to_float(value):
        """Convert a CSV value to a float."""

        return float(value or 0)

    # =====================================================
    # CUSTOMER FRAUD RISK
    # =====================================================

    def count_high_risk_customers(self):
        """
        Count customers having at least one high-risk
        transaction.
        """

        records = self.load_table(
            "customer_fraud_risk_summary"
        )

        count = sum(
            self.to_int(record["high_risk_count"]) > 0
            for record in records
        )

        return {
            "metric": "customers_with_high_risk_transactions",
            "value": count,
            "source_table": "customer_fraud_risk_summary"
        }

    # =====================================================
    # FRAUD OVERVIEW
    # =====================================================

    def get_fraud_overview(self):
        """
        Calculate overall fraud scoring metrics.

        Daily fraud metrics are used as the aggregation
        source to avoid double-counting customer records.
        """

        records = self.load_table(
            "daily_fraud_metrics"
        )

        return {
            "scored_transactions": sum(
                self.to_int(r["scored_transaction_count"])
                for r in records
            ),
            "high_risk_transactions": sum(
                self.to_int(r["high_risk_count"])
                for r in records
            ),
            "flagged_transactions": sum(
                self.to_int(r["flagged_transaction_count"])
                for r in records
            ),
            "source_table": "daily_fraud_metrics"
        }

    # =====================================================
    # FRAUD RULE DISTRIBUTION
    # =====================================================

    def get_top_fraud_rules(self, limit=5):
        """
        Return fraud rules ordered by trigger count.

        Args:
            limit: Maximum number of rules to return.
        """

        if not isinstance(limit, int) or isinstance(limit, bool):
            raise ValueError("limit must be an integer")

        if limit < 1:
            raise ValueError("limit must be at least 1")

        records = self.load_table(
            "fraud_rule_distribution"
        )

        results = [
            {
                "fraud_rule": record["fraud_rule"],
                "triggered_transaction_count": self.to_int(
                    record["triggered_transaction_count"]
                )
            }
            for record in records
        ]

        results.sort(
            key=lambda record: record["triggered_transaction_count"],
            reverse=True
        )

        return {
            "rules": results[:limit],
            "source_table": "fraud_rule_distribution"
        }


# =========================================================
# MANUAL TEST
# =========================================================

def main():

    gold = GoldDataAccess()

    print("\n========== HIGH-RISK CUSTOMERS ==========")
    print(gold.count_high_risk_customers())

    print("\n========== FRAUD OVERVIEW ==========")
    print(gold.get_fraud_overview())

    print("\n========== TOP FRAUD RULES ==========")
    print(gold.get_top_fraud_rules())


if __name__ == "__main__":
    main()
