"""Unit tests for pipeline transformation logic (no database required)."""

import pandas as pd
import pytest

from pipeline import (
    UNKNOWN_EMAIL,
    clean_customers,
    convert_to_usd,
    deduplicate_customers,
    fill_missing_email,
    filter_valid_orders,
    standardize_phone,
)


class TestStandardizePhone:
    def test_strips_formatting_characters(self):
        assert standardize_phone("+1 (555) 123-4567") == "15551234567"

    def test_keeps_digits_only(self):
        assert standardize_phone("555-987-6543") == "5559876543"

    def test_removes_letters(self):
        assert standardize_phone("1-800-555-DINO") == "1800555"

    def test_extension_becomes_digits(self):
        assert standardize_phone("Ext 444") == "444"

    def test_none_returns_none(self):
        assert standardize_phone(None) is None

    def test_empty_string_returns_none(self):
        assert standardize_phone("") is None


class TestFillMissingEmail:
    def test_none_replaced_with_placeholder(self):
        assert fill_missing_email(None) == UNKNOWN_EMAIL

    def test_empty_string_replaced_with_placeholder(self):
        assert fill_missing_email("") == UNKNOWN_EMAIL

    def test_whitespace_replaced_with_placeholder(self):
        assert fill_missing_email("   ") == UNKNOWN_EMAIL

    def test_valid_email_unchanged(self):
        assert fill_missing_email("alice@example.com") == "alice@example.com"


class TestDeduplicateCustomers:
    @pytest.fixture
    def duplicate_customers(self):
        return pd.DataFrame(
            {
                "customer_id": [1, 1, 2, 2],
                "full_name": ["Alice", "Alice", "Bob", "Bob"],
                "email": ["old@example.com", "new@example.com", None, "bob@example.com"],
                "phone": ["111", "222", "333", "333"],
                "signup_date": ["2023-01-15", "2023-06-01", "2023-02-20", "2023-09-15"],
            }
        )

    def test_keeps_latest_signup_date(self, duplicate_customers):
        result = deduplicate_customers(duplicate_customers)
        assert len(result) == 2
        alice = result[result["customer_id"] == 1].iloc[0]
        bob = result[result["customer_id"] == 2].iloc[0]
        assert alice["email"] == "new@example.com"
        assert alice["signup_date"] == "2023-06-01"
        assert bob["email"] == "bob@example.com"
        assert bob["signup_date"] == "2023-09-15"


class TestFilterValidOrders:
    @pytest.fixture
    def mixed_orders(self):
        return pd.DataFrame(
            {
                "order_id": [1, 2, 3, 4],
                "total_amount": [100.0, 0.0, -50.0, 25.5],
            }
        )

    def test_removes_zero_and_negative_amounts(self, mixed_orders):
        result = filter_valid_orders(mixed_orders)
        assert list(result["order_id"]) == [1, 4]
        assert all(result["total_amount"] > 0)


class TestConvertToUsd:
    @pytest.fixture
    def sample_orders(self):
        return pd.DataFrame(
            {
                "order_id": [1, 2, 3, 4],
                "customer_id": [1, 2, 3, 4],
                "order_date": ["2023-05-01", "2023-05-01", "2023-05-02", "2023-05-01"],
                "total_amount": [150.0, 200.0, 300.0, 120.0],
                "currency": ["USD", "EUR", "EUR", None],
                "status": ["COMPLETED"] * 4,
            }
        )

    @pytest.fixture
    def sample_rates(self):
        return pd.DataFrame(
            {
                "currency": ["EUR", "EUR"],
                "rate_to_usd": [1.1, 1.12],
                "date": ["2023-05-01", "2023-05-02"],
            }
        )

    def test_usd_amount_unchanged(self, sample_orders, sample_rates):
        result = convert_to_usd(sample_orders, sample_rates)
        usd_row = result[result["order_id"] == 1].iloc[0]
        assert usd_row["usd_amount"] == 150.0

    def test_eur_converted_by_date(self, sample_orders, sample_rates):
        result = convert_to_usd(sample_orders, sample_rates)
        eur_may1 = result[result["order_id"] == 2].iloc[0]
        eur_may2 = result[result["order_id"] == 3].iloc[0]
        assert eur_may1["usd_amount"] == pytest.approx(220.0)
        assert eur_may2["usd_amount"] == pytest.approx(336.0)

    def test_missing_currency_defaults_to_usd(self, sample_orders, sample_rates):
        result = convert_to_usd(sample_orders, sample_rates)
        null_currency = result[result["order_id"] == 4].iloc[0]
        assert null_currency["currency"] == "USD"
        assert null_currency["usd_amount"] == 120.0


class TestCleanCustomersIntegration:
    def test_full_customer_cleaning(self):
        raw = pd.DataFrame(
            {
                "customer_id": [1, 1],
                "full_name": ["Alice", "Alice"],
                "email": [None, "alice@example.com"],
                "phone": ["+1 (555) 123-4567", "555-111-2222"],
                "signup_date": ["2023-01-01", "2023-06-01"],
            }
        )
        result = clean_customers(raw)
        assert len(result) == 1
        row = result.iloc[0]
        assert row["email"] == "alice@example.com"
        assert row["phone"] == "5551112222"
        assert row["signup_date"] == "2023-06-01"
