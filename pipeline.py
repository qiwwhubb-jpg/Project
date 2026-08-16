"""Prefect ETL pipeline: shopdata.db -> analytics.db."""

from __future__ import annotations

import logging
import re
import sqlite3
from pathlib import Path

import pandas as pd
from prefect import flow, get_run_logger, task

DEFAULT_SOURCE_DB = Path(__file__).parent / "shopdata.db"
DEFAULT_TARGET_DB = Path(__file__).parent / "analytics.db"
UNKNOWN_EMAIL = "unknown@domain.com"

logger = logging.getLogger(__name__)


def standardize_phone(phone: str | None) -> str | None:
    """Strip all non-numeric characters from a phone number."""
    if phone is None or (isinstance(phone, float) and pd.isna(phone)):
        return None
    digits = re.sub(r"\D", "", str(phone))
    return digits if digits else None


def fill_missing_email(email: str | None) -> str:
    """Replace empty or missing emails with a placeholder."""
    if email is None or (isinstance(email, float) and pd.isna(email)):
        return UNKNOWN_EMAIL
    cleaned = str(email).strip()
    return cleaned if cleaned else UNKNOWN_EMAIL


def deduplicate_customers(customers: pd.DataFrame) -> pd.DataFrame:
    """Keep the most recent signup_date record per customer_id."""
    if customers.empty:
        return customers.copy()

    df = customers.copy()
    df["signup_date"] = pd.to_datetime(df["signup_date"], errors="coerce")
    df = df.sort_values(["customer_id", "signup_date"], ascending=[True, False])
    deduped = df.drop_duplicates(subset="customer_id", keep="first").copy()
    deduped["signup_date"] = deduped["signup_date"].dt.strftime("%Y-%m-%d")
    return deduped.reset_index(drop=True)


def clean_customers(customers: pd.DataFrame) -> pd.DataFrame:
    """Apply all customer cleaning rules."""
    df = deduplicate_customers(customers)
    df["email"] = df["email"].apply(fill_missing_email)
    df["phone"] = df["phone"].apply(standardize_phone)
    return df


def filter_valid_orders(orders: pd.DataFrame) -> pd.DataFrame:
    """Remove orders with total_amount <= 0 (system errors)."""
    if orders.empty:
        return orders.copy()
    return orders[orders["total_amount"] > 0].copy().reset_index(drop=True)


def convert_to_usd(orders: pd.DataFrame, exchange_rates: pd.DataFrame) -> pd.DataFrame:
    """
    Convert order amounts to USD using daily exchange rates.

    Missing currency or unmatched rate defaults to USD (multiplier 1.0).
    """
    if orders.empty:
        result = orders.copy()
        result["usd_amount"] = pd.Series(dtype=float)
        return result

    df = orders.copy()
    rates = exchange_rates.copy()

    df["currency"] = df["currency"].where(
        df["currency"].notna() & (df["currency"].astype(str).str.strip() != ""),
        "USD",
    )
    rates = rates.rename(columns={"date": "order_date"})

    merged = df.merge(
        rates[["currency", "order_date", "rate_to_usd"]],
        on=["currency", "order_date"],
        how="left",
    )
    merged["rate_to_usd"] = merged["rate_to_usd"].fillna(1.0)
    merged.loc[merged["currency"] == "USD", "rate_to_usd"] = 1.0
    merged["usd_amount"] = (merged["total_amount"] * merged["rate_to_usd"]).round(2)
    return merged.drop(columns=["rate_to_usd"])


def clean_orders(orders: pd.DataFrame, exchange_rates: pd.DataFrame) -> pd.DataFrame:
    """Apply all order cleaning rules."""
    valid_orders = filter_valid_orders(orders)
    return convert_to_usd(valid_orders, exchange_rates)


@task(name="extract-customers", retries=1, retry_delay_seconds=5)
def extract_customers(source_db: Path) -> pd.DataFrame:
    """Read raw customer data from the source database."""
    log = get_run_logger()
    try:
        with sqlite3.connect(source_db) as conn:
            df = pd.read_sql("SELECT * FROM vw_raw_customers", conn)
        log.info("Extracted %d customer rows from %s", len(df), source_db)
        return df
    except sqlite3.Error as exc:
        log.error("Failed to extract customers: %s", exc)
        raise


@task(name="extract-orders", retries=1, retry_delay_seconds=5)
def extract_orders(source_db: Path) -> pd.DataFrame:
    """Read raw order data from the source database."""
    log = get_run_logger()
    try:
        with sqlite3.connect(source_db) as conn:
            df = pd.read_sql("SELECT * FROM vw_raw_orders", conn)
        log.info("Extracted %d order rows from %s", len(df), source_db)
        return df
    except sqlite3.Error as exc:
        log.error("Failed to extract orders: %s", exc)
        raise


@task(name="extract-exchange-rates", retries=1, retry_delay_seconds=5)
def extract_exchange_rates(source_db: Path) -> pd.DataFrame:
    """Read exchange rate data from the source database."""
    log = get_run_logger()
    try:
        with sqlite3.connect(source_db) as conn:
            df = pd.read_sql("SELECT * FROM vw_exchange_rates", conn)
        log.info("Extracted %d exchange-rate rows from %s", len(df), source_db)
        return df
    except sqlite3.Error as exc:
        log.error("Failed to extract exchange rates: %s", exc)
        raise


@task(name="transform-customers")
def transform_customers_task(customers: pd.DataFrame) -> pd.DataFrame:
    """Transform and clean customer records."""
    log = get_run_logger()
    try:
        cleaned = clean_customers(customers)
        removed = len(customers) - len(cleaned)
        log.info(
            "Transformed customers: %d rows in, %d rows out (%d duplicates removed)",
            len(customers),
            len(cleaned),
            removed,
        )
        return cleaned
    except Exception as exc:
        log.error("Customer transformation failed: %s", exc)
        raise


@task(name="transform-orders")
def transform_orders_task(
    orders: pd.DataFrame, exchange_rates: pd.DataFrame
) -> pd.DataFrame:
    """Transform and clean order records."""
    log = get_run_logger()
    try:
        cleaned = clean_orders(orders, exchange_rates)
        removed = len(orders) - len(cleaned)
        log.info(
            "Transformed orders: %d rows in, %d rows out (%d invalid amounts removed)",
            len(orders),
            len(cleaned),
            removed,
        )
        return cleaned
    except Exception as exc:
        log.error("Order transformation failed: %s", exc)
        raise


@task(name="load-analytics-db")
def load_analytics_db(
    customers: pd.DataFrame,
    orders: pd.DataFrame,
    target_db: Path,
) -> None:
    """Write cleaned data to the analytics database."""
    log = get_run_logger()
    dim_columns = ["customer_id", "full_name", "email", "phone", "signup_date"]
    fct_columns = [
        "order_id",
        "customer_id",
        "order_date",
        "total_amount",
        "currency",
        "status",
        "usd_amount",
    ]

    try:
        target_db.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(target_db) as conn:
            customers[dim_columns].to_sql(
                "dim_customers", conn, if_exists="replace", index=False
            )
            orders[fct_columns].to_sql(
                "fct_orders", conn, if_exists="replace", index=False
            )
        log.info(
            "Loaded %d customers and %d orders into %s",
            len(customers),
            len(orders),
            target_db,
        )
    except sqlite3.Error as exc:
        log.error("Database load failed, exporting CSV fallback: %s", exc)
        customers.to_csv("clean_customers.csv", index=False)
        orders.to_csv("clean_orders.csv", index=False)
        log.info("Exported clean_customers.csv and clean_orders.csv")
        raise


@flow(name="shopdata-etl-pipeline", log_prints=True)
def etl_pipeline(
    source_db: Path = DEFAULT_SOURCE_DB,
    target_db: Path = DEFAULT_TARGET_DB,
) -> None:
    """Orchestrate extract, transform, and load for shop analytics data."""
    log = get_run_logger()
    log.info("Starting ETL pipeline: %s -> %s", source_db, target_db)

    if not source_db.exists():
        raise FileNotFoundError(f"Source database not found: {source_db}")

    raw_customers = extract_customers(source_db)
    raw_orders = extract_orders(source_db)
    raw_rates = extract_exchange_rates(source_db)

    clean_customer_df = transform_customers_task(raw_customers)
    clean_order_df = transform_orders_task(raw_orders, raw_rates)

    load_analytics_db(clean_customer_df, clean_order_df, target_db)
    log.info("ETL pipeline completed successfully")


if __name__ == "__main__":
    etl_pipeline()
