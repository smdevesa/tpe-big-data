from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.silver.masters import latest_snapshot

CSAT_RANGE = (1.0, 5.0)
NPS_RANGE = (-100.0, 100.0)
BASE_CURRENCY = "USD"
MONEY = "decimal(14,2)"
RESOLVED_BEFORE_CREATED = "resolved_before_created"

TICKET_FLAGS = ("csat_out_of_range", "is_open")
BILLING_FLAGS = ("credits_missing", "credit_note", "fx_rate_corrected")
USER_FLAGS = ("login_before_creation",)
NPS_FLAGS = ("nps_out_of_range",)
MARKETING_FLAGS = ("converted_without_click",)


@dataclass
class Conformed:
    rows: DataFrame
    rejected: DataFrame


def _out_of_range(column: Column, bounds) -> Column:
    low, high = bounds
    return column.isNotNull() & ~column.between(low, high)


def conform_support_tickets(bronze: DataFrame) -> Conformed:
    tickets = (
        latest_snapshot(bronze)
        .withColumn("severity", F.lower(F.trim("severity")))
        .withColumn("category", F.lower(F.trim("category")))
        .withColumn("csat_raw", F.col("csat"))
        .withColumn("csat_out_of_range", _out_of_range(F.col("csat"), CSAT_RANGE))
        .withColumn("csat", F.when(~F.col("csat_out_of_range"), F.col("csat")))
        .withColumn("is_open", F.col("resolved_at").isNull())
        .withColumn("resolution_days", F.datediff("resolved_at", "created_at"))
    )
    resolved_before_created = F.coalesce(F.col("resolution_days") < 0, F.lit(False))
    return Conformed(
        rows=tickets.filter(~resolved_before_created),
        rejected=tickets.filter(resolved_before_created).withColumn("reason", F.lit(RESOLVED_BEFORE_CREATED)),
    )


def _in_usd(amount: str) -> Column:
    return F.round(F.col(amount) * F.col("exchange_rate_applied"), 2).cast(MONEY)


def conform_billing(bronze: DataFrame) -> DataFrame:
    is_base_currency = F.upper(F.trim("currency")) == BASE_CURRENCY
    return (
        bronze.withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("credits_missing", F.col("credits").isNull())
        .withColumn("credits", F.coalesce("credits", F.lit(0).cast("decimal(12,2)")))
        .withColumn("credit_note", F.col("subtotal") < 0)
        .withColumn("exchange_rate_raw", F.col("exchange_rate_to_usd"))
        .withColumn("fx_rate_corrected", is_base_currency & (F.col("exchange_rate_raw") != 1))
        .withColumn(
            "exchange_rate_applied",
            F.when(is_base_currency, F.lit(1).cast("decimal(12,6)")).otherwise(F.col("exchange_rate_raw")),
        )
        .withColumn("subtotal_usd", _in_usd("subtotal"))
        .withColumn("credits_usd", _in_usd("credits"))
        .withColumn("taxes_usd", _in_usd("taxes"))
        .withColumn(
            "revenue_usd",
            F.round((F.col("subtotal") - F.col("credits") + F.col("taxes")) * F.col("exchange_rate_applied"), 2).cast(MONEY),
        )
        .drop("exchange_rate_to_usd")
    )


def conform_users(bronze: DataFrame) -> DataFrame:
    return (
        latest_snapshot(bronze)
        .withColumn("email_hash", F.sha2(F.lower(F.trim("email")), 256))
        .withColumn("login_before_creation", F.coalesce(F.col("last_login") < F.col("created_at"), F.lit(False)))
        .drop("email")
    )


def conform_nps_surveys(bronze: DataFrame) -> DataFrame:
    return (
        latest_snapshot(bronze)
        .withColumn("nps_out_of_range", _out_of_range(F.col("nps_score"), NPS_RANGE))
        .withColumn("nps_score", F.when(~F.col("nps_out_of_range"), F.col("nps_score")))
    )


def conform_marketing_touches(bronze: DataFrame) -> DataFrame:
    return (
        latest_snapshot(bronze)
        .withColumnRenamed("timestamp", "touch_date")
        .withColumn("converted_without_click", F.col("converted") & ~F.col("clicked"))
    )
