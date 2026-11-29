from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.silver.batch import MONEY

REVENUE_GRAIN = ("org_id", "month")
TICKETS_GRAIN = ("org_id", "ticket_date", "severity")
GENAI_GRAIN = ("org_id", "usage_date")
ANOMALY_GRAIN = ("org_id", "usage_date", "service")
RATE_DECIMALS = 4


def _rate(numerator, denominator):
    return F.when(F.col(denominator) > 0, F.round(F.col(numerator) / F.col(denominator), RATE_DECIMALS))


def revenue_by_org_month(billing: DataFrame) -> DataFrame:
    single_invoice = F.count("*") == 1
    return billing.groupBy(*REVENUE_GRAIN).agg(
        *[F.sum(amount).cast(MONEY).alias(amount) for amount in ("subtotal_usd", "credits_usd", "taxes_usd", "revenue_usd")],
        F.count("*").cast("int").alias("invoices"),
        F.array_join(F.sort_array(F.collect_set("currency")), ",").alias("currency"),
        F.when(single_invoice, F.first("exchange_rate_applied")).alias("exchange_rate_applied"),
        F.when(single_invoice, F.first("exchange_rate_raw")).alias("exchange_rate_raw"),
        F.bool_or("credit_note").alias("has_credit_note"),
        F.bool_or("credits_missing").alias("credits_missing"),
        F.bool_or("fx_rate_corrected").alias("fx_rate_corrected"),
    )


def tickets_by_org_date(tickets: DataFrame) -> DataFrame:
    return (
        tickets.withColumnRenamed("created_at", "ticket_date")
        .groupBy(*TICKETS_GRAIN)
        .agg(
            F.count("*").cast("int").alias("tickets"),
            F.count_if("sla_breached").cast("int").alias("sla_breached"),
            F.count_if("is_open").cast("int").alias("open_tickets"),
            F.count("csat").cast("int").alias("csat_responses"),
            F.round(F.avg("csat"), 2).alias("csat_avg"),
        )
        .withColumn("sla_breach_rate", _rate("sla_breached", "tickets"))
    )


def genai_tokens_by_org_date(usage: DataFrame) -> DataFrame:
    return (
        usage.filter((F.col("service") == "genai") & F.col("genai_tokens").isNotNull())
        .select(
            *GENAI_GRAIN,
            "org_name",
            "genai_tokens",
            F.col("daily_cost_usd").alias("genai_cost_usd"),
            "events",
        )
        .withColumn(
            "cost_per_1k_tokens",
            F.when(F.col("genai_tokens") > 0, F.round(1000 * F.col("genai_cost_usd") / F.col("genai_tokens"), 6)),
        )
    )


def cost_anomaly_mart(usage: DataFrame) -> DataFrame:
    return usage.filter(F.col("cost_robust_z").isNotNull()).select(
        *ANOMALY_GRAIN,
        "org_name",
        "daily_cost_usd",
        "cost_median_usd",
        "cost_mad_usd",
        "cost_robust_z",
        "is_cost_anomaly",
        F.when(F.col("is_cost_anomaly"), F.when(F.col("cost_robust_z") > 0, "high").otherwise("low")).alias("direction"),
        F.col("series_days").cast("int").alias("series_days"),
    )


def billing_profile(billing: DataFrame, usage: DataFrame) -> dict:
    by_currency = billing.groupBy("currency").agg(
        F.count("*").alias("invoices"),
        F.round(F.avg("subtotal"), 2).alias("avg_subtotal"),
        F.round(F.sum(F.col("subtotal") - F.col("credits") + F.col("taxes")), 2).alias("total_before_fx"),
        F.round(F.sum("revenue_usd"), 2).alias("revenue_usd"),
    )
    monthly_usage = usage.groupBy("org_id", F.trunc("usage_date", "month").alias("month")).agg(
        F.sum("daily_cost_usd").alias("usage_cost_usd")
    )
    with_usage = billing.join(monthly_usage, ["org_id", "month"])
    return {
        "by_currency": {row["currency"]: {k: float(v) if k != "invoices" else v for k, v in row.asDict().items() if k != "currency"}
                        for row in by_currency.collect()},
        "orgs_with_several_currencies": billing.groupBy("org_id").agg(F.count_distinct("currency").alias("n")).filter("n > 1").count(),
        "invoices_without_usage": billing.count() - with_usage.count(),
        "subtotal_vs_usage_correlation": round(with_usage.stat.corr("subtotal", "usage_cost_usd"), 4),
    }
