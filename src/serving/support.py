from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CRITICAL = "critical"
SCOPE_ALL = "all"
WINDOW_DAYS = 30
COUNTS = ("tickets", "sla_breached", "critical_tickets", "critical_sla_breached")


def _rate(numerator, denominator):
    return F.when(F.col(denominator) > 0, F.round(F.col(numerator) / F.col(denominator), 4))


def support_daily(tickets_mart: DataFrame) -> DataFrame:
    is_critical = F.col("severity") == CRITICAL
    daily = tickets_mart.groupBy("ticket_date").agg(
        F.sum("tickets").alias("tickets"),
        F.sum("sla_breached").alias("sla_breached"),
        F.sum(F.when(is_critical, F.col("tickets")).otherwise(0)).alias("critical_tickets"),
        F.sum(F.when(is_critical, F.col("sla_breached")).otherwise(0)).alias("critical_sla_breached"),
    )
    calendar = tickets_mart.agg(
        F.explode(F.sequence(F.min("ticket_date"), F.max("ticket_date"))).alias("ticket_date")
    )
    return (
        calendar.join(daily, "ticket_date", "left")
        .fillna(0, subset=list(COUNTS))
        .withColumns({count: F.col(count).cast("int") for count in COUNTS})
        .withColumn("sla_breach_rate", _rate("sla_breached", "tickets"))
        .withColumn("critical_sla_breach_rate", _rate("critical_sla_breached", "critical_tickets"))
        .withColumn("scope", F.lit(SCOPE_ALL))
    )
