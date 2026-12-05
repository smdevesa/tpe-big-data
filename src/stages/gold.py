import json
import logging
from datetime import datetime, timezone

from pyspark.sql import functions as F

from src import config
from src.gold.marts import (
    ANOMALY_GRAIN, GENAI_GRAIN, REVENUE_GRAIN, TICKETS_GRAIN, billing_profile, cost_anomaly_mart, genai_tokens_by_org_date,
    revenue_by_org_month, tickets_by_org_date,
)
from src.gold.usage import ANOMALY_THRESHOLD, DECIMALS, GRAIN, anomalies_by_threshold, build_mart
from src.spark import get_spark

log = logging.getLogger(__name__)

MART = "org_daily_usage_by_service"
TOP_ANOMALIES = 10
SAMPLE_ROWS = 3
ANOMALY_COLUMNS = (*GRAIN, "daily_cost_usd", "cost_median_usd", "cost_mad_usd", "cost_robust_z", "events")


def _as_json(df):
    return [json.loads(row[0]) for row in df.select(F.to_json(F.struct("*"))).collect()]


def _check_grain(mart):
    repeated = mart.groupBy(*GRAIN).count().filter("count > 1").count()
    if repeated:
        raise RuntimeError(f"{MART}: {repeated} claves {GRAIN} repetidas")


def _reconcile(silver, mart, rows):
    source = silver.agg(
        F.sum("cost_usd_increment").alias("cost_usd"), F.sum("requests").alias("requests"), F.count("*").alias("events")
    ).first()
    target = mart.agg(
        F.sum("daily_cost_usd").alias("cost_usd"), F.sum("requests").alias("requests"), F.sum("events").alias("events")
    ).first()
    rounding_tolerance = rows * 0.5 * 10 ** -DECIMALS
    checks = {
        "cost_usd": abs(source["cost_usd"] - target["cost_usd"]) <= rounding_tolerance,
        "requests": abs(source["requests"] - target["requests"]) <= rounding_tolerance,
        "events": source["events"] == target["events"],
    }
    report = {
        name: {"silver": round(source[name], 2), "gold": round(target[name], 2), "ok": ok}
        for name, ok in checks.items()
    }
    if not all(checks.values()):
        raise RuntimeError(f"{MART}: no concilia con Silver {report}")
    return report


def _anomalies(mart):
    row = mart.agg(
        F.count_if("is_cost_anomaly").alias("total"),
        F.count_if(F.col("is_cost_anomaly") & (F.col("cost_robust_z") > 0)).alias("high"),
        F.count_if(F.col("is_cost_anomaly") & (F.col("cost_robust_z") < 0)).alias("low"),
        F.count_distinct(F.when(F.col("cost_robust_z").isNull(), F.struct("org_id", "service"))).alias("series_without_reference"),
    ).first().asDict()
    top = mart.filter("is_cost_anomaly").orderBy(F.desc(F.abs("cost_robust_z"))).limit(TOP_ANOMALIES)
    return {**row, "threshold": ANOMALY_THRESHOLD}, _as_json(top.select(*ANOMALY_COLUMNS))


def _series_profile(mart):
    days = mart.groupBy("org_id", "service").count()
    row = days.agg(
        F.count("*").alias("series"),
        F.min("count").alias("min"),
        F.percentile("count", 0.5).alias("median"),
        F.max("count").alias("max"),
    ).first()
    return row["series"], {"min": row["min"], "median": row["median"], "max": row["max"]}


def _example(mart):
    example = config.EVIDENCE_EXAMPLE
    rows = mart.filter(
        (F.col("org_id") == example["org_id"])
        & (F.col("usage_date") == F.lit(example["date"]).cast("date"))
        & (F.col("service") == example["service"])
    )
    return _as_json(rows.drop("processed_at"))


def _total(df, expression):
    value = df.agg(expression.alias("total")).first()["total"]
    return float(value) if value is not None else 0.0


def _publish(record, name, mart, grain, checks, partition_by=None):
    mart = mart.cache()
    rows = mart.count()
    repeated = mart.groupBy(*grain).count().filter("count > 1").count()
    if repeated:
        raise RuntimeError(f"{name}: {repeated} claves {grain} repetidas")

    reconciliation = {}
    for measure, (source, target) in checks.items():
        expected, actual = source(), target(mart)
        reconciliation[measure] = {"source": round(expected, 2), "gold": round(actual, 2), "ok": abs(expected - actual) < 0.01}
    if not all(check["ok"] for check in reconciliation.values()):
        raise RuntimeError(f"{name}: no concilia con su origen {reconciliation}")

    path = config.GOLD / name
    writer = mart.write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(str(path))
    record.output(path, rows)

    sample = _as_json(mart.orderBy(*grain).limit(SAMPLE_ROWS).drop("processed_at"))
    mart.unpersist()
    log.info(
        "%s: %d filas | concilia: %s",
        name, rows, ", ".join(f"{measure} {check['gold']}" for measure, check in reconciliation.items()),
    )
    return {"rows": rows, "grain": list(grain), "reconciliation": reconciliation, "sample": sample}


def _domain_marts(spark, record, usage, processed_at):
    billing = spark.read.parquet(str(config.SILVER / "billing_monthly"))
    tickets = spark.read.parquet(str(config.SILVER / "support_tickets"))
    record.input(config.SILVER / "billing_monthly")
    record.input(config.SILVER / "support_tickets")
    stamp = F.lit(processed_at).cast("timestamp")
    genai_usage = usage.filter(F.col("service") == "genai")

    marts = {
        "revenue_by_org_month": (
            revenue_by_org_month(billing), REVENUE_GRAIN, "month",
            {
                "revenue_usd": (lambda: _total(billing, F.sum("revenue_usd")), lambda m: _total(m, F.sum("revenue_usd"))),
                "invoices": (lambda: float(billing.count()), lambda m: _total(m, F.sum("invoices"))),
            },
        ),
        "tickets_by_org_date": (
            tickets_by_org_date(tickets), TICKETS_GRAIN, None,
            {
                "tickets": (lambda: float(tickets.count()), lambda m: _total(m, F.sum("tickets"))),
                "sla_breached": (lambda: _total(tickets, F.count_if("sla_breached")), lambda m: _total(m, F.sum("sla_breached"))),
            },
        ),
        "genai_tokens_by_org_date": (
            genai_tokens_by_org_date(usage), GENAI_GRAIN, None,
            {"genai_tokens": (lambda: _total(genai_usage, F.sum("genai_tokens")), lambda m: _total(m, F.sum("genai_tokens")))},
        ),
        "cost_anomaly_mart": (
            cost_anomaly_mart(usage), ANOMALY_GRAIN, None,
            {
                "rows": (lambda: float(usage.filter(F.col("cost_robust_z").isNotNull()).count()), lambda m: float(m.count())),
                "anomalies": (lambda: _total(usage, F.count_if("is_cost_anomaly")), lambda m: _total(m, F.count_if("is_cost_anomaly"))),
            },
        ),
    }
    published = {
        name: _publish(record, name, df.withColumn("processed_at", stamp), grain, checks, partition_by)
        for name, (df, grain, partition_by, checks) in marts.items()
    }
    profile = billing_profile(billing, usage)
    published["revenue_by_org_month"]["billing_profile"] = profile
    log.info(
        "facturación: %s | %d orgs con más de una moneda | %d facturas sin uso | correlación subtotal-uso %.2f",
        ", ".join(f"{currency} {p['invoices']} facturas, {p['total_before_fx']} -> {p['revenue_usd']} USD"
                  for currency, p in sorted(profile["by_currency"].items())),
        profile["orgs_with_several_currencies"], profile["invoices_without_usage"], profile["subtotal_vs_usage_correlation"],
    )
    return published


def run(record):
    spark = get_spark()
    silver_path = config.SILVER / "usage_events"
    mart_path = config.GOLD / MART
    processed_at = datetime.now(timezone.utc).replace(microsecond=0)

    silver = spark.read.parquet(str(silver_path))
    mart = build_mart(silver, processed_at).cache()
    rows = mart.count()

    _check_grain(mart)
    reconciliation = _reconcile(silver, mart, rows)
    mart.repartition("usage_date").write.mode("overwrite").partitionBy("usage_date").parquet(str(mart_path))

    series, days_per_series = _series_profile(mart)
    anomalies, top = _anomalies(mart)
    sensitivity = anomalies_by_threshold(mart)
    example = _example(mart)
    orgs = mart.select("org_id").distinct().count()
    sample = _as_json(mart.orderBy(*GRAIN).limit(SAMPLE_ROWS).drop("processed_at"))

    record.input(silver_path)
    record.output(mart_path, rows)

    log.info(
        "%s: %d filas (%d orgs, %d series de %s-%s días) | concilia con Silver: %.2f USD, %.0f requests, %d eventos",
        MART, rows, orgs, series, days_per_series["min"], days_per_series["max"],
        reconciliation["cost_usd"]["gold"], reconciliation["requests"]["gold"], reconciliation["events"]["gold"],
    )
    log.info(
        "anomalías de costo (|z| > %.1f): %d días (%d altos, %d bajos), %d series sin referencia",
        ANOMALY_THRESHOLD, anomalies["total"], anomalies["high"], anomalies["low"], anomalies["series_without_reference"],
    )
    log.info(
        "sensibilidad del umbral: %s",
        ", ".join(f"|z| > {row['threshold']}: {row['anomalies']} ({row['pct_of_scored_days']} %)" for row in sensitivity),
    )
    if example:
        log.info(
            "ejemplo %s: %.4f USD, %s requests, %d eventos, %d sin value",
            tuple(config.EVIDENCE_EXAMPLE.values()), example[0]["daily_cost_usd"], example[0].get("requests"),
            example[0]["events"], example[0]["events_missing_value"],
        )
    else:
        log.warning("ejemplo %s: no existe en el mart", tuple(config.EVIDENCE_EXAMPLE.values()))

    domain_marts = _domain_marts(spark, record, mart, processed_at)
    mart.unpersist()

    record.extra.update({
        "rows": rows,
        "orgs": orgs,
        "series": series,
        "days_per_series": days_per_series,
        "processed_at": processed_at.isoformat(),
        "reconciliation": reconciliation,
        "anomalies": anomalies,
        "threshold_sensitivity": sensitivity,
        "top_anomalies": top,
        "example": example,
        "sample": sample,
        "marts": domain_marts,
    })
