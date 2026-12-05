import json
import re
from datetime import date, timedelta

from pyspark.sql import functions as F

from src import config
from src.serving.cassandra import connect, read_named_queries
from src.serving.support import SCOPE_ALL
from src.serving.support import WINDOW_DAYS as SUPPORT_WINDOW_DAYS
from src.spark import get_spark
from src.stages.serving import format_results, run_query

SAMPLE_ROWS = 5
STAGE_START = re.compile(r"etapa (\w+): inicio")
STAGE_RESULT = re.compile(
    r"landing -> |archivos, |bronze -> |filas en Silver|filas \(|filas \| concilia|anomalías de costo|en Cassandra|Consulta \d"
)


def pipeline_summary(run_log=config.EVIDENCE / "corrida_1" / "run.log"):
    lines = []
    for line in run_log.read_text(encoding="utf-8").splitlines():
        message = line.split("|", 3)[-1].strip()
        started = STAGE_START.search(message)
        if started:
            lines.append(f"\n{started.group(1)}")
        elif STAGE_RESULT.search(message):
            lines.append(f"  {message}")
    return "\n".join(lines).strip()


def runs_comparison(evidence_dir=config.EVIDENCE):
    result = json.loads((evidence_dir / "idempotency.json").read_text(encoding="utf-8"))
    rows = [
        {"zona": zone, "medida": measure, "corrida_1": value, "corrida_2": result["second"][zone][measure]}
        for zone, values in result["first"].items()
        for measure, value in values.items()
    ]
    return result["result"], result["checks"], rows


def organizations(limit=10):
    usage = get_spark().read.parquet(str(config.GOLD / "org_daily_usage_by_service"))
    return (
        usage.groupBy("org_id", "org_name")
        .agg(
            F.round(F.sum("daily_cost_usd"), 2).alias("costo_usd"),
            F.count_distinct("service").alias("servicios"),
            F.count_if((F.col("service") == "genai") & F.col("genai_tokens").isNotNull()).alias("dias_genai"),
            F.min("usage_date").alias("desde"),
            F.max("usage_date").alias("hasta"),
        )
        .orderBy(F.desc("costo_usd"))
        .limit(limit)
    )


def queries(org_id, service, since, until, as_of, top_n, tickets_until):
    params = [
        (org_id, service, date.fromisoformat(since), date.fromisoformat(until)),
        (org_id, date.fromisoformat(as_of), top_n),
        (SCOPE_ALL, date.fromisoformat(tickets_until) - timedelta(days=SUPPORT_WINDOW_DAYS - 1), date.fromisoformat(tickets_until)),
        (org_id,),
        (org_id, date.fromisoformat(since), date.fromisoformat(until)),
    ]
    named = read_named_queries(config.CQL_DIR / "queries.cql", config.CASSANDRA_KEYSPACE)
    cluster, session = connect(config.CASSANDRA_HOST)
    try:
        return format_results([run_query(session, name, cql, values) for (name, cql), values in zip(named, params, strict=True)])
    finally:
        cluster.shutdown()


def quality_samples(limit=SAMPLE_ROWS):
    spark = get_spark()
    flagged = spark.read.parquet(str(config.QUARANTINE / "silver_usage_events")).filter(F.col("action") == "flagged")
    tickets = spark.read.parquet(str(config.SILVER / "support_tickets")).filter("csat_out_of_range")
    billing = spark.read.parquet(str(config.SILVER / "billing_monthly")).filter("fx_rate_corrected OR credit_note")
    return {
        "costos negativos en quarantine (flagged)": flagged.select(
            "action",
            "reason",
            *[F.get_json_object("raw", f"$.{field}").alias(field) for field in ("event_id", "org_id", "service", "cost_usd_increment")],
        ).limit(limit),
        "tickets con CSAT fuera de 1-5": tickets.select(
            "ticket_id", "org_id", "severity", "csat_raw", "csat", "csat_out_of_range"
        ).limit(limit),
        "facturas con tasa de USD corregida o nota de crédito": billing.select(
            "invoice_id", "org_id", "month", "currency", "subtotal", "exchange_rate_raw", "exchange_rate_applied",
            "revenue_usd", "fx_rate_corrected", "credit_note",
        ).limit(limit),
    }
