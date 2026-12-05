from datetime import date
from decimal import Decimal

from src.gold.marts import cost_anomaly_mart, genai_tokens_by_org_date, revenue_by_org_month, tickets_by_org_date

DAY = date(2025, 8, 17)
TICKETS_SCHEMA = (
    "ticket_id string, org_id string, severity string, created_at date, sla_breached boolean, is_open boolean, "
    "csat double"
)
BILLING_SCHEMA = (
    "org_id string, month date, currency string, subtotal_usd decimal(14,2), credits_usd decimal(14,2), "
    "taxes_usd decimal(14,2), revenue_usd decimal(14,2), exchange_rate_applied decimal(12,6), "
    "exchange_rate_raw decimal(12,6), credit_note boolean, credits_missing boolean, fx_rate_corrected boolean"
)
USAGE_SCHEMA = (
    "usage_date date, org_id string, org_name string, service string, daily_cost_usd double, genai_tokens bigint, "
    "events long, cost_median_usd double, cost_mad_usd double, cost_robust_z double, is_cost_anomaly boolean, "
    "series_days long"
)


def ticket(ticket_id, severity="critical", breached=False, is_open=False, csat=None, org_id="org_1", day=DAY):
    return (ticket_id, org_id, severity, day, breached, is_open, csat)


def usage(service="genai", cost=10.0, tokens=2000, z=1.0, anomaly=False, day=DAY, org_id="org_1"):
    return (day, org_id, "Nova Tech", service, cost, tokens, 3, 8.0, 2.0, z, anomaly, 30)


def test_tickets_are_counted_by_org_day_and_severity(spark):
    tickets = spark.createDataFrame([
        ticket("t1", breached=True, csat=4.0),
        ticket("t2", csat=2.0),
        ticket("t3", is_open=True),
        ticket("t4", severity="low"),
    ], TICKETS_SCHEMA)

    rows = {row["severity"]: row for row in tickets_by_org_date(tickets).collect()}

    critical = rows["critical"]
    assert (critical["tickets"], critical["sla_breached"], critical["open_tickets"]) == (3, 1, 1)
    assert critical["sla_breach_rate"] == 0.3333
    assert (critical["csat_avg"], critical["csat_responses"]) == (3.0, 2)
    assert rows["low"]["tickets"] == 1


def test_csat_average_is_null_without_responses(spark):
    tickets = spark.createDataFrame([ticket("t1")], TICKETS_SCHEMA)

    row = tickets_by_org_date(tickets).first()

    assert (row["csat_avg"], row["csat_responses"]) == (None, 0)


def test_revenue_mart_has_one_row_per_org_and_month_with_flags(spark):
    billing = spark.createDataFrame([
        ("org_1", date(2025, 7, 1), "USD", Decimal("100.00"), Decimal("0.00"), Decimal("21.00"), Decimal("121.00"),
         Decimal("1"), Decimal("0.95"), False, True, True),
        ("org_1", date(2025, 8, 1), "ARS", Decimal("-1.50"), Decimal("0.00"), Decimal("0.30"), Decimal("-1.20"),
         Decimal("0.0015"), Decimal("0.0015"), True, False, False),
    ], BILLING_SCHEMA)

    rows = {row["month"]: row for row in revenue_by_org_month(billing).collect()}

    july, august = rows[date(2025, 7, 1)], rows[date(2025, 8, 1)]
    assert (july["revenue_usd"], july["invoices"], july["currency"]) == (Decimal("121.00"), 1, "USD")
    assert (july["fx_rate_corrected"], july["credits_missing"], july["has_credit_note"]) == (True, True, False)
    assert (august["revenue_usd"], august["has_credit_note"]) == (Decimal("-1.20"), True)


def test_two_invoices_in_a_month_are_added_without_a_single_rate(spark):
    invoice = ("org_1", date(2025, 7, 1), "USD", Decimal("10.00"), Decimal("0.00"), Decimal("0.00"), Decimal("10.00"),
               Decimal("1"), Decimal("1"), False, False, False)
    euro = invoice[:2] + ("EUR",) + invoice[3:7] + (Decimal("1.1"), Decimal("1.1")) + invoice[9:]
    billing = spark.createDataFrame([invoice, euro], BILLING_SCHEMA)

    row = revenue_by_org_month(billing).first()

    assert (row["revenue_usd"], row["invoices"], row["currency"]) == (Decimal("20.00"), 2, "EUR,USD")
    assert row["exchange_rate_applied"] is None


def test_genai_mart_keeps_only_days_with_tokens(spark):
    mart = spark.createDataFrame([
        usage(tokens=2000, cost=10.0),
        usage(tokens=None, day=date(2025, 7, 1)),
        usage(service="compute", tokens=None),
    ], USAGE_SCHEMA)

    rows = genai_tokens_by_org_date(mart).collect()

    assert len(rows) == 1
    assert (rows[0]["genai_tokens"], rows[0]["genai_cost_usd"], rows[0]["cost_per_1k_tokens"]) == (2000, 10.0, 5.0)


def test_anomaly_mart_labels_the_direction_and_skips_series_without_reference(spark):
    mart = spark.createDataFrame([
        usage(service="compute", z=5.0, anomaly=True),
        usage(service="storage", z=-4.0, anomaly=True),
        usage(service="network", z=1.0, anomaly=False),
        usage(service="database", z=None, anomaly=False),
    ], USAGE_SCHEMA)

    rows = {row["service"]: row["direction"] for row in cost_anomaly_mart(mart).collect()}

    assert rows == {"compute": "high", "storage": "low", "network": None}
