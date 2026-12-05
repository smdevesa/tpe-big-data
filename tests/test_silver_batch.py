import hashlib
from datetime import date
from decimal import Decimal

from src.silver.batch import (
    RESOLVED_BEFORE_CREATED, conform_billing, conform_marketing_touches, conform_nps_surveys, conform_support_tickets,
    conform_users,
)

SNAPSHOT = date(2026, 11, 29)
TICKETS_SCHEMA = (
    "ticket_id string, org_id string, category string, severity string, created_at date, resolved_at date, "
    "csat double, sla_breached boolean, ingest_date date"
)
BILLING_SCHEMA = (
    "invoice_id string, org_id string, month date, subtotal decimal(12,2), credits decimal(12,2), "
    "taxes decimal(12,2), currency string, exchange_rate_to_usd decimal(12,6)"
)


def ticket(ticket_id="tkt_1", severity="critical", created=date(2025, 8, 1), resolved=date(2025, 8, 3), csat=4.0):
    return (ticket_id, "org_1", "billing", severity, created, resolved, csat, False, SNAPSHOT)


def invoice(invoice_id="inv_1", subtotal="100.00", credits="10.00", taxes="21.00", currency="ARS", rate="0.001500"):
    return (
        invoice_id, "org_1", date(2025, 7, 1), Decimal(subtotal), None if credits is None else Decimal(credits),
        Decimal(taxes), currency, Decimal(rate),
    )


def by_id(df, key):
    return {row[key]: row for row in df.collect()}


def test_csat_outside_one_to_five_becomes_null_with_flag(spark):
    raw = spark.createDataFrame([ticket("ok", csat=5.0), ticket("zero", csat=0.0), ticket("seven", csat=7.0),
                                 ticket("none", csat=None)], TICKETS_SCHEMA)

    rows = by_id(conform_support_tickets(raw).rows, "ticket_id")

    assert (rows["ok"]["csat"], rows["ok"]["csat_out_of_range"]) == (5.0, False)
    assert (rows["zero"]["csat"], rows["zero"]["csat_raw"], rows["zero"]["csat_out_of_range"]) == (None, 0.0, True)
    assert (rows["seven"]["csat"], rows["seven"]["csat_out_of_range"]) == (None, True)
    assert (rows["none"]["csat"], rows["none"]["csat_out_of_range"]) == (None, False)


def test_ticket_without_resolution_is_open_and_resolution_days_are_counted(spark):
    raw = spark.createDataFrame([ticket("closed"), ticket("open", resolved=None)], TICKETS_SCHEMA)

    rows = by_id(conform_support_tickets(raw).rows, "ticket_id")

    assert (rows["closed"]["is_open"], rows["closed"]["resolution_days"]) == (False, 2)
    assert (rows["open"]["is_open"], rows["open"]["resolution_days"]) == (True, None)


def test_ticket_resolved_before_creation_goes_to_quarantine(spark):
    raw = spark.createDataFrame([ticket("ok"), ticket("bad", resolved=date(2025, 7, 30))], TICKETS_SCHEMA)

    result = conform_support_tickets(raw)

    assert [row["ticket_id"] for row in result.rows.collect()] == ["ok"]
    assert [(row["ticket_id"], row["reason"]) for row in result.rejected.collect()] == [("bad", RESOLVED_BEFORE_CREATED)]


def test_severity_is_normalized(spark):
    raw = spark.createDataFrame([ticket(severity=" Critical ")], TICKETS_SCHEMA)

    assert conform_support_tickets(raw).rows.first()["severity"] == "critical"


def test_revenue_applies_credits_taxes_and_invoice_rate(spark):
    raw = spark.createDataFrame([invoice(subtotal="1000.00", credits="100.00", taxes="210.00", currency="EUR",
                                         rate="1.100000")], BILLING_SCHEMA)

    row = conform_billing(raw).first()

    assert row["subtotal_usd"] == Decimal("1100.00")
    assert row["credits_usd"] == Decimal("110.00")
    assert row["taxes_usd"] == Decimal("231.00")
    assert row["revenue_usd"] == Decimal("1221.00")
    assert row["fx_rate_corrected"] is False


def test_usd_invoices_use_rate_one_and_keep_the_original(spark):
    raw = spark.createDataFrame([invoice(subtotal="100.00", credits="0.00", taxes="0.00", currency="USD",
                                         rate="0.900000")], BILLING_SCHEMA)

    row = conform_billing(raw).first()

    assert row["exchange_rate_applied"] == Decimal("1.000000")
    assert row["exchange_rate_raw"] == Decimal("0.900000")
    assert row["fx_rate_corrected"] is True
    assert row["revenue_usd"] == Decimal("100.00")


def test_usd_invoice_with_rate_one_is_not_flagged(spark):
    raw = spark.createDataFrame([invoice(currency="usd", rate="1.000000")], BILLING_SCHEMA)

    row = conform_billing(raw).first()

    assert (row["currency"], row["fx_rate_corrected"]) == ("USD", False)


def test_missing_credits_count_as_zero_with_flag(spark):
    raw = spark.createDataFrame([invoice(subtotal="100.00", credits=None, taxes="20.00", currency="USD", rate="1.0")],
                                BILLING_SCHEMA)

    row = conform_billing(raw).first()

    assert (row["credits"], row["credits_missing"], row["revenue_usd"]) == (Decimal("0.00"), True, Decimal("120.00"))


def test_negative_subtotal_is_kept_as_credit_note(spark):
    raw = spark.createDataFrame([invoice(subtotal="-50.00", credits="0.00", taxes="0.00", currency="USD", rate="1.0")],
                                BILLING_SCHEMA)

    row = conform_billing(raw).first()

    assert (row["credit_note"], row["revenue_usd"]) == (True, Decimal("-50.00"))


def test_user_email_is_replaced_by_its_hash(spark):
    raw = spark.createDataFrame(
        [("user_1", "org_1", " Ana@Example.com ", "developer", True, date(2025, 7, 1), date(2025, 6, 1), SNAPSHOT)],
        "user_id string, org_id string, email string, role string, active boolean, created_at date, "
        "last_login date, ingest_date date",
    )

    row = conform_users(raw).first()

    assert "email" not in row.asDict()
    assert row["email_hash"] == hashlib.sha256(b"ana@example.com").hexdigest()
    assert row["login_before_creation"] is True


def test_nps_keeps_the_index_scale_and_nulls_impossible_scores(spark):
    raw = spark.createDataFrame(
        [("org_1", date(2025, 7, 1), -16.0, None, SNAPSHOT), ("org_2", date(2025, 7, 1), 120.0, None, SNAPSHOT)],
        "org_id string, survey_date date, nps_score double, comment string, ingest_date date",
    )

    rows = by_id(conform_nps_surveys(raw), "org_id")

    assert (rows["org_1"]["nps_score"], rows["org_1"]["nps_out_of_range"]) == (-16.0, False)
    assert (rows["org_2"]["nps_score"], rows["org_2"]["nps_out_of_range"]) == (None, True)


def test_conversion_without_click_is_flagged(spark):
    raw = spark.createDataFrame(
        [("mkt_1", "org_1", "welcome", "email", date(2025, 7, 1), False, True, SNAPSHOT),
         ("mkt_2", "org_1", "welcome", "email", date(2025, 7, 1), True, True, SNAPSHOT)],
        "touch_id string, org_id string, campaign string, channel string, timestamp date, clicked boolean, "
        "converted boolean, ingest_date date",
    )

    rows = by_id(conform_marketing_touches(raw), "touch_id")

    assert rows["mkt_1"]["converted_without_click"] is True
    assert rows["mkt_2"]["converted_without_click"] is False
    assert rows["mkt_1"]["touch_date"] == date(2025, 7, 1)
