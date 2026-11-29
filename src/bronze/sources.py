from dataclasses import dataclass, field

INGEST_DATE = "ingest_date"


@dataclass(frozen=True)
class BatchSource:
    name: str
    keys: tuple[str, ...]
    columns: tuple[str, ...]
    types: dict[str, str] = field(default_factory=dict)
    partition_by: str = INGEST_DATE

    @property
    def file_name(self):
        return f"{self.name}.csv"

    @property
    def required(self):
        if self.partition_by == INGEST_DATE:
            return self.keys
        return (*self.keys, self.partition_by)


CUSTOMERS_ORGS = BatchSource(
    name="customers_orgs",
    keys=("org_id",),
    columns=(
        "org_id", "org_name", "industry", "hq_region", "plan_tier", "is_enterprise",
        "signup_date", "sales_rep", "lifecycle_stage", "marketing_source", "nps_score",
    ),
    types={"is_enterprise": "boolean", "signup_date": "date", "nps_score": "double"},
)

USERS = BatchSource(
    name="users",
    keys=("user_id",),
    columns=("user_id", "org_id", "email", "role", "active", "created_at", "last_login"),
    types={"active": "boolean", "created_at": "date", "last_login": "date"},
)

RESOURCES = BatchSource(
    name="resources",
    keys=("resource_id",),
    columns=("resource_id", "org_id", "service", "region", "created_at", "state", "tags_json"),
    types={"created_at": "date"},
)

BILLING_MONTHLY = BatchSource(
    name="billing_monthly",
    keys=("invoice_id",),
    columns=(
        "invoice_id", "org_id", "month", "subtotal", "credits", "taxes", "currency", "exchange_rate_to_usd",
    ),
    types={
        "month": "date",
        "subtotal": "decimal(12,2)",
        "credits": "decimal(12,2)",
        "taxes": "decimal(12,2)",
        "exchange_rate_to_usd": "decimal(12,6)",
    },
    partition_by="month",
)

SUPPORT_TICKETS = BatchSource(
    name="support_tickets",
    keys=("ticket_id",),
    columns=("ticket_id", "org_id", "category", "severity", "created_at", "resolved_at", "csat", "sla_breached"),
    types={"created_at": "date", "resolved_at": "date", "csat": "double", "sla_breached": "boolean"},
)

MARKETING_TOUCHES = BatchSource(
    name="marketing_touches",
    keys=("touch_id",),
    columns=("touch_id", "org_id", "campaign", "channel", "timestamp", "clicked", "converted"),
    types={"timestamp": "date", "clicked": "boolean", "converted": "boolean"},
)

NPS_SURVEYS = BatchSource(
    name="nps_surveys",
    keys=("org_id", "survey_date"),
    columns=("org_id", "survey_date", "nps_score", "comment"),
    types={"survey_date": "date", "nps_score": "double"},
)

BATCH_SOURCES = (
    CUSTOMERS_ORGS, USERS, RESOURCES, BILLING_MONTHLY, SUPPORT_TICKETS, MARKETING_TOUCHES, NPS_SURVEYS,
)
