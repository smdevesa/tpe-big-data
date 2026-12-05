CREATE KEYSPACE IF NOT EXISTS cloud_analytics
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Consulta 1: costos y requests diarios por organización y servicio en un rango de fechas.
CREATE TABLE IF NOT EXISTS cloud_analytics.usage_by_org_service_day (
  org_id text,
  service text,
  usage_date date,
  org_name text,
  daily_cost_usd double,
  requests double,
  cpu_hours double,
  storage_gb_hours double,
  genai_tokens bigint,
  carbon_kg double,
  events int,
  events_missing_value int,
  cost_robust_z double,
  is_cost_anomaly boolean,
  processed_at timestamp,
  PRIMARY KEY ((org_id, service), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);

-- Consulta 2: top-N servicios por costo acumulado en los 14 días que terminan en as_of_date.
CREATE TABLE IF NOT EXISTS cloud_analytics.top_services_14d (
  org_id text,
  as_of_date date,
  rank int,
  service text,
  cost_14d_usd double,
  days_with_usage int,
  window_start date,
  processed_at timestamp,
  PRIMARY KEY ((org_id, as_of_date), rank)
) WITH CLUSTERING ORDER BY (rank ASC);

-- Consulta 3: tickets críticos y tasa de SLA breach por día; una partición con todas las organizaciones.
CREATE TABLE IF NOT EXISTS cloud_analytics.support_daily (
  scope text,
  ticket_date date,
  tickets int,
  sla_breached int,
  sla_breach_rate double,
  critical_tickets int,
  critical_sla_breached int,
  critical_sla_breach_rate double,
  processed_at timestamp,
  PRIMARY KEY ((scope), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- Consulta 4: revenue mensual en USD con créditos, impuestos y tasa aplicada.
CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_org_month (
  org_id text,
  month date,
  currency text,
  invoices int,
  subtotal_usd decimal,
  credits_usd decimal,
  taxes_usd decimal,
  revenue_usd decimal,
  exchange_rate_applied decimal,
  exchange_rate_raw decimal,
  has_credit_note boolean,
  credits_missing boolean,
  fx_rate_corrected boolean,
  processed_at timestamp,
  PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- Consulta 5: tokens GenAI y costo estimado por día, solo los días con tokens.
CREATE TABLE IF NOT EXISTS cloud_analytics.genai_tokens_by_org_day (
  org_id text,
  usage_date date,
  org_name text,
  genai_tokens bigint,
  genai_cost_usd double,
  cost_per_1k_tokens double,
  events int,
  processed_at timestamp,
  PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);
