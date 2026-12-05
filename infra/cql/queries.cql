-- Consulta 1: costos y requests diarios por organización y servicio en un rango de fechas.
SELECT usage_date, daily_cost_usd, requests, events, events_missing_value, is_cost_anomaly, cost_robust_z
FROM cloud_analytics.usage_by_org_service_day
WHERE org_id = ? AND service = ? AND usage_date >= ? AND usage_date <= ?;

-- Consulta 2: top-N servicios por costo acumulado en los últimos 14 días para una organización.
SELECT rank, service, cost_14d_usd, days_with_usage, window_start, as_of_date
FROM cloud_analytics.top_services_14d
WHERE org_id = ? AND as_of_date = ?
LIMIT ?;

-- Consulta 3: evolución de tickets críticos y tasa de SLA breach por día durante los últimos 30 días.
SELECT ticket_date, critical_tickets, critical_sla_breached, critical_sla_breach_rate, tickets, sla_breached, sla_breach_rate
FROM cloud_analytics.support_daily
WHERE scope = ? AND ticket_date >= ? AND ticket_date <= ?;

-- Consulta 4: revenue mensual con créditos e impuestos aplicados, normalizado a USD.
SELECT month, currency, exchange_rate_applied, subtotal_usd, credits_usd, taxes_usd, revenue_usd, has_credit_note, fx_rate_corrected
FROM cloud_analytics.revenue_by_org_month
WHERE org_id = ?;

-- Consulta 5: tokens GenAI y costo estimado por día, cuando existan.
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens, events
FROM cloud_analytics.genai_tokens_by_org_day
WHERE org_id = ? AND usage_date >= ? AND usage_date <= ?;
