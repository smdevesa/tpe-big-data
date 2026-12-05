<div align="center">

<img src="img/logo-itba.png" alt="ITBA" width="240">

# 72.80 - Big Data

**Evaluación final · Documentación técnica**

Fecha de entrega: 07/12/2026

**Alumnos**

| Nombre | Legajo |
|---|---|
| Santiago Manuel Devesa | 64223 |
| Rosario Otegui | 63708 |
| Alicia Cobo Iglesias | 69568 |
| Ernest Elies Domingo | 69613 |
| Francisco Varela | 64447 |

**Profesores**

Diego Mosquera Uzcaregui

</div>

<!-- pagebreak -->

## 1. Arquitectura final

![](img/arquitectura-v3.png){height=23cm}

<!-- pagebreak -->

### Trazabilidad

| Objetivo (primera entrega) | Componente | Salida | Evidencia |
|---|---|---|---|
| **O1.** Integrar las fuentes | Batch y Structured Streaming | 7 fuentes CSV y 43.200 eventos en Bronze | `bronze_batch.json`, `bronze_stream.json` |
| **O2.** Costos y consumo | Gold y Cassandra | Consultas 1 y 2 | `cql_results.txt` |
| **O3.** Soporte | `tickets_by_org_date` y `support_daily` | Consulta 3 | `cql_results.txt` |
| **O4.** Anomalías de costo | `cost_anomaly_mart` | 134 días anómalos, score y dato original | `gold.json` |
| **O5.** Producto | `genai_tokens_by_org_date` | Consulta 5; sin tokens no es cero sino ausencia de fila | `cql_results.txt` |
| **O6.** Trazabilidad y calidad | Bronze, Silver y quarantine | `source_file` e `ingest_ts` en cada fila; `Bronze = Silver + rechazados` | `silver.json` |
| **O7.** Facturación | `revenue_by_org_month` | Consulta 4 | `cql_results.txt` |

### Zonas

| Zona | Formato | Partición | Promoción a la siguiente | Retención |
|---|---|---|---|---|
| Landing | CSV y JSONL originales | — | Encabezado esperado y estructura legible | Permanente, solo lectura |
| Bronze | Parquet tipado | Maestros por `ingest_date`, facturación por `month`, eventos por `event_date` | Tipos y claves obligatorias válidos | Una foto diaria de cada maestro; se regenera desde Landing |
| Silver | Parquet conformado | Eventos por `event_date`, facturación por `month`, el resto sin partición | Reglas de calidad y joins verificados | Se regenera desde Bronze |
| Gold | Parquet por mart | `org_daily_usage_by_service` por `usage_date`, revenue por `month` | Grano único y conciliación con el origen | Se regenera desde Silver |
| Quarantine | Parquet con motivo y registro original | — | — | Hasta su revisión |

**Evolución de esquema.** El stream trae dos versiones: 10.800 eventos v1 y 32.400 v2, que agregan `carbon_kg` y `genai_tokens`. El esquema explícito declara los campos de la v2 como opcionales, así que un evento v1 los tiene nulos y no en cero. Una versión desconocida queda con el flag `unknown_schema_version` (0 casos).

**Dimensiones lentas.** Silver usa la última foto de cada maestro (SCD tipo 1). El historial queda en las particiones por `ingest_date` de Bronze, una por día de ingesta.

### Procesamiento

| Etapa | Qué hace | Corrida en Colab |
|---|---|---:|
| Bronze batch | 7 CSV, esquema explícito, `try_cast`, deduplicación por clave | 72 s |
| Bronze streaming | 120 archivos en 12 micro-lotes, watermark de 61 días, deduplicación por `event_id`, checkpoint | 58 s |
| Silver | Reglas, flags, joins y features de eventos; conformación de las otras 5 fuentes | 41 s |
| Gold | 5 marts con chequeo de grano y conciliación | 29 s |
| Serving | Carga de 5 tablas en Cassandra y 5 consultas | 36 s |

Un solo comando corre todo: `python -m src.pipeline run`. `reset` borra las zonas derivadas, los checkpoints y el keyspace, sin tocar Landing.

**Idempotencia.** `python -m src.pipeline idempotency` hace `reset`, corre dos veces y compara 42 medidas (filas, claves distintas y sumas) en cada zona y en Cassandra. Todas coinciden. En la segunda corrida el streaming lee 0 filas por el checkpoint, y las cargas a Cassandra son upserts por clave primaria.

### Escalabilidad

| Qué crece | Qué lo absorbe | Hoy |
|---|---|---|
| Archivos de eventos | `maxFilesPerTrigger` fija el tamaño del micro-lote; el checkpoint procesa solo lo nuevo | 10 archivos por lote; corrida 2: 0 filas en 10 s |
| Días de historia | Partición por `event_date` y `usage_date` | 60 particiones de eventos; Bronze de eventos ocupa 7,2 MB |
| Paralelismo de Spark | `SPARK_MASTER` y `SPARK_SHUFFLE_PARTITIONS` por variable de entorno | `local[*]`, 8 particiones |
| Particiones de Cassandra | Una partición por consulta, acotada por diseño | Máximo por partición: 1 fila por día (`usage`, `genai`, `support_daily`), 1 por mes (revenue), 6 servicios (top-N) |
| Ranking de 14 días | Cada día de uso aporta a 14 fechas de referencia | 11.050 filas generan 15.599 filas de ranking |

El límite conocido es el MAD: usa toda la serie de cada organización y servicio, así que su costo crece con la historia. Con años de datos corresponde una ventana móvil (sección 7).

## 2. Diccionario de datos

### Bronze

Todas las tablas agregan `source_file` (archivo de Landing) e `ingest_ts` (momento de la ingesta). Los tipos se castean desde texto con `try_cast`.

| Tabla | Clave | Filas | Columnas tipadas |
|---|---|---:|---|
| `customers_orgs` | `org_id` | 80 | `is_enterprise` boolean, `signup_date` date, `nps_score` double |
| `users` | `user_id` | 800 | `active` boolean, `created_at` y `last_login` date |
| `resources` | `resource_id` | 400 | `created_at` date |
| `billing_monthly` | `invoice_id` | 240 | `month` date; `subtotal`, `credits`, `taxes` decimal(12,2); `exchange_rate_to_usd` decimal(12,6) |
| `support_tickets` | `ticket_id` | 1.000 | `created_at` y `resolved_at` date, `csat` double, `sla_breached` boolean |
| `marketing_touches` | `touch_id` | 1.500 | `timestamp` date, `clicked` y `converted` boolean |
| `nps_surveys` | `org_id` + `survey_date` | 92 | `survey_date` date, `nps_score` double |
| `usage_events` | `event_id` | 43.200 | `event_ts` timestamp, `value` y `cost_usd_increment` double, `schema_version` int, `carbon_kg` double, `genai_tokens` bigint; `value_raw` conserva el texto original |

### Silver

Cada tabla conserva las columnas de Bronze; acá figuran las que agrega o cambia.

| Tabla | Columna | Tipo | Significado |
|---|---|---|---|
| `usage_events` | `org_name`, `industry`, `plan_tier`, `is_enterprise`, `hq_region` | varios | Atributos de la organización (join con `customers_orgs`) |
| | `resource_state`, `resource_created_at` | string, date | Atributos del recurso (join con `resources`) |
| | `requests`, `cpu_hours`, `storage_gb_hours` | double | `value` según la métrica; nulo si la métrica es otra |
| | `cost_anomaly` | boolean | `cost_usd_increment < -0,01` |
| | `value_missing`, `unit_inferred` | boolean | `value` nulo; `unit` deducida de la métrica |
| | `before_resource_created` | boolean | Evento anterior al `created_at` del recurso |
| | `unknown_schema_version` | boolean | Versión distinta de 1 y 2 |

| Tabla | Columna | Tipo | Significado |
|---|---|---|---|
| `support_tickets` | `severity`, `category` | string | En minúsculas y sin espacios |
| | `csat` / `csat_raw` | double | CSAT válido (1 a 5) / valor original |
| | `csat_out_of_range` | boolean | CSAT fuera de 1 a 5, que pasa a nulo |
| | `is_open`, `resolution_days` | boolean, int | Sin `resolved_at`; días hasta la resolución |
| `billing_monthly` | `credits` / `credits_missing` | decimal, boolean | Nulo pasa a 0 / marca de que faltaba |
| | `credit_note` | boolean | Subtotal negativo |
| | `exchange_rate_raw` / `exchange_rate_applied` | decimal(12,6) | Tasa original / tasa usada (1 para USD) |
| | `fx_rate_corrected` | boolean | Factura en USD con tasa distinta de 1 |
| | `subtotal_usd`, `credits_usd`, `taxes_usd`, `revenue_usd` | decimal(14,2) | Importes × tasa aplicada; `revenue = subtotal − créditos + impuestos` |
| `users` | `email_hash` | string | SHA-256 del email normalizado; el email no pasa a Silver |
| | `login_before_creation` | boolean | `last_login` anterior a `created_at` |
| `nps_surveys` | `nps_out_of_range` | boolean | Índice fuera de −100 a 100, que pasa a nulo |
| `marketing_touches` | `touch_date` | date | Renombre de `timestamp` |
| | `converted_without_click` | boolean | Conversión sin clic |
| `resources` | `tags` | array | `tags_json` parseado |

### Gold

| Mart | Grano | Columnas |
|---|---|---|
| `org_daily_usage_by_service` | `org_id`, `usage_date`, `service` | `daily_cost_usd`; `requests`, `cpu_hours`, `storage_gb_hours`, `genai_tokens`, `carbon_kg` sumados; `events`, `events_missing_value`, `negative_cost_events`; `cost_median_usd`, `cost_mad_usd`, `cost_robust_z`, `is_cost_anomaly`, `series_days`; `org_name`, `plan_tier` |
| `cost_anomaly_mart` | `org_id`, `usage_date`, `service` | `daily_cost_usd`, `cost_median_usd`, `cost_mad_usd`, `cost_robust_z`, `is_cost_anomaly`, `direction` (`high` o `low`), `series_days`. Solo series con referencia (≥ 7 días y MAD > 0). |
| `revenue_by_org_month` | `org_id`, `month` | `subtotal_usd`, `credits_usd`, `taxes_usd`, `revenue_usd`, `invoices`, `currency`, `exchange_rate_applied`, `exchange_rate_raw`, `has_credit_note`, `credits_missing`, `fx_rate_corrected` |
| `tickets_by_org_date` | `org_id`, `ticket_date`, `severity` | `tickets`, `sla_breached`, `sla_breach_rate`, `open_tickets`, `csat_avg`, `csat_responses` |
| `genai_tokens_by_org_date` | `org_id`, `usage_date` | `genai_tokens`, `genai_cost_usd`, `cost_per_1k_tokens`, `events`, `org_name`. Solo días con tokens. |

Todos los marts tienen `processed_at`.

## 3. Modelo de serving

Cassandra 5.0.4, keyspace `cloud_analytics` (`SimpleStrategy`, RF 1). Spark carga cada tabla con `cassandra-driver` desde `foreachPartition`. `INSERT` es un upsert por clave primaria, así que recargar no duplica.

| Mart Gold | Tabla Cassandra | Clave primaria | Filas |
|---|---|---|---:|
| `org_daily_usage_by_service` | `usage_by_org_service_day` | `((org_id, service), usage_date)` | 11.050 |
| `org_daily_usage_by_service` | `top_services_14d` (ranking calculado en Spark) | `((org_id, as_of_date), rank)` | 15.599 |
| `tickets_by_org_date` | `support_daily` (suma de todas las organizaciones) | `((scope), ticket_date)` | 115 |
| `revenue_by_org_month` | `revenue_by_org_month` | `((org_id), month)` | 240 |
| `genai_tokens_by_org_date` | `genai_tokens_by_org_day` | `((org_id), usage_date)` | 848 |

Cada consulta lee una sola partición. El rango de fechas es una lectura secuencial porque la columna de clustering está ordenada en forma descendente.

**Consulta 1.** Costos y requests diarios por organización y servicio en un rango de fechas. Organización y servicio son los dos filtros, así que forman la partición.

```sql
SELECT usage_date, daily_cost_usd, requests, events, events_missing_value, is_cost_anomaly
FROM cloud_analytics.usage_by_org_service_day
WHERE org_id = 'org_cvs4f8cg' AND service = 'networking'
  AND usage_date >= '2025-08-11' AND usage_date <= '2025-08-17';
```

| usage_date | daily_cost_usd | requests | events | sin value | anomalía |
|---|---:|---:|---:|---:|---|
| 2025-08-17 | 4,8360 | 376 | 6 | 1 | no |
| 2025-08-15 | 0,3375 | — | 3 | 0 | no |
| 2025-08-14 | 2,8991 | 325 | 6 | 0 | no |
| 2025-08-13 | 2,3951 | 238 | 3 | 0 | no |
| 2025-08-12 | 1,3664 | 125 | 3 | 0 | no |
| 2025-08-11 | 0,3315 | — | 6 | 0 | no |

**Consulta 2.** Top-N servicios por costo acumulado en los últimos 14 días para una organización. Cassandra no ordena por una suma, así que Spark calcula el ranking para cada fecha de referencia. `rank` en la clave evita que un servicio aparezca dos veces si su costo cambia entre cargas.

```sql
SELECT rank, service, cost_14d_usd, days_with_usage, window_start
FROM cloud_analytics.top_services_14d
WHERE org_id = 'org_cvs4f8cg' AND as_of_date = '2025-08-31'
LIMIT 3;
```

| rank | service | cost_14d_usd | días con uso | desde |
|---:|---|---:|---:|---|
| 1 | genai | 137,0204 | 7 | 2025-08-18 |
| 2 | analytics | 85,8359 | 5 | 2025-08-18 |
| 3 | compute | 58,0855 | 6 | 2025-08-18 |

**Consulta 3.** Evolución de tickets críticos y tasa de SLA breach por día durante los últimos 30 días. La consulta no pide una organización. Por organización vuelve casi siempre vacía: en esos 30 días hay 17 tickets críticos repartidos en 16 de las 80 organizaciones. Por eso la tabla suma todas las organizaciones en una partición, con una fila por día que crece unas 365 filas por año. Publica la tasa de los críticos y la de todos los tickets, porque ninguno de los 17 críticos incumplió el SLA.

```sql
SELECT ticket_date, critical_tickets, critical_sla_breached, tickets, sla_breached, sla_breach_rate
FROM cloud_analytics.support_daily
WHERE scope = 'all' AND ticket_date >= '2025-08-02' AND ticket_date <= '2025-08-31';
```

| ticket_date | críticos | críticos con breach | tickets | con breach | tasa |
|---|---:|---:|---:|---:|---:|
| 2025-08-31 | 1 | 0 | 9 | 2 | 0,2222 |
| 2025-08-30 | 0 | 0 | 8 | 1 | 0,1250 |
| 2025-08-29 | 0 | 0 | 5 | 3 | 0,6000 |
| 2025-08-28 | 1 | 0 | 8 | 0 | 0,0000 |
| … | | | | | |

30 filas: 246 tickets, 30 con breach, 17 críticos en 15 días, 0 críticos con breach. La salida completa está en `cql_results.txt`.

**Consulta 4.** Revenue mensual con créditos e impuestos aplicados, normalizado a USD. Se consulta por organización y los meses quedan ordenados dentro de la partición.

```sql
SELECT month, currency, exchange_rate_applied, credits_usd, taxes_usd, revenue_usd, fx_rate_corrected
FROM cloud_analytics.revenue_by_org_month
WHERE org_id = 'org_cvs4f8cg';
```

| month | moneda | tasa | créditos | impuestos | revenue USD | tasa corregida |
|---|---|---:|---:|---:|---:|---|
| 2025-08-01 | USD | 1,000000 | 40,44 | 104,77 | 563,24 | sí |
| 2025-07-01 | EUR | 1,136370 | 0,00 | 67,60 | 389,50 | no |
| 2025-06-01 | USD | 1,000000 | 70,88 | 153,45 | 813,27 | sí |

**Consulta 5.** Tokens GenAI y costo estimado por día, cuando existan. Solo hay filas para los días con tokens: 283 combinaciones de organización y día de GenAI tienen solo eventos v1, sin tokens, y no aparecen como cero.

```sql
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens
FROM cloud_analytics.genai_tokens_by_org_day
WHERE org_id = 'org_cvs4f8cg' AND usage_date >= '2025-08-11' AND usage_date <= '2025-08-17';
```

| usage_date | tokens | costo USD | USD por 1.000 tokens |
|---|---:|---:|---:|
| 2025-08-17 | 2.056 | 15,4499 | 7,51 |
| 2025-08-15 | 1.472 | 30,5647 | 20,76 |
| 2025-08-14 | 931 | 33,7802 | 36,28 |
| 2025-08-13 | 2.685 | 16,0233 | 5,97 |
| 2025-08-12 | 2.629 | 28,3652 | 10,79 |

## 4. Calidad

Una regla rechaza solo lo que no se puede usar. Lo sospechoso o incompleto se conserva con flag y nunca se imputa un valor.

| Fuente | Regla | Tratamiento | Casos |
|---|---|---|---:|
| Todas las fuentes batch | Valor que no se puede castear, clave faltante, fila malformada | Quarantine en Bronze | 0 |
| Todas las fuentes batch | Misma clave con distinto contenido | Se conserva una; la otra a quarantine | 0 |
| `usage_events` | `event_id` nulo o repetido; evento sin JSON válido, `timestamp`, `org_id` o `service` | Quarantine | 0 |
| | `unit` nula con `value` | Se deduce de la métrica | 2.038 resueltos |
| | `cost_usd_increment < -0,01` | Flag `cost_anomaly` y copia a quarantine como `flagged` | 211 |
| | `value` nulo | Flag `value_missing` | 877 |
| | Evento anterior a la creación del recurso | Flag `before_resource_created` | 7.371 |
| `support_tickets` | CSAT fuera de 1 a 5 | Pasa a nulo con flag | 40 |
| | Resuelto antes de creado | Quarantine | 0 |
| `billing_monthly` | `credits` vacío | 0 con flag | 137 |
| | Subtotal negativo | Se conserva como nota de crédito | 13 |
| | Factura en USD con tasa distinta de 1 | Tasa 1, se guarda la original | 160 |
| `users` | Último login anterior a la creación | Flag | 232 |
| `nps_surveys` | Índice fuera de −100 a 100 | Pasa a nulo con flag | 0 |
| `marketing_touches` | Conversión sin clic | Flag | 96 |

Controles que detienen la etapa si fallan: encabezado igual al esperado; `Landing = Bronze + quarantine + duplicados`; `Bronze = Silver + rechazados`; grano único y conciliación de cada mart con su origen (por ejemplo 147.433,98 USD en Silver y en Gold); y filas en Cassandra = filas de origen.

**Muestra de quarantine.**

| `event_id` | Organización | Servicio | Costo | Motivo |
|---|---|---|---:|---|
| `evt_0mv15gk8xuga` | `org_53lc58dr` | genai | −0,1854 | `cost_below_threshold` |
| `evt_0s3r8qeziv84` | `org_5lxo6qji` | database | −5,1627 | `cost_below_threshold` |

**Anomalías de costo.** Z-score robusto `0,6745 × (costo − mediana) / MAD` por organización y servicio, sobre 262 series de 24 a 60 días. Con umbral |z| > 3,5 hay 134 días anómalos: 124 altos y 10 bajos.

| Umbral \|z\| | Días anómalos | % de días con score |
|---:|---:|---:|
| 3,0 | 199 | 1,80 |
| 3,5 | 134 | 1,21 |
| 4,0 | 100 | 0,90 |

Entre 3 y 4 la cantidad se reduce a la mitad. 3,5 es el valor de referencia de Iglewicz y Hoaglin para el z-score modificado. No hay etiquetas de anomalías reales, así que no se puede medir precisión.

## 5. Gobierno

| Aspecto | Implementación |
|---|---|
| Responsables | Ingesta batch y pruebas: Santiago Devesa. Silver y calidad: Rosario Otegui. Streaming: Alicia Cobo Iglesias. Gold y anomalías: Ernest Elies Domingo. Serving y documentación: Francisco Varela. |
| Acceso | Landing es de solo lectura (`reset` se niega a borrarla). Bronze tiene el email en claro, así que su acceso se restringe a ingeniería de datos. Silver y Gold no tienen el email en claro. |
| Seguridad | Sin credenciales en el repositorio; configuración por variables de entorno (`config/.env.example`). El email se reemplaza por su SHA-256 en Silver. |
| Metadatos | `source_file` e `ingest_ts` en Bronze y Silver; `reason`, `raw` y `action` en quarantine; `processed_at` en Gold y Cassandra |
| Observabilidad | Un `run.log` por corrida y un JSON por etapa con estado, duración, entradas, salidas (filas, archivos y bytes), conteos de reglas y muestras. Warnings para quarantine, eventos sin maestro y descartes por watermark. Una etapa que falla queda `failed` con el error y corta la corrida. |

## 6. Linaje

| Salida | Recorrido |
|---|---|
| Consultas 1 y 2 | `usage_events_stream/*.jsonl` → Bronze `usage_events` → Silver `usage_events` (+ `customers_orgs`, `resources`) → Gold `org_daily_usage_by_service` → `usage_by_org_service_day` y `top_services_14d` |
| Consulta 3 | `support_tickets.csv` → Bronze → Silver `support_tickets` → Gold `tickets_by_org_date` → `support_daily` |
| Consulta 4 | `billing_monthly.csv` → Bronze → Silver `billing_monthly` → Gold `revenue_by_org_month` → `revenue_by_org_month` |
| Consulta 5 | Gold `org_daily_usage_by_service` (servicio `genai`) → Gold `genai_tokens_by_org_date` → `genai_tokens_by_org_day` |
| Anomalías | Gold `org_daily_usage_by_service` → Gold `cost_anomaly_mart` |

Cada fila de Bronze y Silver lleva `source_file` e `ingest_ts`; cada fila de Gold y Cassandra, `processed_at`. El JSON de cada etapa registra sus entradas y salidas con filas y bytes, así que el recorrido se puede reconstruir para cualquier corrida.

## 7. Decisiones y limitaciones

### Decisiones abiertas de la primera entrega

| Tema | Decisión | Medición |
|---|---|---|
| Costos negativos | ≥ −0,01 es válido; por debajo, flag y copia a quarantine | 211 eventos |
| Eventos anteriores a la creación del recurso | Se conservan con flag: el `created_at` del maestro puede no ser confiable | 7.371 eventos |
| `credits` vacío | 0 con flag | 137 facturas |
| Subtotales negativos | Notas de crédito, se conservan con flag | 13 facturas |
| Moneda y tipo de cambio | Tasa de la factura, salvo USD en 1 | 160 tasas corregidas |
| Escala del CSAT | 1 a 5; fuera de rango pasa a nulo con flag | 40 tickets |
| Método de anomalías | Z-score robusto por organización y servicio | 134 días con umbral 3,5 |

### Decisiones de diseño

| Tema | Decisión | Motivo |
|---|---|---|
| Patrón | Híbrido: batch para las fuentes CSV, Structured Streaming para los eventos | Las fuentes son archivos y no un log reproducible (Kappa); Lambda duplicaría la agregación |
| Watermark | 61 días | Con 7 días se descartan 31.811 de 43.200 eventos; con 61, ninguno (`STREAM_WATERMARK="7 days"` lo reproduce) |
| Maestros | Foto diaria por `ingest_date` en lugar de upsert | Los CSV son extractos completos y Parquet no actualiza filas |
| Top-N | Ranking precalculado en Spark | Cassandra no ordena por una suma |
| Consulta 3 | Todas las organizaciones en una partición | Por organización, 64 de 80 no tienen críticos en 30 días |
| Serving | Cassandra en lugar de AstraDB | Mayor familiaridad del equipo |

El registro completo está en `DECISIONS.md`.

### Limitaciones

| Limitación | Medición |
|---|---|
| Facturas en ARS. Los subtotales tienen la misma escala en las tres monedas, así que al aplicar la tasa quedan casi en cero. | Subtotal promedio: ARS 807, USD 671, EUR 814. Las 51 facturas en ARS pasan de 50.292,74 a 75,75 USD. |
| La moneda de una organización cambia entre meses | 50 de 80 organizaciones |
| La facturación no concilia con el uso | Correlación 0,04 entre subtotal y costo de uso del mismo mes; 80 facturas (junio) sin eventos de uso |
| La tasa de SLA breach de los críticos no informa | 0 de 17 en los últimos 30 días; 2 de 56 en todo el histórico |
| El MAD usa la serie completa: sirve para análisis retrospectivo, no para detección en línea | 262 series de hasta 60 días |
| El hash del email no tiene salt: identifica al usuario pero se puede revertir con un diccionario de emails | 800 usuarios |
| Observabilidad sin alertas: los fallos se ven en el log y en el JSON de la etapa | — |
| Cassandra single-node con RF 1 | Un nodo alcanza para 27.852 filas en 5 tablas |

### Próximos pasos

| Tarea | Para qué |
|---|---|
| Ventana móvil para el MAD | Detección en línea con costo acotado |
| Recalcular Silver y Gold solo para las fechas con datos nuevos | Que el costo de una corrida no crezca con la historia |
| Guardar aparte los eventos descartados por watermark | Poder auditar el descarte si se baja el umbral |
| Compactar los archivos chicos de Bronze streaming | Menos archivos por partición |
| Retención de las fotos diarias de maestros | Acotar el crecimiento de Bronze |
| Validar con negocio la moneda de las facturas | Resolver la inconsistencia de ARS |
