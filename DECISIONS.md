# Decisiones

Decisiones técnicas del proyecto y su justificación.

- **Patrón híbrido.** Batch para los maestros, Structured Streaming para los eventos de uso. Kappa no aporta porque las fuentes son archivos y no un log reproducible; Lambda duplicaría la agregación de eventos.
- **Serving en Apache Cassandra 5.0** single-node dentro del runtime de Colab, en lugar de AstraDB, porque el equipo está más familiarizado con Cassandra. Keyspace `cloud_analytics` con `SimpleStrategy` y RF 1.
- **Particiones.** Maestros por `ingest_date`, facturación por `month`, eventos por `event_date` (Bronze y Silver), `org_daily_usage_by_service` por `usage_date` y `revenue_by_org_month` por `month`. Las tablas chicas de Silver y Gold no se particionan.
- **Maestros como foto diaria, no upsert** (cambia el diseño de E1). Los CSV son extractos completos y Parquet no permite actualizar filas; re-ejecutar reescribe solo la partición del día, se conserva la historia y las bajas quedan reflejadas.
- **Esquema explícito y `try_cast`.** Todo se lee como texto y se castea: un valor que no se puede convertir no aborta la corrida. En Bronze batch esas filas van a quarantine con motivo y se verifica `Landing = Bronze + quarantine + duplicados`.
- **Watermark de 61 días.** Cada archivo mezcla eventos de los 60 días del dataset (92 % llega fuera de orden). Medido en Spark: con 7 días se descartan 31.811 de 43.200 eventos; con 61, ninguno. Los descartados se cuentan y se loguean.
- **Deduplicación por `event_id`.** `dropDuplicatesWithinWatermark` con un hash del registro como clave cuando falta el id, para no colapsar eventos inválidos. No se deduplica por contenido: hay eventos distintos con mismo recurso, minuto y métrica.
- **Silver rechaza solo lo inutilizable.** Va a quarantine el evento sin `event_id`, duplicado, con JSON roto, sin `timestamp`, `org_id` o `service`, o con `value` sin `unit` deducible. Lo sospechoso o incompleto se conserva con flag; nunca se imputa 0.
- **Costos negativos:** `cost_usd_increment >= -0.01` es válido; por debajo se conserva con `cost_anomaly` y se copia a quarantine como `flagged` (211 eventos).
- **`value` nulo se conserva con `value_missing`** (877 eventos). La consigna exige `unit` solo cuando existe `value`; descartarlo perdería el 2 % del costo.
- **`unit` nula se infiere de `metric`**, que tiene una sola unidad por métrica (2.075 eventos).
- **Anomalías de costo con z-score robusto (MAD)** de `daily_cost_usd` por organización y servicio, umbral |z| > 3,5. La mediana y el MAD no se distorsionan por los propios picos. Con umbral 3 hay 199 días anómalos, con 3,5 hay 134 y con 4 hay 100. Usa la serie completa: sirve para análisis retrospectivo; en operación continua corresponde una ventana móvil. Se publica aparte en `cost_anomaly_mart`.
- **Claves de Cassandra.** `usage_by_org_service_day`: `((org_id, service), usage_date)`, una partición por consulta y rango de fechas secuencial. `top_services_14d`: `((org_id, as_of_date), rank)`, ranking de 14 días precalculado en Spark para cada fecha, porque Cassandra no ordena por una suma; `rank` en la clave evita duplicar un servicio si su costo cambia entre cargas. `support_daily`: `((scope), ticket_date)`; `revenue_by_org_month`: `((org_id), month)`; `genai_tokens_by_org_day`: `((org_id), usage_date)`. Cada consulta lee una sola partición.
- **Idempotencia verificada con un comando.** `python -m src.pipeline idempotency` hace `reset`, dos corridas y compara filas, claves distintas y sumas guardadas en cada zona y en Cassandra.
- **Eventos anteriores a la creación del recurso:** se conservan con `before_resource_created` (7.371 eventos), porque el `created_at` del maestro puede no ser confiable.
- **`credits` vacío pasa a 0** con `credits_missing` (137 facturas). **Subtotales negativos** se conservan como notas de crédito con `credit_note` (13 facturas).
- **Tipo de cambio:** se aplica la tasa de cada factura, salvo en USD, que usa 1. Ninguna de las 160 facturas en USD tiene tasa 1 (desvío medio 4,3 %); la original queda en `exchange_rate_raw`. Las facturas en ARS se convierten igual aunque el resultado es inconsistente (51 facturas pasan de 50.292,74 a 75,75 USD): se documenta como limitación en lugar de inventar una regla.
- **CSAT de 1 a 5:** fuera de rango pasa a nulo con `csat_out_of_range` (40 tickets) y el promedio usa solo las respuestas válidas. **NPS** es un índice de −100 a 100, no una nota de 0 a 10.
- **Consulta 3 sobre todas las organizaciones** en `support_daily`, una fila por día. Por organización, 64 de 80 no tienen tickets críticos en 30 días. Publica la tasa de SLA breach de los críticos (0 de 17) y la de todos los tickets.
- **El email no pasa a Silver:** se reemplaza por su SHA-256 normalizado. Queda en claro solo en Landing y Bronze.
