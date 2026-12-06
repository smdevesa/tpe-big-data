# Cloud Provider Analytics — TPE Big Data

Proyecto integrador de **72.80 Big Data** (ITBA, 2.º cuatrimestre 2026).

**Equipo:**
- Santiago Manuel Devesa (64223)
- Rosario Otegui (63708)
- Alicia Cobo Iglesias (69568)
- Ernest Elies Domingo (69613)
- Francisco Varela (64447)

**Docente:** Prof. (Adj.) Diego Mosquera

| Entrega | Documento |
|---|---|
| Primera: diseño | [`docs/Primera-Entrega.pdf`](docs/Primera-Entrega.pdf) |
| Segunda: implementación | [`docs/Segunda-Entrega.pdf`](docs/Segunda-Entrega.pdf) |
| Final: documentación técnica | [`docs/Entrega-Final.pdf`](docs/Entrega-Final.pdf) |
| Final: presentación ejecutiva | [`docs/Presentacion-Final.pdf`](docs/Presentacion-Final.pdf) |
| Final: video explicativo | [YouTube](https://www.youtube.com/watch?v=TEsXNpAcfzA) |

## Objetivo

Integrar los datos de un proveedor de nube (siete fuentes CSV y un stream de eventos de uso) en un pipeline reproducible que responda desde Cassandra las preguntas de tres áreas:

| Área | Pregunta |
|---|---|
| FinOps | Costo y requests diarios por organización y servicio, top de servicios en 14 días, anomalías de costo y revenue mensual en USD |
| Soporte | Tickets críticos y tasa de incumplimiento de SLA por día en los últimos 30 días |
| Producto | Tokens de GenAI y costo estimado por día |

## Arquitectura

![Arquitectura final v3.0](docs/final/img/arquitectura-v3.png)

Siete fuentes CSV en batch y el stream de eventos en Structured Streaming, de Landing a Bronze, Silver y Gold en Parquet. Cinco marts Gold se publican en Cassandra y responden las cinco consultas de la consigna. Decisiones: [`DECISIONS.md`](DECISIONS.md). Arquitectura, diccionario de datos, serving, calidad, gobierno y linaje: [`docs/Entrega-Final.pdf`](docs/Entrega-Final.pdf).

## Requisitos y versiones

| Componente | Versión |
|---|---|
| Python | 3.13 |
| Java | 17 (Colab) o 21 (local) |
| PySpark | 4.2.1 |
| Cassandra | 5.0.4 |
| `cassandra-driver` | 3.30.1 |
| pytest | 8.3.3 |

## Quickstart en Google Colab

1. Abrir [`notebooks/pipeline_colab.ipynb`](https://colab.research.google.com/github/smdevesa/tpe-big-data/blob/main/notebooks/pipeline_colab.ipynb) en Colab.
2. *Entorno de ejecución → Desconectar y borrar el entorno de ejecución*.
3. *Entorno de ejecución → Ejecutar todas*. Las dos corridas del pipeline tardan unos 6 minutos, más la instalación.

El notebook instala Java 17, las dependencias y Cassandra 5.0.4 ([`infra/colab_setup.sh`](infra/colab_setup.sh)), corre `python -m src.pipeline idempotency`, muestra las consultas, corre las pruebas y descarga la evidencia.

| Celda | Esperado |
|---|---|
| Setup | `Cassandra lista en N s` |
| Pipeline | Las cinco etapas `ok` en las dos corridas e `idempotencia: ok` |
| Consultas | 5 consultas con 6, 3, 30, 3 y 5 filas |
| Pruebas | `91 passed` |

Para la defensa: [`notebooks/demo_colab.ipynb`](https://colab.research.google.com/github/smdevesa/tpe-big-data/blob/main/notebooks/demo_colab.ipynb). Se ejecuta completo antes de la llamada y después solo las celdas *En vivo*.

## Instalación local

Requiere Python 3.13, Java 17 o 21 y Docker.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker run -d --name tpe-cassandra -p 9042:9042 -e MAX_HEAP_SIZE=1G -e HEAP_NEWSIZE=256M cassandra:5.0.4
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
```

## Configuración

Todo tiene un default relativo al repositorio, así que no hace falta definir nada. Las variables opcionales están en [`config/.env.example`](config/.env.example): rutas del Data Lake y de la evidencia, `SPARK_MASTER`, `SPARK_SHUFFLE_PARTITIONS`, watermark, archivos por micro-lote, host y keyspace de Cassandra.

## Ejecución

```bash
python -m src.pipeline run                  # todas las etapas
python -m src.pipeline run --stage gold     # una etapa (o --from gold: desde esa etapa)
python -m src.pipeline idempotency          # reset + dos corridas + comparación
```

Cada corrida deja en `evidence/final/` un JSON por etapa, `run.log` y `cql_results.txt` con las cinco consultas. Una etapa que falla queda `failed` en su JSON con el error y corta la corrida.

## Pruebas

```bash
python -m pytest -q tests
```

91 pruebas de lógica de negocio: casts, quarantine, deduplicación, watermark, reglas de calidad, conversión de moneda, marts, anomalías, rankings e idempotencia ([`tests/`](tests/)).

## Limpieza

```bash
python -m src.pipeline reset
```

Borra Bronze, Silver, Gold, quarantine, checkpoints y el keyspace de Cassandra. Landing no se toca: `reset` se niega a borrar una carpeta que la contenga.

## Solución de problemas

| Síntoma | Causa y solución |
|---|---|
| `NoHostAvailable` o `Cassandra no responde en 127.0.0.1` | El contenedor todavía arranca: tarda unos 30 s. Ver `docker logs tpe-cassandra`. |
| `JAVA_HOME is not set` o `java: command not found` | Spark necesita Java 17 o 21: `export JAVA_HOME=$(/usr/libexec/java_home -v 21)` |
| `Python in worker has different version` | El worker de Spark tomó otro Python. Correr con el Python del venv; `src/spark.py` fija `PYSPARK_PYTHON` a ese intérprete. |
| `NullPointerException` en `executor-heartbeater` en Colab | Ruido interno de Spark: no afecta el resultado. |
| `idempotencia: failed` con `stream_read_nothing_new: false` | Se borró el checkpoint entre corridas. Volver a correr `idempotency`, que empieza con `reset`. |
| La evidencia oficial cambió después de una prueba | `EVIDENCE_DIR=/otra/carpeta python -m src.pipeline …` escribe la evidencia en otra carpeta. |
| Colab queda con un estado viejo | *Desconectar y borrar el entorno de ejecución* y *Ejecutar todas*. |

## Limitaciones

| Limitación | Detalle |
|---|---|
| Facturas en ARS | Los subtotales tienen la misma escala en las tres monedas: con la tasa del dato, 51 facturas pasan de 50.292,74 a 75,75 USD |
| Facturación contra uso | Correlación 0,04 entre subtotal y costo de uso del mismo mes; las facturas de junio no tienen eventos de uso |
| SLA de tickets críticos | 0 de 17 incumplieron en los últimos 30 días, por eso la consulta 3 publica también la tasa de todos los tickets |
| Anomalías | El MAD usa la serie completa de cada organización y servicio: sirve para análisis retrospectivo, no para detección en línea; sin casos etiquetados no se mide la precisión |
| Seguridad | El email queda en claro en Landing y Bronze; en Silver se reemplaza por un SHA-256 sin salt |
| Infraestructura | Cassandra single-node con RF 1 y Spark en modo local, dimensionados para el dataset |

Detalle y próximos pasos: sección 7 de [`docs/Entrega-Final.pdf`](docs/Entrega-Final.pdf).

## Estructura

| Carpeta | Contenido |
|---|---|
| [`src/`](src/) | Pipeline: una etapa por zona |
| [`tests/`](tests/) | Pruebas |
| [`infra/`](infra/) | Setup de Colab y Cassandra, CQL, logs de Spark |
| [`notebooks/`](notebooks/) | Ejecución y demo en Colab; exploración de la primera entrega |
| [`datalake/landing/`](datalake/landing/) | Datos provistos (inmutables) |
| [`evidence/`](evidence/) | Evidencia de ejecución de cada entrega |
| [`docs/`](docs/) | Consigna y entregas (Markdown y PDF) |
| [`config/`](config/) | Variables de entorno |
| [`tools/docs/`](tools/docs/) | Compilación de las entregas a PDF |
