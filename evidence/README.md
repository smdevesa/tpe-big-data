# evidence

Evidencia de ejecución generada en Google Colab con `python -m src.pipeline idempotency`.

| Carpeta | Entrega |
|---|---|
| `final/` | Entrega final: 7 fuentes batch, 5 marts y 5 consultas |
| `e2/` | Segunda entrega |

| Archivo | Contenido |
|---|---|
| `corrida_1/` | Corrida desde cero: un JSON por etapa, `cql_results.txt` y `run.log` |
| `corrida_2/` | Misma corrida sin `reset` |
| `idempotency.json` | Comparación de las dos corridas |
| `pytest.txt`, `pytest.xml` | Salida de las pruebas |

Cada JSON de etapa tiene el estado, la duración, las rutas de entrada y salida con filas, archivos y bytes, y las métricas de la etapa. Por ejemplo, `quarantine_samples` y `batch_tables` en `silver.json`, y `marts` y `threshold_sensitivity` en `gold.json`.
