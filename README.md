# Arquitectura Medallion en Tiempo Real — Iberian Cloud Logistics

Pipeline de ingeniería de datos *end-to-end* desplegado en **Databricks** sobre **Delta Lake**, con ingesta incremental mediante **Structured Streaming**, orquestación automatizada en producción mediante **Databricks Jobs** y visualización ejecutiva en **Power BI**.

## Estructura del Repositorio

* **`docs/Memoria_Proyecto_Iberian.md`**: Documento explicativo con la arquitectura del caso de uso, reglas de calidad aplicadas, respuestas a las preguntas de negocio y evidencias de ejecución.
* **`notebooks/`**:
  * `00_setup_generate.ipynb`: Inicialización del esquema `iberian_logistics_db` en Unity Catalog, creación de volúmenes (`landing`, `checkpoints`) y generación de los ficheros JSON brutos con anomalías simuladas.
  * `01_bronze.ipynb`: Ingesta incremental mediante **Structured Streaming** (`readStream` / `writeStream` con *checkpoints*) hacia las tablas Delta `bronze_customers` y `bronze_orders_shipments` añadiendo metadatos de auditoría.
  * `02_audit.ipynb`: Auditoría de calidad sobre la capa Bronze (detección de nulos, duplicados, rangos inválidos y registros huérfanos).
  * `03_silver.ipynb`: Limpieza, tipado estricto, normalización de categorías, imputación de tiempos de entrega y validación de integridad referencial (`silver_customers` y `silver_orders_shipments`).
  * `04_gold.ipynb`: Construcción de los tres Datamarts de negocio (`gold_dm_sales_performance`, `gold_dm_logistics_sla` y `gold_dm_customer_360_rfm`).
  * `05_optimize.ipynb`: Optimización de almacenamiento Delta Lake mediante `OPTIMIZE` y `ZORDER BY` sobre las tablas Gold.
  * `Caso_Practico_Medallion_Completo.ipynb`: Notebook unificado con todas las celdas ejecutadas y salidas visibles.
* **`powerbi/iberian_logistics.pbix`**: Cuadro de mando interactivo de 3 páginas conectado a los Datamarts de la capa Gold.
* **`evidencias/`**: Capturas de pantalla que verifican la ingesta en streaming, el despliegue del Job en producción, las consultas SQL y el dashboard de Power BI.
