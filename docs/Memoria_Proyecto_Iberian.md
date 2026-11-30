# Memoria Técnica: Arquitectura Medallion en Streaming — Iberian Cloud Logistics

**Autora:** Sara Antón Madero  
**Entorno Tecnológico:** Databricks (Unity Catalog + Serverless Compute) · PySpark & Structured Streaming · Delta Lake · Spark SQL · Power BI Service  

---

## 1. Objetivo y Arquitectura del Sistema

**Iberian Cloud Logistics & E-Commerce S.L.** recibe diariamente ficheros JSON semiestructurados de clientes (`raw_customers.json`) y pedidos/envíos (`raw_orders_shipments.json`) con incidencias de calidad (claves nulas, duplicados, edades fuera de rango, correos sin `@`, precios/cantidades negativas y pedidos asociados a clientes inexistentes).

Para garantizar trazabilidad, tolerancia a fallos y explotación analítica en tiempo real, se ha implementado una **arquitectura Medallion** sobre **Delta Lake** estructurada en tres capas bajo el esquema `workspace.iberian_logistics_db`:

1. **Capa Bronze (Ingesta Incremental en Streaming):**
   * Lectura de ficheros JSON mediante **Structured Streaming** (`spark.readStream` + `spark.writeStream` con `trigger(availableNow=True)`), gestionando el estado de ingesta en `/Volumes/workspace/iberian_logistics_db/checkpoints` para procesar exclusivamente nuevos lotes sin duplicar registros.
   * Incorporación de columnas de auditoría (`_ingestion_timestamp` y `_source_file`) sobre `bronze_customers` (167 registros) y `bronze_orders_shipments` (853 registros).
2. **Capa Silver (Saneamiento e Integridad Referencial):**
   * Filtrado de registros corruptos, deduplicación por clave primaria (`customer_id` y `order_id`), normalización de categorías (`VIP`, `ESTANDAR`, `BASICO`) y estados de envío (`DELIVERED`, `IN_TRANSIT`, `CANCELLED`, `RETURNED`).
   * Imputación de `actual_delivery_days` con `promised_delivery_days` ante valores nulos y cálculo de indicadores operativos (`gross_amount`, `total_order_value`, `delay_days` e `is_on_time`).
   * Validación de integridad referencial mediante *inner join* entre pedidos limpios y clientes válidos (`silver_customers`: 134 registros; `silver_orders_shipments`: 609 registros).
3. **Capa Gold (Datamarts Analíticos y Optimización):**
   * `gold_dm_sales_performance`: Agregación mensual de pedidos activos por ciudad, segmento y categoría.
   * `gold_dm_logistics_sla`: Métricas de cumplimiento SLA, retraso medio y coste de envío por operador logístico (*carrier*), ciudad y estado.
   * `gold_dm_customer_360_rfm`: Vista 360° de cliente con frecuencia, valor monetario acumulado (*LTV*), recencia y clasificación en niveles RFM (`Champion`, `Loyal High-Value`, `Regular`, `At Risk / Churn`).
   * Ejecución de `OPTIMIZE ... ZORDER BY` sobre las tres tablas Gold para compactar ficheros Parquet y acelerar las consultas de BI.

![Esquema y tablas en Unity Catalog](../evidencias/04_catalog_unity_tablas.png)

---

## 2. Despliegue en Producción y Structured Streaming

El flujo completo se ha modularizado en cinco tareas encadenadas (`bronze` → `audit` → `silver` → `gold` → `optimize`) dentro del Job de producción **`iberian_medallion_pipeline_1`**, configurado con un disparador automático de tipo **File arrival** sobre el volumen de entrada `/Volumes/workspace/iberian_logistics_db/landing/`.

![Grafo de tareas y trigger File Arrival en producción](../evidencias/01_pipeline_grafo_verde.png)

Durante las pruebas de ejecución automatizada, el pipeline completó todas las etapas en aproximadamente **1 minuto y 17 segundos**, registrando el avance incremental del flujo de streaming y los checkpoints en Delta Lake:

![Timeline de ejecución completada del Job](../evidencias/02_pipeline_runs_streaming.png)

![Código de Structured Streaming y conteo en capa Bronze](../evidencias/03_bronze_streaming_logs.png)

---

## 3. Auditoría de Calidad (Bronze vs. Silver)

| Entidad | Registros Brutos (Bronze) | Registros Limpios (Silver) | Registros Descartados | % Descarte | Principales Causas de Filtrado |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Clientes (`customers`)** | 167 | 134 | 33 | 19,76 % | `customer_id` nulo (5), edades `< 18` o `> 100` (16), duplicados (12) |
| **Pedidos (`orders_shipments`)** | 853 | 609 | 244 | 28,60 % | `customer_id` nulo (26), `quantity <= 0` o `unit_price <= 0` (70), duplicados (53), pedidos huérfanos sin cliente válido (95) |

---

## 4. Respuestas a las Preguntas de Negocio (Spark SQL)

### Pregunta 1: Top 5 combinaciones de Ciudad + Categoría por facturación total y ticket medio
Las cinco combinaciones líderes superan individualmente los 27.700 € de facturación neta (excluyendo cancelados), destacando **Bilbao** en tres categorías y **Barcelona – Electrónica** con el ticket medio más alto (**1.900,76 €**):

1. **Bilbao — Moda:** 33.259,08 € (Ticket medio: 1.511,78 €)
2. **Zaragoza — Electrónica:** 33.002,19 € (Ticket medio: 1.833,45 €)
3. **Barcelona — Electrónica:** 32.312,99 € (Ticket medio: 1.900,76 €)
4. **Bilbao — Alimentación:** 31.508,37 € (Ticket medio: 1.658,34 €)
5. **Bilbao — Deportes:** 27.769,53 € (Ticket medio: 1.388,48 €)

![Consulta SQL 1: Top 5 Ciudad y Categoría](../evidencias/05_consultas_sql_negocio_1.png)

### Pregunta 2: Operador logístico con peor % de SLA On-Time en envíos `DELIVERED`
El operador con menor puntualidad en entregas completadas es **TransNorte**, con un **57,32 %** de entregas a tiempo y un retraso medio de **0,93 días**, frente al **66,10 %** alcanzado por **ExpressIberia**:

![Consulta SQL 2: Rendimiento SLA por Carrier](../evidencias/05_consultas_sql_negocio_2.png)

### Pregunta 3: Distribución de clientes y LTV acumulado por segmento RFM
Sobre los **129 clientes activos** con pedidos no cancelados, los segmentos **Loyal High-Value** (30 clientes, 31,93 % del LTV) y **Champion** (21 clientes, 31,89 % del LTV) concentran el **63,82 %** del valor total generado, mientras que **20 clientes** se encuentran en estado **At Risk / Churn** (58.922,40 € en riesgo):

![Consulta SQL 3: Segmentación RFM y LTV](../evidencias/05_consultas_sql_negocio_3.png)

### Pregunta 4: Porcentaje de pedidos descartados de Bronze a Silver
De los **853** registros ingeridos en `bronze_orders_shipments`, **609** superaron todas las reglas de validación e integridad referencial en `silver_orders_shipments`, lo que supone **244 registros descartados (28,60 %)**:

![Consulta SQL 4: Tasa de descarte Bronze a Silver](../evidencias/05_consultas_sql_negocio_4.png)

---

## 5. Explotación Visual en Power BI Service

El modelo analítico (`iberian_logistics.pbix`) se ha publicado en **Power BI Service** estructurado en tres vistas ejecutivas conectadas directamente a los Datamarts Gold:

1. **Comercial / Ventas:** Evolución mensual de ingresos, facturación por ciudad y categoría de producto, con segmentadores interactivos por tipo de cliente (`VIP`, `ESTANDAR`, `BASICO`) y ubicación.
   ![Dashboard Power BI - Comercial y Ventas](../evidencias/06_dashboard_power_bi_1.png)

2. **Operaciones / SLA Logístico:** Comparativa de cumplimiento de entregas a tiempo, días medios de retraso y costes logísticos por transportista y plaza mediante matriz de calor.
   ![Dashboard Power BI - Operaciones y SLA](../evidencias/06_dashboard_power_bi_2.png)

3. **Fidelización y Segmentación RFM:** Distribución porcentual de la cartera por nivel RFM, ranking de clientes de mayor LTV y gráfico de dispersión entre recencia (`recency_days`) y valor monetario (`monetary_ltv`).
   ![Dashboard Power BI - Fidelización RFM](../evidencias/06_dashboard_power_bi_3.png)
