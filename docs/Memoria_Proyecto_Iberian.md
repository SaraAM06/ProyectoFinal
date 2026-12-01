# Memoria del Proyecto: Arquitectura Medallion en Streaming — Iberian Cloud Logistics

**Autora:** Sara Antón Madero  
**Herramientas usadas:** Databricks (Unity Catalog y Serverless Compute) · PySpark y Structured Streaming · Delta Lake · Spark SQL · Power BI Service  

---

## 1. De qué va el proyecto y cómo está montado

En este caso práctico simulamos el flujo de datos de **Iberian Cloud Logistics & E-Commerce S.L.**, una empresa que recibe a diario ficheros JSON de clientes (`raw_customers.json`) y de pedidos/envíos (`raw_orders_shipments.json`). Como suele pasar con datos en crudo, los archivos vienen con bastantes fallos: IDs nulos, registros duplicados, edades imposibles, correos sin `@`, precios negativos o pedidos asignados a clientes que no existen.

Para limpiar todo esto de forma ordenada y poder analizarlo sin perder el rastro de los datos originales, he montado una **arquitectura Medallion** sobre **Delta Lake** dentro del esquema `workspace.iberian_logistics_db`, dividida en tres capas:

1. **Capa Bronze (carga en streaming):**
   - En lugar de hacer una carga estática de golpe, los JSON se leen con **Structured Streaming** (`spark.readStream` y `spark.writeStream` con `trigger(availableNow=True)`). Usando la carpeta `/Volumes/workspace/iberian_logistics_db/checkpoints`, Spark recuerda qué archivos ya ha leído para procesar solo los nuevos cuando lleguen, sin duplicar filas.
   - Se guardan los datos tal cual entran, añadiendo solo dos columnas de control (`_ingestion_timestamp` y `_source_file`) en `bronze_customers` (167 filas) y `bronze_orders_shipments` (853 filas).

2. **Capa Silver (limpieza y cruce de datos):**
   - Aquí se filtran los registros corruptos, se eliminan duplicados por `customer_id` y `order_id`, y se unifican los textos de segmento (`VIP`, `ESTANDAR`, `BASICO`) y estado del envío (`DELIVERED`, `IN_TRANSIT`, `CANCELLED`, `RETURNED`).
   - Si a un pedido le falta el dato de días reales de entrega (`actual_delivery_days`), se rellena con los días prometidos (`promised_delivery_days`). También se calculan columnas útiles para negocio como `gross_amount`, `total_order_value`, `delay_days` e `is_on_time`.
   - Por último, se hace un *inner join* entre pedidos y clientes válidos para descartar pedidos huérfanos, quedando `silver_customers` con 134 filas y `silver_orders_shipments` con 609 filas.

3. **Capa Gold (tablas finales para negocio y optimización):**
   - `gold_dm_sales_performance`: resumen mensual de ventas de pedidos activos agrupado por ciudad, segmento y categoría.
   - `gold_dm_logistics_sla`: tiempos de entrega, cumplimiento de plazos (SLA), retraso medio y coste de envío por transportista (*carrier*), ciudad y estado.
   - `gold_dm_customer_360_rfm`: ficha resumen de cada cliente con su número de pedidos, gasto total (*LTV*), días desde su última compra y su etiqueta RFM (`Champion`, `Loyal High-Value`, `Regular`, `At Risk / Churn`).
   - Al final del flujo se lanza `OPTIMIZE ... ZORDER BY` sobre estas tres tablas Gold para compactar los ficheros Parquet y que las consultas desde Power BI carguen más rápido.

![Esquema y tablas en Unity Catalog](../evidencias/04_catalog_unity_tablas.png)

---

## 2. Automatización del pipeline con Jobs y Streaming

Para no tener que ejecutar los notebooks a mano uno por uno, el flujo está dividido en cinco tareas encadenadas (`bronze` → `audit` → `silver` → `gold` → `optimize`) dentro del Job **`iberian_medallion_pipeline_1`**.

El Job tiene configurado un disparador automático (**File arrival**) vigilando la carpeta `/Volumes/workspace/iberian_logistics_db/landing/`. De esta forma, en cuanto cae un archivo JSON nuevo en el volumen, el pipeline arranca solo, ingiere únicamente los datos nuevos gracias al *checkpoint* y actualiza las tablas hasta la capa Gold.

![Grafo de tareas y trigger File Arrival en producción](../evidencias/01_pipeline_grafo_verde.png)

En las pruebas de ejecución completa, el pipeline tarda alrededor de **1 minuto y 17 segundos** en pasar todas las tareas en verde:

![Timeline de ejecución completada del Job](../evidencias/02_pipeline_runs_streaming.png)

---

## 3. Resumen de limpieza (Bronze vs. Silver)

En la siguiente tabla se ve cuántos registros entraron en bruto y cuántos pasaron el filtro de calidad hacia Silver:

| Tabla | Filas en Bronze | Filas en Silver | Descartadas | % Descarte | Motivos principales del descarte |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Clientes (`customers`)** | 167 | 134 | 33 | 19,76 % | `customer_id` nulo (5), edades `< 18` o `> 100` (16), duplicados (12) |
| **Pedidos (`orders_shipments`)** | 853 | 609 | 244 | 28,60 % | `customer_id` nulo (26), `quantity <= 0` o `unit_price <= 0` (70), duplicados (53), pedidos sin cliente válido (95) |

---

## 4. Consultas SQL sobre la capa Gold

Con las tablas Gold ya generadas, se han lanzado cuatro consultas en Spark SQL para responder a las preguntas de negocio del enunciado:

### Pregunta 1: Top 5 de Ciudad + Categoría con mayor facturación y su ticket medio
Descartando los pedidos cancelados, **Bilbao** aparece en tres de las cinco primeras posiciones, aunque **Barcelona – Electrónica** es la combinación con el ticket medio más alto (**1.900,76 €**):

![Consulta SQL 1: Top 5 Ciudad y Categoría](../evidencias/05_consultas_sql_negocio_1.png)

### Pregunta 2: Transportista con peor % de entregas a tiempo (SLA On-Time) en pedidos `DELIVERED`
El operador con peores resultados en entregas completadas es **TransNorte**, con un **57,32 %** de entregas en plazo y un retraso medio de **0,93 días**, bastante por detrás de **ExpressIberia** (**66,10 %**):

![Consulta SQL 2: Rendimiento SLA por Carrier](../evidencias/05_consultas_sql_negocio_2.png)

### Pregunta 3: Clientes por segmento RFM y peso en el LTV total
De los **129 clientes activos** (con pedidos no cancelados), los grupos **Loyal High-Value** (30 clientes, 31,93 % del LTV) y **Champion** (21 clientes, 31,89 % del LTV) suman juntos el **63,82 %** de toda la facturación. Por otro lado, hay **20 clientes** en riesgo de abandono (**At Risk / Churn**) que acumulan 58.922,40 €:

![Consulta SQL 3: Segmentación RFM y LTV](../evidencias/05_consultas_sql_negocio_3.png)

### Pregunta 4: Porcentaje de pedidos descartados al pasar de Bronze a Silver
De los **853** pedidos que entraron en `bronze_orders_shipments`, **609** pasaron todas las validaciones en `silver_orders_shipments`, así que se filtraron **244 registros (28,60 %)**:

![Consulta SQL 4: Tasa de descarte Bronze a Silver](../evidencias/05_consultas_sql_negocio_4.png)

---

## 5. Cuadro de mando en Power BI Service

Para visualizar los resultados de forma interactiva, he conectado el archivo `iberian_logistics.pbix` a las tablas Gold y lo he publicado en **Power BI Service**, organizándolo en tres páginas:

1. **Comercial / Ventas:** Muestra la facturación total, el ticket medio, el número de pedidos y la evolución por meses, con filtros por ciudad y segmento de cliente (`VIP`, `ESTANDAR`, `BASICO`).
   ![Dashboard Power BI - Comercial y Ventas](../evidencias/06_dashboard_power_bi_1.png)

2. **Operaciones / SLA Logístico:** Compara el cumplimiento de plazos, los días medios de retraso y los costes de envío por transportista y ciudad mediante una matriz de colores.
   ![Dashboard Power BI - Operaciones y SLA](../evidencias/06_dashboard_power_bi_2.png)

3. **Fidelización y Segmentación RFM:** Resume cuántos clientes hay en cada nivel RFM, quiénes son los que más gastan y un gráfico de dispersión que cruza los días desde la última compra (`recency_days`) con el gasto acumulado (`monetary_ltv`).
   ![Dashboard Power BI - Fidelización RFM](../evidencias/06_dashboard_power_bi_3.png)
