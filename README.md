# RestaurantOps End-to-End Azure & Databricks Lakehouse

An end-to-end **Medallion Data Lakehouse** built on **Azure** and **Databricks** that unifies historical batch data from **Azure SQL Server (CDC)** with real-time order streams from **Azure Event Hubs**, enriches unstructured customer reviews using **Databricks Foundation Models (`ai_query`)**, and delivers two interactive **AI/BI Dashboards**.

---

## Architecture & Data Flow

```text
[1. OPERATIONAL SOURCES]
 ├── Azure SQL Database (restaurantops.dbo) ──► Change Data Capture (LSN Logs)
 │    ├── historical_orders (8,000 rows)
 │    ├── reviews (78 rows)
 │    └── customers (500), menu_items (146), restaurants (5)
 │
 └── Azure Event Hubs (eh-nsn-dbxproject / orders) ──► Kafka Surface (:9093)
      └── Real-time POS order JSON events

          │                                              │
          ▼                                              ▼

[2. BRONZE LAYER — Raw Ingestion & Checkpoints]
 ├── Lakeflow Connect (Managed CDC)               ├── Lakeflow Declarative Pipeline
 │    └── Catalog: restaurantops                  │    └── Catalog: rws_dbxproject
 │         ├── 00_landing (Staging Volumes)       │         └── 01_bronze
 │         ├── 01_bronze.historical_orders        │              └── orders (8,025 unified rows)
 │         └── 01_bronze.reviews                  │

          └──────────────────────┬───────────────────────┘
                                 │  (3-Level Unity Catalog Cross-Reads)
                                 ▼

[3. SILVER LAYER — Validated Facts, Dimensions & AI Enrichment]
 ├── restaurantops.02_silver (Managed CDC — SCD Type 1)
 │    └── dim_customers (500) | dim_menu_items (146) | dim_restaurants (5)
 │
 └── rws_dbxproject.02_silver (Lakeflow Declarative Streaming Tables)
      ├── fact_orders       ──► Timestamp parsing, weekend/hour features & 8 @dp.expect_all_or_drop rules
      ├── fact_order_items  ──► JSON array explode() into ~24,000 line-item rows
      └── fact_reviews      ──► Incremental LLM sentiment & issue extraction via ai_query()

                                 │
                                 ▼

[4. GOLD LAYER — Business Materialized Views & AI/BI Dashboards]
 └── rws_dbxproject.03_gold (Serverless Materialized Views)
      ├── d_sales_summary       ──► Incremental daily revenue, order counts, AOV & order-type mix
      ├── d_restaurant_reviews  ──► Star rating distribution & AI sentiment counts per location
      └── d_customer_360        ──► Lifetime spend, loyalty tiers, favorite item/restaurant & VIP flags
```

---

## Tech Stack & Azure/Databricks Services

* **Data Sources & Ingestion:** Azure SQL Database (Change Data Capture), Azure Event Hubs (Kafka protocol on port `9093`), Databricks Lakeflow Connect
* **Lakehouse & Governance:** Unity Catalog (cross-catalog architecture separating external ADLS Gen2 ingestion from Default Serverless storage), Delta Lake
* **Transformation & Quality:** Databricks Lakeflow Declarative Pipelines (`pyspark.pipelines` & Spark SQL), Streaming Tables, Materialized Views, `@dp.expect_all_or_drop`
* **Generative AI:** Databricks Model Serving (`ai_query` with `databricks-gpt-oss-20b`) for structured JSON extraction
* **Orchestration & BI:** Databricks Workflows (`wf_daily_master`), Databricks AI/BI Dashboards (`UNPIVOT`, cross-dataset filters)

---

## Repository Structure

```text
restaurantops-databricks-lakehouse/
├── README.md
├── LICENSE
├── .gitignore
├── docs/
│   ├── RestaurantOps_Dashboards.pdf
│   └── screenshots/
│       ├── 01_silver_pipeline_lineage.png
│       ├── 02_gold_pipeline_lineage.png
│       ├── 03_workflow_dag.png
│       ├── 04_dashboard_chain_performance.png
│       └── 05_dashboard_review_insights.png
├── ingestion/
│   ├── sql_server_cdc_setup.sql
│   ├── lakeflow_connect_bronze.yaml
│   ├── lakeflow_connect_silver_dims.yaml
│   ├── eventhub_order_producer.py
│   └── bronze_eventhub_orders.py
├── transformations/
│   ├── silver/
│   │   ├── fact_orders.py
│   │   ├── fact_order_items.py
│   │   └── fact_reviews.sql
│   └── gold/
│       ├── d_sales_summary.py
│       ├── d_restaurant_reviews.py
│       └── d_customer_360.py
└── sql_analytics/
    └── dashboard_queries.sql
```

---

## Key Engineering Highlights

1. **Hybrid Incremental Ingestion:** Combined LSN-based SQL Server CDC (`Lakeflow Connect`) with offset-tracked Kafka streaming (`Event Hubs`) so both batch dimension updates and live POS orders process incrementally without full reloads.
2. **Cross-Catalog Unity Catalog Separation:** Isolated external ADLS Gen2-backed managed ingestion (`restaurantops`) from Serverless Lakeflow transformation catalogs (`rws_dbxproject`), referencing tables via full 3-level namespaces.
3. **Automated Data Quality Guardrails:** Implemented 13 declarative expectations across Silver fact tables to quarantine invalid IDs, negative amounts, unsupported payment methods, or malformed LLM outputs before reaching Gold.
4. **Cost-Controlled Incremental LLM Inference:** Built `fact_reviews` as a checkpointed Streaming Table (`FROM STREAM(...)`) calling `ai_query()`, guaranteeing each customer review incurs LLM inference cost strictly once upon arrival.
5. **Incremental vs. Full Recompute Gold Modeling:** Leveraged Serverless incremental refresh for additive daily sales aggregations (`d_sales_summary`) while using window-ranked Materialized Views (`d_customer_360`) for lifetime customer profiling.

---

## Pipeline & Dashboard Previews

### 1. Silver & Gold Lakeflow Declarative Pipelines

#### Silver Transformation Pipeline (`fact_orders`, `fact_order_items`, `fact_reviews`)
![Silver Pipeline Lineage](docs/screenshots/01_silver_pipeline_lineage.png)

#### Gold Materialized Views Pipeline (`d_sales_summary`, `d_restaurant_reviews`, `d_customer_360`)
![Gold Pipeline Lineage](docs/screenshots/02_gold_pipeline_lineage.png)

---

### 2. End-to-End Orchestration Workflow (`wf_daily_master`)
![Workflow DAG](docs/screenshots/03_workflow_dag.png)

---

### 3. Interactive AI/BI Dashboards

> 📄 **[Download Full High-Resolution Dashboard Export (PDF)](docs/RestaurantOps_Dashboards.pdf)**

#### Restaurant Chain Performance Dashboard
![Restaurant Chain Performance Dashboard](docs/screenshots/04_dashboard_chain_performance.png)

#### Review Insights & AI Sentiment Dashboard
![Review Insights Dashboard](docs/screenshots/05_dashboard_review_insights.png)

---

## How to Reproduce

1. **Azure SQL Setup:** Run `ingestion/sql_server_cdc_setup.sql` on your Azure SQL database to enable CDC on all 5 source tables.
2. **Managed CDC Ingestion:** Configure `ingestion/lakeflow_connect_bronze.yaml` and `ingestion/lakeflow_connect_silver_dims.yaml` in Databricks Lakeflow Connect pointing to your SQL Server connection (`conn_restaurantops`).
3. **Event Hubs Streaming:** Set `eh.namespace`, `eh.name`, and `eh.connectionString` in your Event Hubs pipeline configuration, run `ingestion/bronze_eventhub_orders.py`, and stream sample orders using `ingestion/eventhub_order_producer.py`.
4. **Silver & Gold Pipelines:** Deploy the files under `transformations/silver/` and `transformations/gold/` as Lakeflow Declarative Pipelines in Unity Catalog.
5. **Orchestration & BI:** Chain the pipelines inside a Databricks Workflow (`wf_daily_master`) and build the AI/BI dashboards using `sql_analytics/dashboard_queries.sql`.
