# Product Performance Mart & Orchestration

Modern data workflows project built around the Olist dataset, combining dbt modeling, data quality testing, documentation, and Dockerized orchestration in Apache Airflow.

## Highlights
- **dbt Core project** (`dbt/my_project`) with staging, intermediate, and mart layers producing multiple fact tables (`fact_orders`, `fact_orders_geography`, `fact_seller_performance`, `fact_product_performance`).
- **Data quality** enforced via schema tests (built-in `not_null`, `unique`, reusable `non_negative`, and custom checks).
- **Comprehensive docs** using dbt `schema.yml` descriptions and lineage exploration via `dbt docs`.
- **Source ingestion** triggered by Airflow DAG `load_olist_dataset_to_snowflake` (`Airflow/dags/olist.py`), which reads Kaggle’s Olist CSVs (per [activity instructions](02_airflow_dbt_snowflake_introduction/exercise/activity_2_load_olist_data_to_snowflake.md)), loads them to Snowflake, and feeds the downstream dbt models.
- **Containerized execution** through a dedicated dbt Docker image published as `deelenv/dbt-product-mart:latest`.
- **Airflow orchestration** (`Airflow/dags/dbt_product_performance_mart.py`) leveraging `DockerOperator` to run dbt commands end-to-end.

## Repository Layout
```
.
├── Airflow/                      # Airflow stack (docker-compose, DAGs, configs)
├── dbt/
│   ├── Dockerfile                # Builds the dbt runtime image
│   ├── .dockerignore
│   ├── profiles.yml              # Snowflake profile baked into the image
│   └── my_project/               # dbt project (models, tests, macros, docs)
└── PROJECT_OVERVIEW.md           # This file
```

## dbt Workflow
1. **Sources & Staging** – `models/sources.yml` + `models/staging/` clean the raw Olist tables that were first staged into Snowflake by the ingestion DAG (`olist.py`).
2. **Intermediate models** – Joins/enrichments such as `int_orders_customers_clean` and `int_product_performance`.
3. **Marts** – Business-ready facts with documentation/tests defined in `models/marts/schema.yml`.
4. **Testing** – Run `dbt test -s <model>` to validate `not_null`, `unique`, `non_negative`, and custom SQL tests.
5. **Docs** – Generate lineage and column docs with `dbt docs generate && dbt docs serve`.

## Docker Image
Build context: `dbt/`

```bash
cd dbt
docker build -t deelenv/dbt-product-mart:latest .
docker push deelenv/dbt-product-mart:latest
```

Image includes:
- Python 3.11 slim base
- `dbt-core` + `dbt-snowflake`
- Project code copied to `/app/my_project`
- `profiles.yml` baked into `/root/.dbt/profiles.yml`

Run a model locally:

```bash
docker run --rm -it deelenv/dbt-product-mart:latest \
  dbt run --project-dir /app/my_project --select +fact_product_performance
```

## Airflow Orchestration
- Upstream ingestion DAG: `load_olist_dataset_to_snowflake` (`Airflow/dags/olist.py`), which copies Kaggle CSVs into Snowflake via chunked Pandas loads with duplicate protection.
- Mart DAG: `dbt_product_performance_mart` in `Airflow/dags/dbt_product_performance_mart.py`
- Uses `DockerOperator` tasks: `dbt deps → dbt clean → dbt compile → dbt run → dbt test`
- Assumes the Airflow scheduler/worker containers mount `/var/run/docker.sock` so they can launch the dbt image.
- Adjust `DOCKER_IMAGE` or inject secrets via env vars as needed.

### Running Airflow Locally
1. From `05_weekly_project/week-5-product-perf-mart/`, run `docker compose up -d`.
2. Ensure the compose services mount the Docker socket and any required volumes.
3. Trigger the DAG via the Airflow UI once the scheduler detects it.

## Verification Checklist
- `dbt run -s fact_product_performance` succeeds.
- `dbt test -s fact_product_performance` passes all assertions.
- Airflow DAG finishes all Dockerized tasks without errors.
- `dbt docs serve` shows column descriptions and lineage for every fact model.

## Next Steps
- Parameterize the Airflow DAG for additional environments/models.
- Add CI automation to build/push the dbt image on every main-branch change.
- Extend tests with source freshness checks and more granular custom validations.
