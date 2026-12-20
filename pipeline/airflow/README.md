# Apache Airflow Integration (Planned)

This directory is prepared for future DAG orchestration (`pipeline/airflow/dags/`, `plugins/`, `logs/`).

Airflow is intentionally **not installed** in Phase 1. In a later phase, DAGs will orchestrate:
1. Raw trek & weather ingestion checks
2. Data-quality validation & report publishing
3. PySpark Silver and Gold transformations
4. Optional Databricks job triggers and PostgreSQL + PostGIS loading
