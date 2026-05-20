# Architecture Diagram

## NYC Taxi Pipeline Orchestration


┌─────────────────────────────────────────────────────────────────┐
│                    LOCAL LAPTOP (Docker)                        │
│                                                                 │
│   ┌──────────────────────────────────────────┐                  │
│   │   Apache Airflow 3.2.1                   │                  │
│   │   (5 Docker Containers)                  │                  │
│   │                                          │                  │
│   │   - Webserver/API Server                 │                  │
│   │   - Scheduler                            │                  │
│   │   - Worker                               │                  │
│   │   - Triggerer                            │                  │
│   │   - PostgreSQL + Redis                   │                  │
│   │                                          │                  │
│   │   ┌──────────────────────────────────┐  │                  │
│   │   │   nyc_taxi_pipeline DAG          │  │                  │
│   │   │                                  │  │                  │
│   │   │   1. start_pipeline              │  │                  │
│   │   │              ↓                   │  │                  │
│   │   │   2. check_s3_data_exists ───────┼──┼─────► S3         │
│   │   │              ↓                   │  │                  │
│   │   │   3. run_glue_crawler ───────────┼──┼─────► Glue       │
│   │   │              ↓                   │  │      Crawler     │
│   │   │   4. run_glue_etl_job            │  │                  │
│   │   │              ↓                   │  │                  │
│   │   │   5. validate_with_athena ───────┼──┼─────► Athena     │
│   │   │              ↓                   │  │                  │
│   │   │   6. log_validation_results      │  │                  │
│   │   │              ↓                   │  │                  │
│   │   │   7. pipeline_complete           │  │                  │
│   │   └──────────────────────────────────┘  │                  │
│   └──────────────────────────────────────────┘                  │
└──────────────────────────────────────────────────┬──────────────┘
│
│ AWS API Calls
│ (via boto3)
▼
┌─────────────────────────────────────────────────────────────────┐
│                      AWS CLOUD (us-east-1)                      │
│                                                                 │
│   ┌──────────────────┐  ┌──────────────────┐  ┌──────────────┐ │
│   │  Amazon S3       │  │  AWS Glue        │  │ Amazon       │ │
│   │                  │  │                  │  │ Athena       │ │
│   │  nyc-taxi-de-    │  │  - Catalog       │  │              │ │
│   │  jd2026may13     │  │  - Crawlers      │  │  Queries     │ │
│   │                  │  │  - ETL Jobs      │  │  Parquet     │ │
│   │  raw/yellow_taxi │  │                  │  │  Files       │ │
│   │  processed/      │  │  nyc_taxi_db     │  │              │ │
│   │  athena-results  │  │  yellow_taxi     │  │              │ │
│   └──────────────────┘  └──────────────────┘  └──────────────┘ │
└─────────────────────────────────────────────────────────────────┘



## Components

### Apache Airflow (Local)
- **Orchestrator**: Manages task scheduling and execution
- **Operators Used**: PythonOperator, S3KeySensor, GlueCrawlerOperator, AthenaOperator
- **Connection**: aws_default (AWS credentials configured in Airflow UI)

### AWS Services (Cloud)
- **S3**: Storage for raw and processed taxi data
- **Glue Crawler**: Catalogs S3 data into Glue Data Catalog
- **Athena**: SQL-based analytics on Parquet data