# Architecture Diagram

## NYC Taxi Pipeline Orchestration

```
┌───────────────────────────────────────────────────────────┐
│              LOCAL LAPTOP (Docker)                        │
│                                                           │
│   ┌─────────────────────────────────────────────────┐    │
│   │   Apache Airflow 3.2.1                          │    │
│   │   (5 Docker Containers)                         │    │
│   │                                                  │    │
│   │   - Webserver/API Server                        │    │
│   │   - Scheduler                                    │    │
│   │   - Worker                                       │    │
│   │   - Triggerer                                    │    │
│   │   - PostgreSQL + Redis                           │    │
│   │                                                  │    │
│   │   ┌──────────────────────────────────────┐     │    │
│   │   │   nyc_taxi_pipeline DAG              │     │    │
│   │   │                                       │     │    │
│   │   │   1. start_pipeline                  │     │    │
│   │   │             ↓                         │     │    │
│   │   │   2. check_s3_data_exists ───────────┼─────┼────┐
│   │   │             ↓                         │     │    │
│   │   │   3. run_glue_crawler ───────────────┼─────┼────┤
│   │   │             ↓                         │     │    │
│   │   │   4. run_glue_etl_job                │     │    │
│   │   │             ↓                         │     │    │
│   │   │   5. validate_with_athena ───────────┼─────┼────┤
│   │   │             ↓                         │     │    │
│   │   │   6. log_validation_results          │     │    │
│   │   │             ↓                         │     │    │
│   │   │   7. pipeline_complete               │     │    │
│   │   └──────────────────────────────────────┘     │    │
│   └─────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────┬───────────┘
                                                │
                                                │ AWS API Calls
                                                │ (via boto3)
                                                ▼
┌──────────────────────────────────────────────────────────┐
│            AWS CLOUD (us-east-1)                         │
│                                                          │
│   ┌──────────────┐  ┌─────────────┐  ┌──────────────┐   │
│   │  Amazon S3   │  │  AWS Glue   │  │   Amazon     │   │
│   │              │  │             │  │   Athena     │   │
│   │ nyc-taxi-de- │  │ - Catalogs  │  │              │   │
│   │ jd2026may13  │  │ - Crawlers  │  │   Queries    │   │
│   │              │  │ - ETL Jobs  │  │   Parquet    │   │
│   │ raw/         │  │             │  │   Files      │   │
│   │ processed/   │  │ nyc_taxi_db │  │              │   │
│   │ athena-      │  │ yellow_taxi │  │              │   │
│   │ results/     │  │             │  │              │   │
│   └──────────────┘  └─────────────┘  └──────────────┘   │
└──────────────────────────────────────────────────────────┘
```

## Components

### Apache Airflow (Local)
- **Orchestrator**: Manages task scheduling and execution
- **Operators Used**: PythonOperator, S3KeySensor, GlueCrawlerOperator, AthenaOperator
- **Connection**: aws_default (AWS credentials configured in Airflow UI)

### AWS Services (Cloud)
- **S3**: Storage for raw and processed taxi data
- **Glue Crawler**: Catalogs S3 data into Glue Data Catalog
- **Athena**: SQL-based analytics on Parquet data

## Data Flow

1. **Airflow Scheduler** detects DAG file in `dags/` folder
2. **DAG triggered** (manually or scheduled)
3. **Sensor** (S3KeySensor) verifies S3 data exists
4. **GlueCrawlerOperator** triggers Glue Crawler to update catalog
5. **PythonOperator** demonstrates ETL job orchestration
6. **AthenaOperator** runs validation SQL query
7. **PythonOperator** logs final results
