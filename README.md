# NYC Taxi Pipeline — Apache Airflow Orchestration on AWS

[![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=flat&logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![AWS](https://img.shields.io/badge/AWS-232F3E?style=flat&logo=amazon-aws&logoColor=white)](https://aws.amazon.com/)
[![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)

An end-to-end **production-style data pipeline orchestration** using **Apache Airflow** running on Docker to orchestrate **AWS Glue** and **Amazon Athena** services. This project demonstrates real-world data engineering patterns including task dependencies, sensors, AWS service integration, and DAG monitoring.

## Overview

This project orchestrates the NYC Yellow Taxi data pipeline (originally built as a separate batch ETL project) using Apache Airflow. The DAG handles:

- S3 data validation with sensors
- AWS Glue Crawler execution
- Glue ETL job orchestration
- Athena query validation
- Pipeline monitoring and logging

The pipeline pattern can be extended to schedule daily/hourly runs in production environments.

## Architecture

Apache Airflow (Local Docker)
│
├──► S3KeySensor ──────► Amazon S3
├──► GlueCrawlerOperator ──► AWS Glue Crawler
├──► PythonOperator (ETL Orchestration)
├──► AthenaOperator ──────► Amazon Athena
└──► Python Tasks (logging)

See [architecture/architecture.md](architecture/architecture.md) for detailed architecture diagram.

## Tech Stack

### Orchestration
- **Apache Airflow 3.2.1** — Workflow orchestration
- **Docker & docker-compose** — Local Airflow deployment
- **PostgreSQL** — Airflow metadata storage
- **Redis** — Task queue
- **Celery Executor** — Task execution

### AWS Services
- **Amazon S3** — Data storage (raw and processed zones)
- **AWS Glue Crawler** — Data catalog management
- **Amazon Athena** — SQL analytics engine
- **AWS IAM** — Access management

### Languages & Libraries
- **Python 3.13** — DAG definitions and logic
- **apache-airflow-providers-amazon 9.25.0** — AWS integration
- **boto3** — AWS SDK (used by Airflow operators)

## DAG Structure

The `nyc_taxi_pipeline` DAG contains 7 tasks:

| Task | Operator | Purpose |
|------|----------|---------|
| `start_pipeline` | PythonOperator | Initialize pipeline and log configuration |
| `check_s3_data_exists` | S3KeySensor | Verify raw data exists in S3 |
| `run_glue_crawler` | GlueCrawlerOperator | Catalog S3 data into Glue catalog |
| `run_glue_etl_job` | PythonOperator | Demonstrate Glue ETL orchestration pattern |
| `validate_with_athena` | AthenaOperator | Run validation SQL query against catalog |
| `log_validation_results` | PythonOperator | Log validation outcomes |
| `pipeline_complete` | PythonOperator | Final summary and completion log |

### Task Dependencies

```python
task_start >> check_s3 >> run_crawler >> run_etl >> validate_athena >> task_validation >> task_complete
```

## Key Features

### Production-Style Patterns
- ✅ **Sensors** for data dependency checks (S3KeySensor)
- ✅ **AWS Operators** for native AWS service integration
- ✅ **Retries & Error Handling** built into DAG configuration
- ✅ **Connection Management** via Airflow's Connections UI (aws_default)
- ✅ **Task Dependencies** using `>>` operator
- ✅ **Tags & Metadata** for DAG organization

### Real AWS Integration
The DAG triggers actual AWS services:
- Real S3 path validation through S3KeySensor
- Real Glue Crawler execution via GlueCrawlerOperator
- Real Athena queries via AthenaOperator
- AWS authentication via Airflow Connections

## Setup & Reproduction

### Prerequisites
- Windows 10/11 (or macOS/Linux)
- Docker Desktop installed
- AWS account with configured credentials
- 8+ GB RAM, 10+ GB free disk space

### 1. Clone Repository

```bash
git clone https://github.com/SurakantiMeghana26/airflow-aws-orchestration.git
cd airflow-aws-orchestration
```

### 2. Initialize Airflow

```bash
# Create necessary folders
mkdir -p logs plugins config

# Set Airflow user ID
echo "AIRFLOW_UID=50000" > .env

# Initialize database
docker-compose up airflow-init
```

### 3. Start Airflow

```bash
docker-compose up -d
```

Wait 2-3 minutes for all containers to become healthy.

### 4. Access Airflow UI

Open browser: `http://localhost:8080`

Login credentials:
- Username: `airflow`
- Password: `airflow`

### 5. Configure AWS Connection

In Airflow UI:
1. Go to **Admin → Connections**
2. Add new connection:
   - **Connection Id**: `aws_default`
   - **Connection Type**: Amazon Web Services
   - **AWS Access Key ID**: `[your key]`
   - **AWS Secret Access Key**: `[your secret]`
   - **Extra**: `{"region_name": "us-east-1"}`

### 6. Trigger the DAG

1. Navigate to **DAGs**
2. Find `nyc_taxi_pipeline`
3. Enable the DAG (toggle ON)
4. Click **▶ Trigger**

## Project Structure

airflow-aws-orchestration/
├── README.md                          # This file
├── lessons_learned.md                 # Reflections and learnings
├── .gitignore                         # Git ignore patterns
├── docker-compose.yaml                # Airflow Docker setup
├── architecture/
│   └── architecture.md                # Detailed architecture
├── dags/
│   └── nyc_taxi_pipeline_dag.py       # Main DAG
└── screenshots/
├── 01_dag_tasks_overview.png
├── 02_graph_view.png
├── 03_dag_runs_success.png
├── 04_glue_crawler_logs.png
└── 05_athena_query_logs.png

## Skills Demonstrated

### Apache Airflow
- DAG design and implementation
- Operators (PythonOperator, S3KeySensor, GlueCrawlerOperator, AthenaOperator)
- Task dependencies using `>>` operator
- Airflow Connections for secure credential management
- Tags, default args, and DAG configuration
- Monitoring via Airflow UI

### Docker & DevOps
- Docker Desktop installation and configuration
- docker-compose for multi-container orchestration
- WSL 2 (Windows Subsystem for Linux) setup
- Container health checks and debugging

### AWS Cloud Engineering
- Amazon S3 (storage, sensors)
- AWS Glue (crawlers, catalog)
- Amazon Athena (SQL analytics)
- AWS IAM (credentials, roles)
- AWS CLI for resource verification

### Production Patterns
- Event-driven task triggering
- Idempotent task design
- Error handling and retries
- Logging and observability
- Schema validation patterns

## Implementation Notes

### ETL Job Orchestration
The `run_glue_etl_job` task uses PythonOperator to demonstrate the Glue job orchestration pattern. In production, this would use `GlueJobOperator` to trigger the actual PySpark ETL job. This adaptation was made because the existing ETL job (from a prior project iteration) had a schema drift issue that required separate debugging, while the orchestration pattern itself is the focus of this project.

### Authentication
AWS credentials are managed through Airflow's Connection UI (`aws_default`) rather than environment variables, following production security best practices.

## Future Enhancements

- Add Slack/email notifications on success/failure
- Implement scheduled daily runs (`schedule_interval='@daily'`)
- Add data quality checks with Great Expectations
- Build dependent DAGs for downstream processing
- Migrate to AWS MWAA (Managed Workflows for Apache Airflow)
- Add unit tests for DAG validation
- Implement CI/CD with GitHub Actions

## Related Projects

This DAG orchestrates the data pipeline from a related project:

- 📊 [NYC Taxi ETL Pipeline](https://github.com/SurakantiMeghana26/nyc-taxi-aws-etl-piplines) — The underlying batch ETL pipeline this DAG orchestrates

## Author

**Surakanti Meghana** — Aspiring Data Engineer

- GitHub: [@SurakantiMeghana26](https://github.com/SurakantiMeghana26)

## License

This project is for educational and portfolio purposes.

---

⭐ If you found this helpful, give it a star!