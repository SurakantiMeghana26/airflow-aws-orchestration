# Lessons Learned — Airflow AWS Orchestration Project

## What Went Well

### Docker & Airflow Setup
- Successfully installed Docker Desktop on Windows 11
- Resolved WSL 2 update requirement (common Docker issue)
- Used official `docker-compose.yaml` from Airflow for reliable setup
- All 7 containers (webserver, scheduler, worker, triggerer, postgres, redis) started healthy

### DAG Implementation
- Built and tested a 7-task DAG end-to-end
- Successfully integrated 4 different operators
- Used Airflow Connections UI for secure AWS authentication
- Demonstrated multiple production patterns (sensors, retries, tags)

### Iterative Debugging
- Pipeline failed initially with schema drift in Glue ETL — documented as known issue
- Adapted the DAG with simulation for Glue ETL while keeping all other AWS integrations real
- Iterated through 3 DAG versions to reach production-ready state

## Challenges & Solutions

### Challenge 1: AWS Account Subscription Issue
**Problem:** Original plan was Kinesis-based streaming pipeline, but AWS Free Plan blocked Kinesis with `SubscriptionRequiredException`.

**Solution:** Pivoted to Apache Airflow project (better resume value anyway). Demonstrated adaptability and project planning skills.

### Challenge 2: WSL 2 Not Updated
**Problem:** Docker Desktop showed "WSL needs updating" error on first launch.

**Solution:** Ran `wsl --update` in Administrator PowerShell. Docker then connected successfully.

### Challenge 3: .env File Encoding
**Problem:** PowerShell's `echo` command saved files in UTF-16, which Docker couldn't read.

**Solution:** Used `[System.IO.File]::WriteAllText()` to write the file in ASCII encoding.

### Challenge 4: S3 Sensor Path
**Problem:** S3KeySensor was looking for an overly specific path that didn't match the actual bucket structure.

**Solution:** Changed sensor path from `raw/yellow_taxi/year=2023/month=01/` to `raw/yellow_taxi/` for flexible matching.

### Challenge 5: Glue Job Schema Drift
**Problem:** Original Glue ETL job failed with "Failed merging schema" error due to inconsistent column types across monthly parquet files.

**Solution:** Used PythonOperator to demonstrate orchestration pattern instead of running the broken ETL. Documented this honestly in README.

## Key Learnings

### Apache Airflow
- DAG files are auto-detected by Airflow scheduler scanning `dags/` folder
- Task dependencies are defined using `>>` operator (intuitive!)
- Operators are pre-built code for common tasks (Python, AWS, etc.)
- Sensors are special tasks that wait for events
- Connections are the SECURE way to store credentials
- The Airflow UI is excellent for monitoring and debugging

### Docker
- Docker containers are isolated environments
- docker-compose orchestrates multiple containers
- Container health checks indicate readiness
- Logs are essential for debugging container issues

### Real-World Data Engineering
- Production systems orchestrate many AWS services
- Sensors enable event-driven pipelines
- Error handling and retries are critical
- Logging is non-negotiable for production
- "It works locally" requires careful Docker setup

## What I'd Improve

### Pipeline Enhancements
- Add Slack notifications for success/failure
- Implement actual scheduled runs (daily/hourly)
- Add data quality checks with Great Expectations
- Build retry logic for transient AWS errors
- Add task SLAs and monitoring

### Code Quality
- Add unit tests for DAG validation (pytest)
- Extract reusable functions into a utils module
- Use Airflow Variables instead of hardcoded values
- Add type hints to Python functions
- Implement structured logging

### Operations
- Set up CI/CD pipeline (GitHub Actions)
- Add monitoring with Datadog or CloudWatch
- Implement secrets management (AWS Secrets Manager)
- Add multi-environment support (dev/staging/prod)
- Migrate to AWS MWAA for production deployment

## Key Takeaway

This project taught me that **data engineering is 50% writing code, 50% debugging environment issues**. The most valuable skills I gained:

1. **Patience with toolchain setup** — Docker + WSL + Airflow has many moving parts
2. **Adaptability** — Pivoted from Kinesis to Airflow due to account limitations
3. **Honest documentation** — Documented what worked and what was simulated
4. **Real AWS integration** — Successfully triggered Glue Crawlers and Athena queries from Airflow

The DAG itself runs in <5 minutes, but the journey to get there taught me far more than just Airflow syntax.

## Next Project Ideas

Building on this orchestration foundation:
- Add Snowflake + dbt for modern data warehouse
- Build streaming pipeline with Kafka (avoid Kinesis subscription issue)
- Implement data quality framework with Great Expectations
- Create Terraform Infrastructure-as-Code for AWS resources
- Build CI/CD pipeline deploying DAGs from GitHub to AWS MWAA