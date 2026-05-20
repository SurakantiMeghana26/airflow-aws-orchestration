"""
Hello World DAG
First DAG to verify Airflow setup works.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# ============================================================
# Step 1: Default settings for all tasks
# ============================================================
default_args = {
    'owner': 'meghana',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# ============================================================
# Step 2: Python functions that tasks will run
# ============================================================
def say_hello():
    print("=" * 50)
    print("Hello from Apache Airflow!")
    print("This is task 1 running on your laptop")
    print("=" * 50)
    return "Task 1 complete!"

def say_goodbye():
    print("=" * 50)
    print("Task 2 running")
    print("This DAG was built by Meghana")
    print("Goodbye!")
    print("=" * 50)
    return "Task 2 complete!"

def show_summary():
    print("=" * 50)
    print("ALL TASKS COMPLETED SUCCESSFULLY!")
    print("Airflow is working perfectly!")
    print("=" * 50)
    return "DAG complete!"

# ============================================================
# Step 3: Define the DAG (pipeline)
# ============================================================
with DAG(
    dag_id='hello_world_dag',
    default_args=default_args,
    description='My first Airflow DAG',
    schedule=None,  # Don't auto-schedule, only run manually
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['learning', 'first-dag'],
) as dag:

    # Task 1: Print hello
    task_1_hello = PythonOperator(
        task_id='say_hello',
        python_callable=say_hello,
    )

    # Task 2: Run a bash command
    task_2_bash = BashOperator(
        task_id='check_system',
        bash_command='echo "Current time: $(date)"; echo "Running on Linux container"; ls -la /opt/airflow/',
    )

    # Task 3: Print goodbye
    task_3_goodbye = PythonOperator(
        task_id='say_goodbye',
        python_callable=say_goodbye,
    )

    # Task 4: Final summary
    task_4_summary = PythonOperator(
        task_id='show_summary',
        python_callable=show_summary,
    )

    # ============================================================
    # Step 4: Define task order (the pipeline flow)
    # ============================================================
    task_1_hello >> task_2_bash >> task_3_goodbye >> task_4_summary