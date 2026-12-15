"""
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


FUNCTION_URL = "https://load-hr-snapshot-1039516788730.europe-west9.run.app"



def trigger_load_hr_snapshot(**_) -> None:
    """Calls the Cloud Run function with an authenticated ID token --
    the standard way one GCP service calls another private Cloud Run
    service. Raises (failing the task) on any non-2xx response, e.g.
    if fct_hr_snapshot.csv hasn't been uploaded to the bucket yet."""
    import google.auth.transport.requests
    import google.oauth2.id_token
    import requests

    auth_req = google.auth.transport.requests.Request()
    id_token = google.oauth2.id_token.fetch_id_token(auth_req, FUNCTION_URL)

    response = requests.post(
        FUNCTION_URL,
        headers={"Authorization": f"Bearer {id_token}"},
        timeout=120,
    )
    response.raise_for_status()
    print(response.json())


with DAG(
    dag_id="hr_snapshot_pipeline",
    description="Load fct_hr_snapshot.csv from GCS into BigQuery via the load-hr-snapshot Cloud Run function.",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"owner": "data-eng-bootcamp", "retries": 1},
    tags=["lesson_5", "pipeline", "hr"],
) as dag:

    trigger_load_hr_snapshot_task = PythonOperator(
        task_id="trigger_load_hr_snapshot",
        python_callable=trigger_load_hr_snapshot,
    )
