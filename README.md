# PeopleFlow — End-to-End HR Data Pipeline on Google Cloud

**English** · [Français](README.fr.md)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-Cloud_Composer-017CEE?logo=apacheairflow&logoColor=white)
![Cloud Run](https://img.shields.io/badge/Cloud_Run-4285F4?logo=googlecloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)
![Cloud Build](https://img.shields.io/badge/CI%2FCD-Cloud_Build-4285F4?logo=googlecloud&logoColor=white)

I built a batch pipeline to make HR data available for SQL analysis. It moves a CSV from Cloud Storage into BigQuery so an analyst can compare payroll, overtime and leave across **12 months**.

**Verified on 15 December 2026.** A manual Airflow run reported **12,000 rows loaded**. BigQuery showed **48,000 rows in the table** when I checked it. The first figure measures one load. The second counts all rows stored, including any repeats.

![Airflow task log showing rows_loaded of 12000, the source CSV and the BigQuery table](docs/images/load-log.jpg)

---

## What this project demonstrates

| Skill | Where |
| --- | --- |
| **Orchestration** with Apache Airflow on Cloud Composer (schedule, retries, no catchup) | [dags/hr_snapshot_pipeline_dag.py](dags/hr_snapshot_pipeline_dag.py) |
| **Serverless ingestion**: a containerized Python service on Cloud Run | [main.py](main.py), [Dockerfile](Dockerfile) |
| **Warehouse loading**: BigQuery load jobs read straight from Cloud Storage | `load_table_from_uri` in [main.py](main.py) |
| **CI/CD**: every push to `main` builds an image tagged with the Git commit | [cloudbuild.yaml](cloudbuild.yaml), Artifact Registry |
| **Service-to-service auth**: the DAG calls Cloud Run with a Google ID token | `fetch_id_token` in the DAG |
| **Verification and honest trade-offs**: row counts checked in BigQuery, duplicate and security risks documented | [Validate the result](#5-validate-the-result) |

## Architecture

```mermaid
flowchart TD
    Git[GitHub · main] --> Build[Cloud Build] --> Registry[Artifact Registry]
    Registry -->|Manual deployment| Run[Cloud Run · Python]
    DAG[Cloud Composer · Airflow] -->|Daily or manual POST| Run
    Run -->|Submit load job| BQ[BigQuery]
    GCS[Cloud Storage · CSV] -->|Read file| BQ
```

Airflow decides **when** to run. Cloud Run describes **what** to load. BigQuery reads the file directly, so the CSV never passes through an Airflow worker.

## From source file to verified load

### 1. Stage the HR data

I placed `fct_hr_snapshot.csv` in a nonpublic bucket in Paris (`europe-west9`). The file contains 16 columns and 12,000 data rows. A fixed path lets the file producer and the scheduled task work independently. The file must be present before the task starts.

<details><summary>Cloud Storage · source object and access status</summary>

![HR CSV in the upload bucket](docs/images/cloud-storage.jpg)

</details>

### 2. Package and version the Python service

The [Dockerfile](Dockerfile) installs the [dependencies](requirements.txt) on Python 3.12 and serves `load_hr_snapshot` on port 8080. A push to `main` triggers [Cloud Build](cloudbuild.yaml), which builds and publishes the image. I use the short Git commit hash as the tag so I can trace an image back to its source.

<details><summary>Cloud Build and Artifact Registry · follow commit fadc73f from build to image</summary>

![Successful build triggered by a push to main](docs/images/cloud-build.png)

![Registry image versions including the matching tag fadc73f](docs/images/registry.jpg)

</details>

### 3. Deploy the loader and check access

I deployed the image separately to Cloud Run. Revision `00004-c8g` served 100% of traffic at capture time. The [Python handler](main.py) submits a BigQuery load job, skips the CSV header and waits for the job to finish before returning its row count.

The DAG sends a Google ID token. **Cloud Run currently allows public invocation**, so anyone who can reach the endpoint can start a load. My first production change would be to require IAM authentication and grant Cloud Run Invoker to the Composer service account. The loader needs permission to read the object, create BigQuery jobs and write to the destination table.

<details><summary>Cloud Run · traffic distribution and authentication setting</summary>

![Four revisions with all traffic routed to the latest](docs/images/cloud-run.jpg)

![Allow public access selected in Cloud Run](docs/images/security.jpg)

</details>

### 4. Orchestrate the load

I used Cloud Composer to host the [Airflow DAG](dags/hr_snapshot_pipeline_dag.py). Its single Python task sends an HTTP POST with a 120-second timeout. The daily schedule allows manual runs too. Disabling catchup avoids automatically replaying past dates against today’s file. An HTTP error fails the task and Airflow allows one retry.

<details><summary>Composer and Airflow · running environment and successful manual task</summary>

![Running airflow-orchestrator environment in europe-west9](docs/images/composer.jpg)

![Successful trigger_load_hr_snapshot task on 15 December](docs/images/airflow.jpg)

</details>

### 5. Validate the result

The task log above shows the source URI, destination and output count returned by the loader. I checked the table schema and total separately in BigQuery.

<details><summary>BigQuery · 16 fields and 48,000 stored rows</summary>

![Destination schema with payroll, leave and movement fields](docs/images/schema.jpg)

![BigQuery storage details showing 48,000 rows](docs/images/bigquery.jpg)

</details>

**Handling retries.** The loader uses `WRITE_APPEND`. If the file stays in place, the next daily run adds the same rows again. A timeout can also trigger a retry while the original job finishes. I would use the bucket, object name and object generation to identify each load, then check the existing job before retrying. This would let a replacement file load once while preventing repeats of the same version.

## Reproduce and check one load

1. Create an upload bucket and an existing BigQuery table matching the [schema](docs/images/schema.jpg) in a compatible location. Set the project, bucket, dataset and table in [main.py](main.py). Supply a matching CSV named `fct_hr_snapshot.csv`.
2. Create the Docker repository `hr-pipeline` in `europe-west9`. Connect the GitHub trigger to [cloudbuild.yaml](cloudbuild.yaml) and give its build identity permission to publish images and write logs.
3. Deploy the tagged image with the runtime permissions described in step 3. Require authentication and grant the Composer identity permission to invoke the service.
4. Set `FUNCTION_URL` in the DAG, upload it to the Composer DAG folder and place the CSV in the bucket. Run the query below before and after one manual trigger with no concurrent writes. Compare the difference with `rows_loaded` in the task log.

```sql
SELECT COUNT(*) AS total_rows
FROM `YOUR_PROJECT.hr_dataset.fct_hr_snapshot_unpartitioned`;
```

## Project structure

```text
.
├── dags/
│   └── hr_snapshot_pipeline_dag.py  # Airflow DAG: daily POST to the Cloud Run loader
├── main.py                          # Cloud Run handler: GCS -> BigQuery load job
├── Dockerfile                       # Python 3.12 image served by functions-framework
├── requirements.txt                 # Python dependencies
├── cloudbuild.yaml                  # build + push the image on every push to main
└── docs/images/                     # GCP screenshots used in this README
```

## What I would add next

- **Private Cloud Run service**: require IAM authentication and grant Cloud Run Invoker to the Composer service account only.
- **Idempotent loads**: key each load on bucket + object + generation so retries and daily runs never duplicate rows.
- **Partitioned table**: partition the BigQuery table by snapshot month to cut query cost.
- **Event-driven trigger**: start the DAG when a new file lands (GCS sensor or Eventarc) instead of on a fixed schedule.
- **Configuration and deploy in CI**: move project, bucket and table names to environment variables, and add a `gcloud run deploy` step to Cloud Build.

## About

Built by **Aymane Ennaqadi**, Data Engineer.

[![LinkedIn](https://img.shields.io/badge/LinkedIn-ennaqadi--aymane-0A66C2?logo=linkedin&logoColor=white)](https://www.linkedin.com/in/ennaqadi-aymane)
[![GitHub](https://img.shields.io/badge/GitHub-aymaneEnnaqadi-181717?logo=github&logoColor=white)](https://github.com/aymaneEnnaqadi)
