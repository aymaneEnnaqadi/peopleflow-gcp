# Pipeline — GCS + Cloud Run function, triggered by Airflow

**Pipeline**

## Objective

One file, one function: `fct_hr_snapshot.csv` sits in a GCS bucket, and
an Airflow DAG tells a Cloud Run function to load it into
`hr_dataset.fct_hr_snapshot_unpartitioned` (the table from
`lesson_5_bigquery`) on demand.

```
GCS bucket (fct_hr_snapshot.csv already uploaded)
   ↑ read by
Cloud Run function (main.py: load_hr_snapshot) ← HTTP POST + ID token
   ↑ triggered by
Airflow DAG (dags/hr_snapshot_pipeline_dag.py), on Cloud Composer
         → BigQuery load job (append into fct_hr_snapshot_unpartitioned)
```

### Why Airflow instead of Eventarc

An earlier version of this lab wired a GCS → Eventarc trigger straight
to the function: upload a file, Eventarc notices, the function runs
automatically. That's a **push** model and it's genuinely the simpler
wiring for a single file landing once.

This version swaps it for a **pull** model: Airflow decides when the
function runs (on a schedule, or a manual "Trigger DAG" click), the
same way `lesson_5_airflow` and the capstone project both call Cloud
Run functions from a DAG. Nothing watches the bucket anymore — the
function just reads whatever is at `gs://.../fct_hr_snapshot.csv` when
it's called, so the file has to already be there. The trade-off to
point out to students: push reacts to data arriving, pull reacts to a
schedule or a human — most real orchestrated pipelines (and the rest
of this course) use the pull model, because it's easier to retry,
backfill, and chain after other tasks.

## Project layout

```
lesson_5_pipeline/
├── README.md
├── main.py           <- the one function: load_hr_snapshot (HTTP-triggered)
├── requirements.txt
├── Dockerfile
├── cloudbuild.yaml    <- builds the image and pushes it to Artifact Registry (deploy is a separate step)
└── dags/
    └── hr_snapshot_pipeline_dag.py   <- Airflow DAG that triggers the function
```

## Prerequisite

This lab loads into `hr_dataset.fct_hr_snapshot_unpartitioned`, created in
`lesson_5_bigquery`. Run that lab's `sql/00` and `sql/01` first if you
haven't (the table must exist — this function only appends to it).

You'll also need a Cloud Composer environment to run the DAG. If you've
already created `bootcamp-composer` for `lesson_5_airflow`, reuse it —
otherwise follow that lab's "Deploying to Cloud Composer" step 1 first.

## Setup

Replace `your-project-id` below with your real project ID everywhere.

### 1. Enable the APIs

```bash
gcloud services enable run.googleapis.com artifactregistry.googleapis.com \
  storage.googleapis.com cloudbuild.googleapis.com \
  --project=your-project-id
```

### 2. Create the Artifact Registry repo and the upload bucket

```bash
gcloud artifacts repositories create hr-pipeline \
  --repository-format=docker \
  --location=europe-west9 \
  --project=your-project-id

gcloud storage buckets create gs://your-project-id-hr-uploads \
  --location=europe-west9 \
  --project=your-project-id
```

### 3. Build the image and push it to Artifact Registry

`gcloud builds submit` runs as the **Cloud Build service account**
(`{PROJECT_NUMBER}@cloudbuild.gserviceaccount.com`), not as you. On
projects created after mid-2024, this account no longer gets the old
automatic Editor role, so the first build fails with a permission
error unless you grant it explicitly:

```bash
PROJECT_NUMBER=$(gcloud projects describe your-project-id --format='value(projectNumber)')

gcloud projects add-iam-policy-binding your-project-id \
  --member="serviceAccount:${PROJECT_NUMBER}@cloudbuild.gserviceaccount.com" \
  --role="roles/artifactregistry.writer"

gcloud projects add-iam-policy-binding your-project-id \
  --member="serviceAccount:${PROJECT_NUMBER}@cloudbuild.gserviceaccount.com" \
  --role="roles/logging.logWriter"
```

```bash
cd lesson_5_pipeline
gcloud builds submit --config=cloudbuild.yaml --project=your-project-id
```

This runs the 2 steps in `cloudbuild.yaml`: build the image, push it to the
`hr-pipeline` Artifact Registry repo. Nothing is deployed yet — check
Artifact Registry to confirm the image landed:

```bash
gcloud artifacts docker images list \
  europe-west9-docker.pkg.dev/your-project-id/hr-pipeline \
  --project=your-project-id
```

### 4. Deploy that image to Cloud Run

```bash
gcloud run deploy load-hr-snapshot \
  --image=europe-west9-docker.pkg.dev/your-project-id/hr-pipeline/load-hr-snapshot:latest \
  --region=europe-west9 \
  --no-allow-unauthenticated \
  --project=your-project-id
```

`cloudbuild.yaml` tags the image `$SHORT_SHA` (the build's short commit
hash), not `latest` — replace `latest` above with the actual tag shown by
step 3's `gcloud artifacts docker images list`, or in the Cloud Build logs.

The function is private (`--no-allow-unauthenticated`) — only callers
that present a valid ID token (like the DAG below) can invoke it.

### 5. Grant the two runtime service accounts what they each need

Two different identities are involved from here on — don't merge their
permissions, even though by default they happen to be the *same*
Compute Engine default SA (unless you picked custom ones):

**a) The Cloud Run service's own runtime identity** — this is who
`main.py` runs *as* when the function executes, so it's the one that
needs to talk to BigQuery and read the CSV from GCS:

```bash
PROJECT_NUMBER=$(gcloud projects describe your-project-id --format='value(projectNumber)')
RUNTIME_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"  # or your --service-account if you set a custom one on deploy

gcloud projects add-iam-policy-binding your-project-id \
  --member="serviceAccount:${RUNTIME_SA}" \
  --role="roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding your-project-id \
  --member="serviceAccount:${RUNTIME_SA}" \
  --role="roles/bigquery.jobUser"

gcloud storage buckets add-iam-policy-binding gs://your-project-id-hr-uploads \
  --member="serviceAccount:${RUNTIME_SA}" \
  --role="roles/storage.objectViewer"
```

**b) Composer's own service account** — this is who the DAG task runs
*as*, so it's the one that needs permission to call the (private)
Cloud Run service over HTTP:

```bash
COMPOSER_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"  # same account as (a) by default

gcloud run services add-iam-policy-binding load-hr-snapshot \
  --region=europe-west9 \
  --project=your-project-id \
  --member="serviceAccount:${COMPOSER_SA}" \
  --role="roles/run.invoker"
```

Composer does **not** need any BigQuery role for this DAG — it never
touches BigQuery directly, it only POSTs to the function and lets the
function's own identity do the BigQuery work.

### 6. Upload the DAG

```bash
gcloud composer environments describe bootcamp-composer \
  --location=europe-west9 --project=your-project-id \
  --format="value(config.dagGcsPrefix)"

gcloud storage cp dags/hr_snapshot_pipeline_dag.py gs://<dags-bucket>/dags/
```

(or drag-and-drop it into that folder via the Cloud Storage console).
Composer syncs new DAGs within a minute or two.

### 7. Trigger it

First, make sure the file is actually in the bucket — nothing uploads
it for you anymore:

```bash
gcloud storage cp ../lesson_5_bigquery/data/fct_hr_snapshot.csv \
  gs://your-project-id-hr-uploads/
```

Then: Console → **Composer** → your environment → **Open Airflow UI** →
find `hr_snapshot_pipeline` in the DAG list → toggle it **On** → click
the **▶ Trigger DAG** button.

Check it landed:

```bash
bq query --use_legacy_sql=false \
  'SELECT COUNT(*) FROM `your-project-id.hr_dataset.fct_hr_snapshot_unpartitioned`'
```

(1179 if this is the first load; re-triggering the DAG against the same
file appends another 1179 rows — `main.py` uses `WRITE_APPEND`, on
purpose, to keep the function itself simple. See exercises for what a
production version would need instead.)

Watch it happen live: `gcloud run services logs tail load-hr-snapshot --region=europe-west9`
(the Cloud Run side), and the task logs in the Airflow UI (the DAG side).
