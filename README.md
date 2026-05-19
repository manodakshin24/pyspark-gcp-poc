# PySpark GCP POC

A simple PySpark proof of concept that reads social media usage data from Google Cloud Storage, performs a small set of transformations, and writes insight tables to BigQuery using Dataproc.

## What it does

- Reads `genz_social_media_usage_1M.csv` from GCS
- Cleans and normalizes key columns
- Builds two insight outputs:
  - engagement quality by platform and age band
  - heavy usage hotspots by country and age band
- Writes results to BigQuery

## Data source

Input CSV:
- `gs://social-media-use/data/genz_social_media_usage_1M.csv`

Expected columns:
- `age`
- `gender`
- `country`
- `daily_usage_hours`
- `primary_platform`
- `avg_session_minutes`
- `mental_health_score`
- `addiction_level`
- `screen_time_before_sleep`

## Output

BigQuery dataset:
- `project-bad2bf27-d410-468a-acf.social_media_ds`

Tables created:
- `insight_engagement_quality`
- `insight_heavy_usage_hotspots`

## Prerequisites

- Google Cloud project set up
- Dataproc cluster created
- GCS bucket available
- BigQuery dataset created
- BigQuery connector jar available when submitting the job

## Run the job

Upload the script to GCS:

```bash
gsutil cp social_media_data.py gs://social-media-use/jobs/social_media_data.py

Run the job:

gsutil cp social_media_data.py gs://social-media-use/jobs/social_media_data.py

gcloud dataproc jobs submit pyspark gs://social-media-use/jobs/social_media_data.py
--project=project-bad2bf27-d410-468a-acf
--cluster=cluster-82fb
--region=us-central1
--jars=gs://spark-lib/bigquery/spark-3.3-bigquery-0.43.1.jar

Notes:

If your Dataproc image uses a different Spark version, swap in the matching BigQuery connector jar.
Make sure the BigQuery dataset social_media_ds already exists in the project.
The cluster name and region must match the actual Dataproc cluster you created.

## Data file

`genz_social_media_usage_1M.csv` is not included in this repository due to GitHub's 100MB file size limit.

The file is stored in GCS and accessed directly by the Spark job:
