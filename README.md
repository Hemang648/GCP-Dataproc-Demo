# Netflix Dataset Analysis with PySpark on Google Cloud Dataproc

## Project Overview

This is a hands-on practice project built to get practical experience with **PySpark, Google Cloud Dataproc, Google Cloud Storage (GCS), and BigQuery**.

The goal was to take the Netflix titles dataset, clean and transform it with PySpark on a Dataproc cluster, perform several analytical transformations, and store the outputs in BigQuery and GCS.

This was created for learning and practice—not as a production system.

## Architecture

```text
Netflix CSV
    |
    v
Google Cloud Storage (input)
    |
    v
Google Cloud Dataproc (PySpark)
    |
    +--------------------------+
    |                          |
    v                          v
BigQuery                  Google Cloud Storage
(clean + analytics)       (Parquet + CSV outputs)
```

## Google Cloud Configuration

| Setting | Value |
|---|---|
| Google Cloud project | `practice-515804` |
| Region | `asia-south1` |
| Zone | `asia-south1-b` |
| GCS bucket | `dataproc_start_storage` |
| Input file | `gs://dataproc_start_storage/netflix_titles.csv` |
| PySpark script | `gs://dataproc_start_storage/dataproc_transformation.py` |
| BigQuery dataset | `dataproc_use` |
| BigQuery temporary bucket | `dataproc_start_storage` |
| Dataproc cluster used | `cluster_name [THIS CAN BE ANYTHING]` |
| Spark application name | `NetflixToBigQuery` |

The cluster configuration inspected during troubleshooting had **n4d-standard-4 (4 vCPU, 2 core, 16 GB memory)** and no separately configured worker nodes.

## What I Did

### 1. Read the source dataset

- Read `netflix_titles.csv` directly from GCS using the Spark CSV reader.
- Configured the reader to handle headers, multiline values, quoted fields, escaped quotes, and schema inference.
- Inspected the schema, previewed records, and checked the original row count.

### 2. Cleaned the data

The PySpark script performed the following cleaning operations:

- Trimmed whitespace from string columns.
- Converted empty strings to `NULL`.
- Corrected misplaced duration values found in the `rating` column.
- Converted `date_added` into a proper date field.
- Replaced missing values in `director`, `cast`, and `country` with `Unknown`.
- Replaced missing ratings with `Not Rated`.
- Removed duplicate records using `show_id`.

### 3. Performed feature engineering

Created additional columns to make the dataset more useful for analysis:

- `duration_min` – numeric movie duration in minutes.
- `num_seasons` – numeric season count for TV shows.
- `year_added`, `month_added`, and `month_name_added` – date-related fields.
- `release_to_added_years` – difference between release year and Netflix addition year.
- `decade` – decade derived from release year.
- `audience` – broad audience category based on rating.
- `movie_length_bucket` – movie length category.
- `description_words` – word count of the description.
- `genres`, `countries`, and `cast_list` – arrays created from comma-separated values.
- `cast_size` – number of cast entries.
- `primary_country` – first country in the countries array.

The cleaned DataFrame was cached for reuse during the job.

### 4. Created analytical outputs

The script generated **15 analytical DataFrames** using Spark transformations, aggregations, joins, explode operations, window functions, and Spark SQL.

| # | Output | What it analyses |
|---:|---|---|
| 1 | `added_by_year` | Titles added by year and content type |
| 2 | `pivot_year` | Movies vs. TV shows added per year |
| 3 | `rating_dist` | Rating distribution and percentage |
| 4 | `movie_stats_by_country` | Movie duration statistics by primary country |
| 5 | `tv_genre_seasons` | TV show counts and average seasons by genre |
| 6 | `top_genres` | Most common genres |
| 7 | `top_countries` | Countries represented in the catalogue |
| 8 | `top_actors` | Actors appearing most frequently |
| 9 | `director_actor_pairs` | Director–actor combinations |
| 10 | `genre_pairs` | Genre co-occurrence within titles |
| 11 | `top3_country_per_type` | Top three primary countries for each content type |
| 12 | `monthly_running_total` | Cumulative titles added by month |
| 13 | `yoy_growth` | Year-over-year change in titles added |
| 14 | `longest_per_country` | Longest movie for each primary country |
| 15 | `sql_result` | Release-year summary for titles released from 2010 onward |

The script also created a temporary Spark SQL view named `titles` and used a SQL query to produce `sql_result`.

## What Was Generated

### BigQuery

The script writes **16 tables** to the BigQuery dataset:

- `clean_titles` – the cleaned and feature-engineered dataset.
- The 15 analytical tables listed above.

Destination:

```text
practice-515804.dataproc_use
```

The `clean_titles` table is configured for monthly partitioning using `date_added`.

The BigQuery connector uses the **indirect write method**, with GCS as its temporary staging location.

### Google Cloud Storage

The script is configured to generate:

1. **Cleaned Parquet data**, partitioned by `type` and `year_added`:

   ```text
   gs://dataproc_start_storage/output/clean_titles_parquet/
   ```

2. **15 analytical CSV outputs**, each written to its own folder:

   ```text
   gs://dataproc_start_storage/output/<analysis_name>/
   ```

   The CSV files include headers. The script uses `coalesce(1)` for each analytical CSV output.

> The script contains the GCS output-writing steps. The successful BigQuery table writes were confirmed in the job output; the existence of every GCS output folder should be checked in the bucket if you need to verify the files individually.

## Errors and Troubleshooting

### 1. Spark catalog / Iceberg configuration conflict

**Issue:** The Dataproc environment had a default BigLake Iceberg REST catalog configuration. This could conflict with the standard Spark catalog and the Spark SQL operations used in this script.

**Change made:** The Spark session was explicitly configured as follows:

```python
spark = (
    SparkSession.builder
    .appName("NetflixToBigQuery")
    .config("spark.sql.defaultCatalog", "spark_catalog")
    .config("spark.sql.extensions", "")
    .getOrCreate()
)
```

This allowed the job to use `spark_catalog` rather than the cluster's configured default catalog and to run without the Iceberg Spark SQL extensions.

### 2. Dataproc & BigQuery permission errors

**Issue:** The Dataproc job encountered BigQuery access errors, including a missing `bigquery.tables.get` permission.

**Resolution:** We granted the required BigQuery IAM permissions to the **Dataproc cluster's VM service account (the service account used by the Dataproc worker/cluster VMs)**:

- `roles/bigquery.jobUser` – allows the service account to create BigQuery jobs.
- `roles/bigquery.dataEditor` – allows the service account to create, update, and write data to tables in the target dataset, subject to the scope where the role was granted.
- `roles/dataproc.worker` –  It grants the permissions needed for worker and cluster nodes to communicate with the Dataproc control plane, report status, and execute tasks.

These permissions allowed the Dataproc job to run the BigQuery write operations successfully. The permissions were granted to the cluster VM service account, not to an individual human user.

### 3. BigQuery connector staging

**Consideration:** The BigQuery connector's indirect write method stages data through GCS before loading it into BigQuery.

**Configuration used:**

```python
.option("temporaryGcsBucket", TEMP_BUCKET)
.option("writeMethod", "indirect")
```

The configured temporary bucket was `dataproc_start_storage`.

### 4. SIGTERM / exit code 143

**Issue:** An earlier Dataproc job ended with an error. The job description reported:

```text
Driver received SIGTERM/SIGKILL signal and exited with 143 code,
which potentially signifies a memory pressure.
```

**What we investigated:**

- Checked the Dataproc job status and YARN application details.
- Inspected the cluster configuration.
- Found that the cluster had one `n4d-standard-2` master (2 vCPUs, 8 GB RAM) and no separate worker nodes.
- Reviewed the driver output around the failure.

**What the error means:** Exit code `143` is consistent with a process receiving `SIGTERM` (signal 15). Dataproc mentioned memory pressure as a possible explanation, but the available logs did **not conclusively prove an out-of-memory event** or establish the exact reason the driver was terminated.

**Outcome:** A later run progressed through the analytical BigQuery writes, and the job output showed successful writes through the final `sql_result` table. We then stopped the job and cluster after checking the outputs.

**Important learning:** Do not automatically treat every exit code 143 as a confirmed out-of-memory error. Check driver output, YARN container diagnostics, and cluster resource usage to establish the actual cause.
## Script Template (`template.py`)

If you want to build your own version of this pipeline, `template.py` is a reusable skeleton showing how a PySpark script for Dataproc can be structured. It contains no Netflix-specific logic. You fill in your own transformations.


### Information you need before using it

| Item | Example |
|---|---|
| Google Cloud project ID | `your-project-id` |
| Region | `asia-south1` |
| GCS bucket and input file path | `gs://your-bucket/your_file.csv` |
| BigQuery dataset | `your_dataset` |
| Temporary GCS bucket (for BigQuery indirect writes) | `your-bucket` |
| Dataproc cluster name | `your-cluster-name` |
| IAM roles on the cluster's VM service account | `bigquery.jobUser`, `bigquery.dataEditor`, `dataproc.worker` |


## Useful Script Options

The script supports command-line arguments for input, output, dataset, and temporary bucket paths. It also has two switches:

- `--no-bq` – skip BigQuery writes.
- `--no-files` – skip the additional GCS Parquet and CSV writes.

These options are useful when testing only one part of the pipeline.

## How to Submit the Job

After uploading the PySpark script to the bucket and creating a suitable Dataproc cluster, submit it with:

```bash
gcloud dataproc jobs submit pyspark \
  gs://dataproc_start_storage/netflix_transformations.py \
  --cluster=YOUR_CLUSTER_NAME \
  --region=asia-south1 \
  --project=practice-515804
```

Replace `YOUR_CLUSTER_NAME` with the name of the active cluster.

## AI Assistance

AI tools were used to help draft and structure the PySpark script, explain Spark and GCP concepts, and assist with troubleshooting. I then worked through the code, ran it on Dataproc, checked the outputs, and iteratively addressed configuration and permission issues. This project was also an opportunity to understand and practise the transformations and cloud workflow rather than simply use generated code.

## What I Practised / Learned

Through this project, I got hands-on practice with:

- Reading CSV data from Google Cloud Storage using PySpark.
- Running a PySpark application on Google Cloud Dataproc.
- Data cleaning, null handling, type conversion, and duplicate removal.
- Feature engineering with PySpark functions.
- Aggregations, pivots, joins, and `explode()`.
- Window functions such as `dense_rank()`, `row_number()`, `lag()`, and cumulative sums.
- Running SQL queries through Spark SQL.
- Writing partitioned Parquet data to GCS.
- Exporting analytical results as CSV files.
- Loading Spark DataFrames into BigQuery using the BigQuery connector.
- Configuring service-account IAM permissions.
- Troubleshooting Spark catalog configuration, BigQuery access, and Dataproc job failures.
- Understanding why cluster sizing, memory, and job diagnostics matter.

## Project Scope

This was an individual learning exercise using a Netflix titles dataset. The purpose was to practise cloud data engineering concepts and gain hands-on exposure to the GCP data pipeline—not to build a production-grade or continuously running pipeline.

