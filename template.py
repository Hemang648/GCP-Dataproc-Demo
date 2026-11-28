
from pyspark.sql import SparkSession

# ==========================================
# 1. GCP CONFIGURATION
# ==========================================

PROJECT_ID = "project_id"  # Replace with your GCP project ID
BUCKET_NAME = "bucket_name"  # Replace with your GCS bucket name

GCS_INPUT_PATH = f"gs://{BUCKET_NAME}/netflix_titles.csv"

BIGQUERY_DATASET = "dataset_name"  # Replace with your BigQuery dataset name
BIGQUERY_TABLE = "netflix_titles"

TEMP_GCS_BUCKET = BUCKET_NAME

# ==========================================
# 2. SPARK SESSION
# ==========================================


spark = (
    SparkSession.builder
    .appName("NetflixToBigQuery")
    .config("spark.sql.defaultCatalog", "spark_catalog")  #MENTION: This line sets the default catalog to "spark_catalog" for Spark SQL operations.
    .config("spark.sql.extensions", "")
    .getOrCreate()
)

# ==========================================
# 3. READ CSV FROM GCS
# ==========================================

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("multiLine", "true")
    .option("mode", "PERMISSIVE")
    .load(GCS_INPUT_PATH)
)

print("CSV loaded successfully!")

# ==========================================
# 4. TRANSFORMATION LOGIC 
# ==========================================

# --- Example transformation: Select specific columns and rename them ----


# ==========================================
# 5. WRITE DATA TO BIGQUERY
# ==========================================

TABLE_ID = f"{PROJECT_ID}.{BIGQUERY_DATASET}.{BIGQUERY_TABLE}"

(
    df.write
    .format("bigquery")
    .option("table", TABLE_ID)
    .option("temporaryGcsBucket", TEMP_GCS_BUCKET)
    .option("writeMethod", "indirect")
    .mode("overwrite")
    .save()
)

print(f"Data successfully written to {TABLE_ID}")

spark.stop()
