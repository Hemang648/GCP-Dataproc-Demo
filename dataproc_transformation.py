
"""
PySpark Job: Netflix Dataset
GCS -> Dataproc (PySpark) -> BigQuery

Input:
    gs://dataproc_start_storage/netflix_titles.csv

Script:
    gs://dataproc_start_storage/netflix_transformations.py

BigQuery:
    YOUR_PROJECT_ID.dataproc_use

Submit:
    gcloud dataproc jobs submit pyspark \
        gs://dataproc_start_storage/netflix_transformations.py \
        --cluster=YOUR_CLUSTER \
        --region=YOUR_REGION
"""

import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


# ============================================================
# 1. CONFIGURATION
# ============================================================

# CHANGE THESE VALUES

PROJECT_ID = "practice-515804"

REGION = "asia-south1"

BUCKET = "dataproc_start_storage"

# CSV INPUT PATH
GCS_INPUT_PATH = f"gs://{BUCKET}/netflix_titles.csv"

# GCS OUTPUT PATH
GCS_OUTPUT_PATH = f"gs://{BUCKET}/output"

# BIGQUERY DESTINATION
BIGQUERY_DATASET = "dataproc_use"

# TEMPORARY GCS BUCKET FOR BIGQUERY CONNECTOR
TEMP_GCS_BUCKET = BUCKET


# ============================================================
# 2. COMMAND LINE ARGUMENTS
# ============================================================

parser = argparse.ArgumentParser()

parser.add_argument("--input", default=GCS_INPUT_PATH)
parser.add_argument("--output", default=GCS_OUTPUT_PATH)
parser.add_argument("--dataset", default=BIGQUERY_DATASET)
parser.add_argument("--temp-bucket", default=TEMP_GCS_BUCKET)

parser.add_argument("--no-bq", action="store_true")
parser.add_argument("--no-files", action="store_true")

args = parser.parse_args()

INPUT = args.input
OUTPUT = args.output
BQ_DATASET = args.dataset
TEMP_BUCKET = args.temp_bucket.replace("gs://", "").strip("/")


# ============================================================
# 3. CREATE SPARK SESSION
# ============================================================

# spark = (
#     SparkSession.builder
#     .appName("Netflix_Data_Transformations")
#     .getOrCreate()
# )
spark = (
    SparkSession.builder
    .appName("NetflixToBigQuery")
    .config("spark.sql.defaultCatalog", "spark_catalog")
    .config("spark.sql.extensions", "")
    .getOrCreate()
)

print("Spark Session Started")


# ============================================================
# 4. READ CSV FROM GOOGLE CLOUD STORAGE
# ============================================================

raw = (
    spark.read
    .option("header", True)
    .option("multiLine", True)
    .option("quote", '"')
    .option("escape", '"')
    .option("inferSchema", True)
    .csv(INPUT)
)

print("Original Dataset Schema:")
raw.printSchema()

print("Original Dataset Preview:")
raw.show(10, truncate=False)

print("Original Row Count:", raw.count())


# ============================================================
# 5. DATA CLEANING
# ============================================================

df = raw

# 5A. Trim spaces and convert empty strings to NULL

for column_name, data_type in df.dtypes:

    if data_type == "string":

        df = df.withColumn(
            column_name,
            F.nullif(
                F.trim(F.col(column_name)),
                F.lit("")
            )
        )


# 5B. Fix misplaced duration values in rating column

misplaced = F.col("rating").rlike(r"^\d+\s*min$")

df = (
    df
    .withColumn(
        "duration",
        F.when(misplaced, F.col("rating"))
         .otherwise(F.col("duration"))
    )
    .withColumn(
        "rating",
        F.when(misplaced, F.lit(None).cast("string"))
         .otherwise(F.col("rating"))
    )
)


# 5C. Convert date_added into DATE format

df = df.withColumn(
    "date_added",
    F.to_date(F.col("date_added"), "MMMM d, yyyy")
)


# 5D. Fill missing categorical values

df = df.fillna({
    "director": "Unknown",
    "cast": "Unknown",
    "country": "Unknown",
    "rating": "Not Rated"
})


# 5E. Remove duplicate show IDs

df = df.dropDuplicates(["show_id"])


# ============================================================
# 6. FEATURE ENGINEERING
# ============================================================

# 6A. Extract numeric duration

df = (
    df
    .withColumn(
        "duration_value",
        F.regexp_extract("duration", r"(\d+)", 1).cast("int")
    )
    .withColumn(
        "duration_min",
        F.when(
            F.col("type") == "Movie",
            F.col("duration_value")
        )
    )
    .withColumn(
        "num_seasons",
        F.when(
            F.col("type") == "TV Show",
            F.col("duration_value")
        )
    )
    .drop("duration_value")
)


# 6B. Extract date parts

df = (
    df
    .withColumn("year_added", F.year("date_added"))
    .withColumn("month_added", F.month("date_added"))
    .withColumn(
        "month_name_added",
        F.date_format("date_added", "MMMM")
    )
)


# 6C. Years between release and Netflix addition

df = df.withColumn(
    "release_to_added_years",
    F.col("year_added") - F.col("release_year")
)


# 6D. Release decade

df = df.withColumn(
    "decade",
    (
        F.floor(F.col("release_year") / 10) * 10
    ).cast("int")
)


# 6E. Audience classification

df = df.withColumn(
    "audience",

    F.when(
        F.col("rating").isin(
            "TV-Y", "TV-Y7", "TV-Y7-FV", "TV-G", "G"
        ),
        "Kids"
    )

    .when(
        F.col("rating").isin("TV-PG", "PG"),
        "Family"
    )

    .when(
        F.col("rating").isin("TV-14", "PG-13"),
        "Teens"
    )

    .when(
        F.col("rating").isin("TV-MA", "R", "NC-17"),
        "Adults"
    )

    .otherwise("Unrated/Other")
)


# 6F. Movie length classification

df = df.withColumn(
    "movie_length_bucket",

    F.when(F.col("duration_min").isNull(), None)

    .when(
        F.col("duration_min") < 60,
        "Short (<60)"
    )

    .when(
        F.col("duration_min") < 100,
        "Medium (60-99)"
    )

    .when(
        F.col("duration_min") < 140,
        "Long (100-139)"
    )

    .otherwise("Epic (140+)")
)


# 6G. Description word count

df = df.withColumn(
    "description_words",
    F.size(F.split(F.trim(F.col("description")), r"\s+"))
)


# 6H. Convert comma-separated columns into arrays

df = (
    df
    .withColumn(
        "genres",
        F.expr(
            "transform(split(listed_in, ','), x -> trim(x))"
        )
    )

    .withColumn(
        "countries",
        F.expr(
            "transform(split(country, ','), x -> trim(x))"
        )
    )

    .withColumn(
        "cast_list",
        F.expr(
            "transform(split(`cast`, ','), x -> trim(x))"
        )
    )

    .withColumn(
        "cast_size",
        F.size("cast_list")
    )

    .withColumn(
        "primary_country",
        F.col("countries").getItem(0)
    )
)


df.cache()

print("Cleaned Dataset Count:", df.count())

df.printSchema()


# ============================================================
# 7. AGGREGATIONS
# ============================================================

# 7A. Titles added per year and type

added_by_year = (
    df
    .filter(F.col("year_added").isNotNull())
    .groupBy("year_added", "type")
    .count()
    .orderBy("year_added", "type")
)


# 7B. Movies vs TV Shows pivot

pivot_year = (
    df
    .filter(F.col("year_added").isNotNull())
    .groupBy("year_added")
    .pivot("type")
    .count()
    .fillna(0)
    .withColumnRenamed("Movie", "movies")
    .withColumnRenamed("TV Show", "tv_shows")
    .orderBy("year_added")
)


# 7C. Rating distribution with percentage

total = df.count()

rating_dist = (
    df
    .groupBy("rating")
    .count()
    .withColumn(
        "pct",
        F.round(
            F.col("count") / F.lit(total) * 100,
            2
        )
    )
    .orderBy(F.desc("count"))
)


# 7D. Movie duration statistics by country

movie_stats_by_country = (
    df
    .filter(
        (F.col("type") == "Movie") &
        (F.col("primary_country") != "Unknown")
    )
    .groupBy("primary_country")
    .agg(
        F.count("*").alias("movies"),

        F.round(
            F.avg("duration_min"), 1
        ).alias("avg_minutes"),

        F.expr(
            "percentile_approx(duration_min, 0.5)"
        ).alias("median_minutes"),

        F.max("duration_min").alias("longest")
    )
    .filter("movies >= 20")
    .orderBy(F.desc("movies"))
)


# 7E. Average seasons by TV Show genre

tv_genre_seasons = (
    df
    .filter(F.col("type") == "TV Show")
    .withColumn("genre", F.explode("genres"))
    .groupBy("genre")
    .agg(
        F.count("*").alias("shows"),

        F.round(
            F.avg("num_seasons"), 2
        ).alias("avg_seasons")
    )
    .orderBy(F.desc("shows"))
)


# ============================================================
# 8. EXPLODE-BASED ANALYSIS
# ============================================================

# 8A. Top genres

top_genres = (
    df
    .select(
        "show_id",
        F.explode("genres").alias("genre")
    )
    .groupBy("genre")
    .count()
    .orderBy(F.desc("count"))
)


# 8B. Top countries

top_countries = (
    df
    .select(
        "show_id",
        F.explode("countries").alias("country")
    )
    .filter(F.col("country") != "Unknown")
    .groupBy("country")
    .count()
    .orderBy(F.desc("count"))
)


# 8C. Most prolific actors

top_actors = (
    df
    .filter(F.col("cast") != "Unknown")
    .select(
        "show_id",
        F.explode("cast_list").alias("actor")
    )
    .groupBy("actor")
    .count()
    .orderBy(F.desc("count"))
)


# 8D. Director-actor combinations

director_actor_pairs = (
    df
    .filter(
        (F.col("director") != "Unknown") &
        (F.col("cast") != "Unknown")
    )
    .withColumn(
        "director_single",
        F.explode(
            F.expr(
                "transform(split(director, ','), x -> trim(x))"
            )
        )
    )
    .withColumn(
        "actor",
        F.explode("cast_list")
    )
    .groupBy("director_single", "actor")
    .count()
    .filter("count >= 3")
    .orderBy(F.desc("count"))
)


# 8E. Genre co-occurrence

g = df.select(
    "show_id",
    F.explode("genres").alias("genre")
)

genre_pairs = (
    g.alias("a")
    .join(
        g.alias("b"),

        (F.col("a.show_id") == F.col("b.show_id")) &
        (F.col("a.genre") < F.col("b.genre"))
    )
    .groupBy(
        F.col("a.genre").alias("genre_1"),
        F.col("b.genre").alias("genre_2")
    )
    .count()
    .orderBy(F.desc("count"))
)


# ============================================================
# 9. WINDOW FUNCTIONS
# ============================================================

# 9A. Top 3 countries per type

country_type_counts = (
    df
    .filter(F.col("primary_country") != "Unknown")
    .groupBy("type", "primary_country")
    .count()
)

w_rank = Window.partitionBy("type").orderBy(
    F.desc("count")
)

top3_country_per_type = (
    country_type_counts
    .withColumn(
        "rank",
        F.dense_rank().over(w_rank)
    )
    .filter("rank <= 3")
    .orderBy("type", "rank")
)


# 9B. Monthly cumulative titles

monthly = (
    df
    .filter(F.col("date_added").isNotNull())
    .groupBy("year_added", "month_added")
    .count()
)

w_run = (
    Window
    .orderBy("year_added", "month_added")
    .rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow
    )
)

monthly_running_total = (
    monthly
    .withColumn(
        "cumulative_titles",
        F.sum("count").over(w_run)
    )
    .orderBy("year_added", "month_added")
)


# 9C. Year-over-year growth

yearly = (
    df
    .filter(F.col("year_added").isNotNull())
    .groupBy("year_added")
    .count()
)

w_year = Window.orderBy("year_added")

yoy_growth = (
    yearly
    .withColumn(
        "prev_year",
        F.lag("count").over(w_year)
    )
    .withColumn(
        "yoy_pct",

        F.when(
            F.col("prev_year").isNotNull() &
            (F.col("prev_year") != 0),

            F.round(
                (
                    (F.col("count") - F.col("prev_year")) /
                    F.col("prev_year")
                ) * 100,
                1
            )
        )
    )
    .orderBy("year_added")
)


# 9D. Longest movie per country

w_longest = (
    Window
    .partitionBy("primary_country")
    .orderBy(F.desc("duration_min"))
)

longest_per_country = (
    df
    .filter(
        (F.col("type") == "Movie") &
        F.col("duration_min").isNotNull()
    )
    .withColumn(
        "rn",
        F.row_number().over(w_longest)
    )
    .filter("rn = 1")
    .select(
        "primary_country",
        "title",
        "duration_min"
    )
    .orderBy(F.desc("duration_min"))
)


# ============================================================
# 10. SPARK SQL
# ============================================================

df.createOrReplaceTempView("titles")

sql_result = spark.sql("""

    SELECT
        release_year,

        COUNT(*) AS titles,

        SUM(
            CASE
                WHEN type = 'Movie' THEN 1
                ELSE 0
            END
        ) AS movies,

        SUM(
            CASE
                WHEN type = 'TV Show' THEN 1
                ELSE 0
            END
        ) AS tv_shows

    FROM titles

    WHERE release_year >= 2010

    GROUP BY release_year

    ORDER BY release_year DESC

""")


# ============================================================
# 11. COLLECT ALL ANALYTICAL OUTPUTS
# ============================================================

results = {

    "added_by_year": added_by_year,

    "pivot_year": pivot_year,

    "rating_dist": rating_dist,

    "movie_stats_by_country": movie_stats_by_country,

    "tv_genre_seasons": tv_genre_seasons,

    "top_genres": top_genres,

    "top_countries": top_countries,

    "top_actors": top_actors.limit(50),

    "director_actor_pairs": director_actor_pairs,

    "genre_pairs": genre_pairs.limit(50),

    "top3_country_per_type": top3_country_per_type,

    "monthly_running_total": monthly_running_total,

    "yoy_growth": yoy_growth,

    "longest_per_country": longest_per_country,

    "sql_result": sql_result

}


# ============================================================
# 12. WRITE CLEANED DATA TO BIGQUERY
# ============================================================

def write_bq(frame, table):

    table_id = (
        f"{PROJECT_ID}.{BQ_DATASET}.{table}"
    )

    (
        frame.write
        .format("bigquery")
        .option("table", table_id)
        .option("temporaryGcsBucket", TEMP_BUCKET)
        .option("writeMethod", "indirect")
        .mode("overwrite")
        .save()
    )

    print(f"Successfully written: {table_id}")


if not args.no_bq:

    # Main cleaned Netflix dataset
    (
        df.write
        .format("bigquery")
        .option(
            "table",
            f"{PROJECT_ID}.{BQ_DATASET}.clean_titles"
        )
        .option("temporaryGcsBucket", TEMP_BUCKET)
        .option("writeMethod", "indirect")
        .option("partitionField", "date_added")
        .option("partitionType", "MONTH")
        .mode("overwrite")
        .save()
    )

    print("Cleaned dataset uploaded to BigQuery")

    # All analytical tables
    for name, result in results.items():

        write_bq(result, name)


# ============================================================
# 13. WRITE ADDITIONAL OUTPUTS TO GCS
# ============================================================

if not args.no_files:

    # Main cleaned dataset in Parquet format
    (
        df.write
        .mode("overwrite")
        .partitionBy("type", "year_added")
        .parquet(
            f"{OUTPUT}/clean_titles_parquet"
        )
    )

    # Analytical results in CSV format
    for name, result in results.items():

        (
            result.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(f"{OUTPUT}/{name}")
        )

    print("Additional GCS outputs saved")


# ============================================================
# 14. FINAL VALIDATION
# ============================================================

print("\n========== FINAL VALIDATION ==========")

print("Original Rows:", raw.count())

print("Cleaned Rows:", df.count())

print("Cleaned Columns:", len(df.columns))

print("Analytical Tables:", len(results))

print("\nTop Genres:")

top_genres.show(10, truncate=False)

print("\nRating Distribution:")

rating_dist.show(truncate=False)

print("\nYear-over-Year Growth:")

yoy_growth.show(truncate=False)

print("\nNetflix PySpark Job Completed Successfully!")


# ============================================================
# 15. STOP SPARK
# ============================================================

df.unpersist()

spark.stop()
