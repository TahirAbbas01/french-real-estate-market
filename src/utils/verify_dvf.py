from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, regexp_replace

print("🚀 Silver Layer: DVF Cleaning is starting...")

# 1. Spark Setup (Includes fix for Windows crash as well)
spark = SparkSession.builder \
    .appName("DVF_Silver_Cleaning") \
    .config("spark.driver.host", "localhost") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "password123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Raw Data Read (Bronze Layer)
print("📦 Reading DVF data from Bronze Layer...")
df_raw = spark.read.csv("s3a:/dvf-bronze/dvf_2024_75.csv.gz", header=True, inferSchema=True, sep=",")
total_raw = df_raw.count()

# ---------------------------------------------------------
# SPRINT 3: CLEANING & NORMALIZATION 
# ---------------------------------------------------------
print("🧹 Data Cleaning is starting...")

# Step 1: Typing & Formatting (String to Date, and French Comma to Decimal)
df_clean = df_raw.withColumn("date_mutation", to_date(col("date_mutation"), "dd/MM/yyyy")) \
                 .withColumn("valeur_fonciere", regexp_replace(col("valeur_fonciere"), ",", ".").cast("float"))

# Step 2: Empty/Null Values (Filtering out outliers and missing data)
df_clean = df_clean.dropna(subset=["valeur_fonciere", "code_commune"])

# Step 3: Removing Duplicates (Removing exact copy rows)
df_clean = df_clean.dropDuplicates()

# ---------------------------------------------------------

total_clean = df_clean.count()

print("\n✅ --- SPRINT 3: CLEANING REPORT ---")
print(f"Total Raw Rows (Unclean): {total_raw}")
print(f"Total Clean Rows (Clean): {total_clean}")
print(f"Removed Rows: {total_raw - total_clean}")
print("------------------------------------\n")

print("✅ Schema Check (Check the format for Date and Float):")
df_clean.printSchema()

print("\n✅ Clean Data Sample:")
df_clean.select("id_mutation", "date_mutation", "valeur_fonciere", "code_commune", "adresse_nom_voie").show(5, truncate=False)

# (In the next Sprint, we will save this clean data in Postgres or a new 'dvf-silver' bucket in MinIO)