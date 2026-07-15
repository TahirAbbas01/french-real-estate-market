from pyspark.sql import SparkSession

print("🔍 INSEE Raw Data Check is starting...")

# 1. Spark Setup
spark = SparkSession.builder \
    .appName("Check_INSEE") \
    .config("spark.driver.host", "localhost") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "password123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Reading Raw Data (with Semicolon)
df_raw = spark.read.csv("s3a:/dvf-bronze/insee_filosofi_75.csv.gz", header=True, inferSchema=True, sep=";")

# 3. Data Display
print("\n✅ Columns of the INSEE File:")
print(df_raw.columns)

print("\n✅ Data of the First 5 Rows:")
df_raw.show(5, truncate=False)