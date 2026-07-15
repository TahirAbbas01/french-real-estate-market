from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, explode

def create_spark_session():
    
    return SparkSession.builder \
        .appName("ADEME_Silver_Layer") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "password123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

def clean_ademe_data(spark):
    print("⏳ Reading ADEME Bronze JSON from MinIO...")
    bronze_path = "s3a://dvf-bronze/ademe_dpe_75.json"
    
    df_raw = spark.read.option("multiLine", "true").json(bronze_path)

    print("⏳ Opening 'results' array (Explode)...")
    df_exploded = df_raw.select(explode(col("results")).alias("record"))

    print("⏳ Cleaning Data (Matching with API Schema)...")
    df_clean = df_exploded.select(
        col("record.numero_dpe").alias("identifiant_dpe"),
        to_date(col("record.date_reception_dpe"), "yyyy-MM-dd").alias("date_reception_dpe"),
        col("record.etiquette_dpe").alias("classe_conso_energie"), 
        col("record.conso_5_usages_ep").cast("float").alias("conso_energie_primaire"),
        col("record.code_insee_ban").alias("ban_citycode"),
        col("record.score_ban").cast("float").alias("ban_score")
    )

    # Filtering missing data
    df_clean = df_clean.filter(
        col("identifiant_dpe").isNotNull() & 
        col("classe_conso_energie").isNotNull() &
        col("ban_citycode").isNotNull()
    ).dropDuplicates(["identifiant_dpe"])
    
    return df_clean

def write_to_postgres(df, table_name="silver_ademe"):
    print(f"⏳ Saving clean data to PostgreSQL (Table: {table_name})...")
    
    # Credentials from your docker-compose.yml
    postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
    db_properties = {
        "user": "postgres", 
        "password": "postgres_password", 
        "driver": "org.postgresql.Driver"
    }
    
    # Writing data to PostgreSQL
    df.write.jdbc(url=postgres_url, table=table_name, mode="overwrite", properties=db_properties)
    print(f"✅ Data officially saved to {table_name} in PostgreSQL!")

if __name__ == "__main__":
    spark = create_spark_session()
    
    # 1. Clean the data
    cleaned_df = clean_ademe_data(spark)
    
    # 2. Show first 5 records in terminal
    print("\n✅ --- First 5 Cleaned Records --- ✅")
    cleaned_df.show(5, truncate=False)
    
    # 3. Save the data to PostgreSQL database
    write_to_postgres(cleaned_df)
    
    spark.stop()