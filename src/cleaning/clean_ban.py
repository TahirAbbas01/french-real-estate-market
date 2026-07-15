from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def create_spark_session():
    # MinIO and PostgreSQL packages
    return SparkSession.builder \
        .appName("BAN_Silver_Layer") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "password123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

def clean_ban_data(spark):
    print("⏳ Reading BAN Bronze CSV from MinIO...")
    # MinIO path where the BAN file is located
    bronze_path = "s3a://dvf-bronze/ban_adresses_75.csv.gz"
    
    # Read BAN CSV (French CSVs are often separated by ';')
    df_raw = spark.read.csv(bronze_path, header=True, sep=";", inferSchema=True)

    print("⏳ Cleaning BAN Data...")
    
    # 1. Select only the necessary columns needed for enrichment
    # Renaming 'code_insee' to 'code_commune' for easy Join with DVF
    df_clean = df_raw.select(
        col("id").alias("ban_id"),
        col("code_insee").alias("code_commune"), 
        col("nom_commune"),
        col("code_postal"),
        col("lat").cast("float"),
        col("lon").cast("float")
    )

    # 2. Filter: Remove rows where Commune Code is missing
    df_clean = df_clean.filter(col("code_commune").isNotNull())
    
    return df_clean

def write_to_postgres(df, table_name="silver_ban"):
    print(f"⏳ Saving clean BAN data to PostgreSQL (Table: {table_name})...")
    postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
    db_properties = {
        "user": "postgres", 
        "password": "postgres_password", 
        "driver": "org.postgresql.Driver"
    }
    
    df.write.jdbc(url=postgres_url, table=table_name, mode="overwrite", properties=db_properties)
    print(f"✅ BAN data officially saved to {table_name} in PostgreSQL!")

if __name__ == "__main__":
    spark = create_spark_session()
    
    cleaned_df = clean_ban_data(spark)
    
    print("\n✅ --- First 5 BAN Records --- ✅")
    cleaned_df.show(5)
    
    # Function to save in the database
    write_to_postgres(cleaned_df)
    
    spark.stop()