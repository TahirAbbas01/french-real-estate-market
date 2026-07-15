import os
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper

def download_geo_from_minio():
    """MinIO se full France geo_communes_france.json file ko local cache folder mein download karna"""
    print("--- STEP 1: Connecting to MinIO via Boto3 ---")
    s3_client = boto3.client(
        's3',
        endpoint_url='http://localhost:9000',
        aws_access_key_id='admin',
        aws_secret_access_key='password123'
    )
    
    bucket_name = "dvf-bronze"
    # Full France JSON data file path configuration
    file_key = "geo_communes_france.json"  
    local_raw_path = "data/raw/geo_communes_france.json"
    
    os.makedirs(os.path.dirname(local_raw_path), exist_ok=True)
    
    if not os.path.exists(local_raw_path):
        print(f"Downloading '{file_key}' from MinIO Bronze Layer...")
        s3_client.download_file(bucket_name, file_key, local_raw_path)
        print("File downloaded and cached locally at data/raw/!")
    else:
        print("File already present in local cache directory. Skipping download.")
        
    return local_raw_path

def init_spark():
    """Local Spark engine setup without S3A Java errors (PostgreSQL connector ke sath)"""
    print("--- STEP 2: Initializing Local Spark Session ---")
    return SparkSession.builder \
        .appName("Geo_Silver_Cleaning") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()

def clean_geo_silver(spark, local_path):
    print("--- STEP 3: Running PySpark Data Cleaning (Geo Rules) ---")
    print(f"Loading raw Geo JSON data from: {local_path}")
    
    # YAHAN FIX KIYA HAI: option("multiLine", "true") add kiya gaya hai
    df = spark.read.option("multiLine", "true").json(local_path)
    
    print("Applying data cleaning filters according to Geo Dictionary rules...")
    
    # === GEO DICTIONARY RULES IMPLEMENTATION ===
    df_cleaned = df \
        .filter(col("code").isNotNull()) \
        .dropDuplicates(["code"]) \
        .withColumnRenamed("code", "code_commune") \
        .withColumnRenamed("nom", "nom_commune") \
        .withColumn("nom_commune", upper(trim(col("nom_commune")))) \
        .withColumn("code_commune", trim(col("code_commune"))) \
        .filter(col("code_commune").rlike("^[0-9AB]{5}$")) \
        .withColumn("codeDepartement", trim(col("codeDepartement"))) \
        .withColumn("codeRegion", trim(col("codeRegion"))) \
        .withColumn("population", col("population").cast("integer"))
        
    print("Geo administrative data cleaning successfully complete!")
    return df_cleaned

def write_to_postgres(df, table_name="silver_geo"):
    """Clean data ko PostgreSQL mein save karne ka function"""
    print(f"⏳ Saving clean Geo data to PostgreSQL (Table: {table_name})...")
    
    postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
    db_properties = {
        "user": "postgres", 
        "password": "postgres_password", 
        "driver": "org.postgresql.Driver"
    }
    
    df.write.jdbc(url=postgres_url, table=table_name, mode="overwrite", properties=db_properties)
    print(f"✅ Geo data officially saved to {table_name} in PostgreSQL!")

if __name__ == "__main__":
    # 1. Fetch file locally from MinIO storage layer
    local_file = download_geo_from_minio()
    
    # 2. Start local Spark session
    spark = init_spark()
    
    # 3. Process data transformations schema layers
    silver_geo = clean_geo_silver(spark, local_file)
    
    # 4. Print target layout structure check
    print("\n=== TARGET GEO SILVER SCHEMA ===")
    silver_geo.printSchema()
    
    # 5. Display exactly the first 20 rows on terminal console
    print("\n=== DISPLAYING FIRST 20 CLEANED GEO RECORDS ===")
    silver_geo.select("code_commune", "nom_commune", "codeDepartement", "population").show(20, truncate=False)
    
    # 6. Save the final dataframe to PostgreSQL
    write_to_postgres(silver_geo)
    
    spark.stop()