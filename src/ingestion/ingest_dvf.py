import os
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, trim, upper, when, lit

def download_raw_from_minio():
    """MinIO se backup utha kar memory/local storage mein read zone set karna"""
    print("Connecting to MinIO to download raw data locally...")
    s3_client = boto3.client(
        's3',
        endpoint_url='http://localhost:9000',
        aws_access_key_id='admin',
        aws_secret_access_key='password123'
    )
    
    local_raw_path = "data/raw/dvf_2024_75.csv.gz"
    
    # Ensure directory exists
    os.makedirs(os.path.dirname(local_raw_path), exist_ok=True)
    
    # Download file if not exists locally
    if not os.path.exists(local_raw_path):
        s3_client.download_file("dvf-bronze", "dvf_2024_75.csv.gz", local_raw_path)
        print("Raw file successfully cached from MinIO Bronze Layer!")
    else:
        print("Raw file already present in local cache.")
        
    return local_raw_path

def init_spark():
    """Standard Local Spark Session - Needs no external heavy Java S3 network dependencies"""
    return SparkSession.builder \
        .appName("DVF_Silver_Local_Cleaning") \
        .master("local[*]") \
        .getOrCreate()

def clean_dvf_silver(spark, local_path):
    print(f"Loading raw DVF data into PySpark from: {local_path}")
    
    # Read locally without using s3a driver network calls
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(local_path)
    
    # Dictionnaire de Données Amélioré DVF Rules application
    df_cleaned = df \
        .filter(col("id_mutation").isNotNull()) \
        .dropDuplicates(["id_mutation"]) \
        .withColumn("date_mutation", to_date(col("date_mutation"), "yyyy-MM-dd")) \
        .withColumn("valeur_fonciere", col("valeur_fonciere").cast("double")) \
        .filter((col("valeur_fonciere").isNotNull()) & (col("valeur_fonciere") > 0)) \
        .withColumn("code_postal", trim(col("code_postal"))) \
        .filter(col("code_postal").rlike("^[0-9AB]{5}$")) \
        .withColumn("code_commune", trim(col("code_commune"))) \
        .filter(col("code_commune").rlike("^[0-9AB]{5}$")) \
        .withColumn("nom_commune", upper(trim(col("nom_commune")))) \
        .withColumn("id_parcelle", trim(col("id_parcelle"))) \
        .filter(col("id_parcelle").rlike("^.{14}$")) \
        .withColumn("surface_reelle_bati", col("surface_reelle_bati").cast("double")) \
        .filter((col("surface_reelle_bati") < 5000) | (col("surface_reelle_bati").isNull())) \
        .withColumn("longitude", col("longitude").cast("double")) \
        .withColumn("latitude", col("latitude").cast("double")) \
        .filter((col("latitude").between(-90, 90)) & (col("longitude").between(-180, 180)))

    print("Cleaning Done! Data successfully transformed according to Silver guidelines.")
    return df_cleaned

if __name__ == "__main__":
    # Step 1: Secure raw path file reference
    local_file = download_raw_from_minio()
    
    # Step 2: Initialize spark engine
    spark = init_spark()
    
    # Step 3: Run pipeline processing
    silver_dvf = clean_dvf_silver(spark, local_file)
    
    # Step 4: Show Schema and Data sample check
    silver_dvf.printSchema()
    silver_dvf.select("id_mutation", "date_mutation", "valeur_fonciere", "nom_commune").show(5, truncate=False)