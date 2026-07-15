import os
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, trim, upper, when, lit

def download_raw_from_minio():
    """Boto3 se file local folder mein cache karna taake S3A driver error na aaye"""
    s3_client = boto3.client(
        's3',
        endpoint_url='http://localhost:9000',
        aws_access_key_id='admin',
        aws_secret_access_key='password123'
    )
    local_raw_path = "data/raw/dvf_2024_75.csv.gz"
    os.makedirs(os.path.dirname(local_raw_path), exist_ok=True)
    
    if not os.path.exists(local_raw_path):
        print("Downloading raw file from MinIO Bronze Layer...")
        s3_client.download_file("dvf-bronze", "dvf_2024_75.csv.gz", local_raw_path)
    return local_raw_path

def init_spark():
    """Bina kisi heavy Java extension ke chalne wala standard local Spark engine"""
    return SparkSession.builder \
        .appName("DVF_Silver_Cleaning") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()

def clean_dvf_silver(spark, local_path):
    print(f"Loading data into PySpark from: {local_path}")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(local_path)
    
    print("Applying data cleaning filters according to DVF Dictionary rules...")
    
    # === DICTIONARY RULES IMPLEMENTATION ===
    df_cleaned = df \
        .filter(col("id_mutation").isNotNull()) \
        .dropDuplicates(["id_mutation"]) \
        .withColumn("date_mutation", to_date(col("date_mutation"), "yyyy-MM-dd")) \
        .withColumn("numero_disposition", col("numero_disposition").cast("integer")) \
        .withColumn("nature_mutation", trim(col("nature_mutation"))) \
        .withColumn("valeur_fonciere", col("valeur_fonciere").cast("double")) \
        .filter((col("valeur_fonciere").isNotNull()) & (col("valeur_fonciere") > 0)) \
        .withColumn("adresse_numero", col("adresse_numero").cast("integer")) \
        .withColumn("adresse_suffixe", trim(col("adresse_suffixe"))) \
        .withColumn("adresse_nom_voie", trim(col("adresse_nom_voie"))) \
        .withColumn("code_postal", trim(col("code_postal"))) \
        .filter(col("code_postal").rlike("^[0-9AB]{5}$")) \
        .withColumn("code_commune", trim(col("code_commune"))) \
        .filter(col("code_commune").rlike("^[0-9AB]{5}$")) \
        .withColumn("nom_commune", upper(trim(col("nom_commune")))) \
        .withColumn("id_parcelle", trim(col("id_parcelle"))) \
        .filter(col("id_parcelle").rlike("^.{14}$")) \
        .withColumn("code_type_local", col("code_type_local").cast("integer")) \
        .withColumn("type_local", trim(col("type_local"))) \
        .withColumn("surface_reelle_bati", col("surface_reelle_bati").cast("double")) \
        .filter((col("surface_reelle_bati") < 5000) | (col("surface_reelle_bati").isNull())) \
        .withColumn("nombre_pieces_principales", col("nombre_pieces_principales").cast("integer")) \
        .withColumn("surface_terrain", when(col("surface_terrain").isNull(), lit(0.0)).otherwise(col("surface_terrain").cast("double"))) \
        .withColumn("longitude", col("longitude").cast("double")) \
        .withColumn("latitude", col("latitude").cast("double")) \
        .filter((col("latitude").between(-90, 90)) & (col("longitude").between(-180, 180)))

    print("Cleaning successfully complete!")
    return df_cleaned

def write_to_postgres(df, table_name="silver_dvf"):
    """Clean data ko PostgreSQL mein save karne ka function"""
    print(f"⏳ Saving clean DVF data to PostgreSQL (Table: {table_name})...")
    
    postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
    db_properties = {
        "user": "postgres", 
        "password": "postgres_password", 
        "driver": "org.postgresql.Driver"
    }
    
    df.write.jdbc(url=postgres_url, table=table_name, mode="overwrite", properties=db_properties)
    print(f"✅ DVF data officially saved to {table_name} in PostgreSQL!")

if __name__ == "__main__":
    # 1. Ensure raw file is ready locally
    local_file = download_raw_from_minio()
    
    # 2. Start Spark
    spark = init_spark()
    
    # 3. Process cleaning rules
    silver_dvf = clean_dvf_silver(spark, local_file)
    
    # 4. Print schema and show exactly the first 10 records in terminal
    print("\n=== TARGET SILVER SCHEMA ===")
    silver_dvf.printSchema()
    
    print("\n=== DISPLAYING FIRST 10 CLEANED RECORDS ===")
    silver_dvf.select("id_mutation", "date_mutation", "valeur_fonciere", "nom_commune", "type_local").show(10, truncate=False)
    
    # 5. Save the final dataframe to PostgreSQL
    write_to_postgres(silver_dvf)
    
    spark.stop()