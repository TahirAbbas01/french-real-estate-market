from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, round

def init_spark():
    print("⏳ Starting Spark Session for Gold Layer...")
    return SparkSession.builder \
        .appName("Frem_Gold_Master_Table") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()

def read_silver_table(spark, table_name):
    print(f"📥 Loading table: {table_name}...")
    postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
    db_properties = {
        "user": "postgres", 
        "password": "postgres_password", 
        "driver": "org.postgresql.Driver"
    }
    return spark.read.jdbc(url=postgres_url, table=table_name, properties=db_properties)

def create_master_table(spark):
    print("📥 1. Loading ALL Silver Tables (DVF, GEO, BAN, ADEME)...")
    df_dvf = read_silver_table(spark, "silver_dvf")
    df_geo = read_silver_table(spark, "silver_geo") 
    df_ban = read_silver_table(spark, "silver_ban")
    df_ademe = read_silver_table(spark, "silver_ademe") 

    # =========================================================================
    # LOGIC 2: DVF & GEO JOIN (POPULATION)
    # =========================================================================
    print("🔄 2. Joining DVF and GEO for Population...")
    df_dvf = df_dvf.withColumn(
        "geo_join_key",
        when(col("code_commune").startswith("751"), "75056")
        .when(col("code_commune").startswith("693"), "69123")
        .when(col("code_commune").startswith("132"), "13055")
        .otherwise(col("code_commune"))
    )
    df_geo = df_geo.withColumnRenamed("code_commune", "geo_code")
    master_df = df_dvf.join(df_geo, df_dvf.geo_join_key == df_geo.geo_code, how="left")
    master_df = master_df.drop("geo_join_key", "geo_code", "nom_commune") 

    # =========================================================================
    # LOGIC 3: MASTER & BAN JOIN (LATITUDE / LONGITUDE)
    # =========================================================================
    print("🔄 3. Joining BAN for GPS Coordinates...")
    df_ban_clean = df_ban.select("code_commune", "lat", "lon").dropDuplicates(["code_commune"])
    df_ban_clean = df_ban_clean.withColumnRenamed("code_commune", "ban_code")
    master_df = master_df.join(df_ban_clean, master_df.code_commune == df_ban_clean.ban_code, how="left")
    master_df = master_df.drop("ban_code")

    # =========================================================================
    # LOGIC 4: ADEME JOIN (ENERGY RATINGS)
    # =========================================================================
    print("🔄 4. Joining ADEME for Energy Ratings...")
    df_ademe_clean = df_ademe.select("ban_citycode", "classe_conso_energie").dropDuplicates(["ban_citycode"])
    df_ademe_clean = df_ademe_clean.withColumnRenamed("ban_citycode", "ademe_code") \
                                   .withColumnRenamed("classe_conso_energie", "classe_energie")
    
    master_df = master_df.join(df_ademe_clean, master_df.code_commune == df_ademe_clean.ademe_code, how="left")
    master_df = master_df.drop("ademe_code")

    # 🎯 UPDATE: ADEME ke NULLs ko "Non Classé" se replace karna
    master_df = master_df.fillna({"classe_energie": "Non Classé"})

    # =========================================================================
    # LOGIC 5: FEATURE ENGINEERING (PRIX M2)
    # =========================================================================
    print("⚙️ 5. Feature Engineering: Calculating prix_m2...")
    if "surface_reelle_bati" in master_df.columns:
        # 🎯 UPDATE: Number ko Text (String) mein badla taake "Non Applicable" word likha ja sake
        master_df = master_df.withColumn(
            "prix_m2",
            when(col("surface_reelle_bati") > 0, round(col("valeur_fonciere") / col("surface_reelle_bati"), 2).cast("string"))
            .otherwise("Non Applicable")
        )

    # =========================================================================
    # LOGIC 6: FINAL CLEANUP
    # =========================================================================
    print("🧹 6. Final Cleanup...")
    master_df = master_df.dropDuplicates(["id_mutation"])
    
    print("✅ Full Pipeline Complete! Master Table is Ready.")
    return master_df

def write_gold_table(df, table_name="gold_master_table"):
    print(f"⏳ Saving Gold Master Table to PostgreSQL as '{table_name}'...")
    postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
    db_properties = {
        "user": "postgres", 
        "password": "postgres_password", 
        "driver": "org.postgresql.Driver"
    }
    
    for col_name in df.columns:
        if str(df.schema[col_name].dataType) == "ArrayType(StringType,true)":
            df = df.withColumn(col_name, col(col_name).cast("string"))

    df.write.jdbc(url=postgres_url, table=table_name, mode="overwrite", properties=db_properties)
    print(f"🏆 SUCCESS! {table_name} successfully saved to Database!")

if __name__ == "__main__":
    spark = init_spark()
    df_master = create_master_table(spark)
    write_gold_table(df_master)
    spark.stop()