from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, sum, round, year, quarter, substring

def init_spark():
    print("⏳ Starting Spark Session for Gold Aggregations...")
    return SparkSession.builder \
        .appName("Frem_Gold_Aggregates") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()

def create_aggregations(spark):
    postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
    db_properties = {
        "user": "postgres", 
        "password": "postgres_password", 
        "driver": "org.postgresql.Driver"
    }

    print("📥 Loading gold_master_table...")
    df_master = spark.read.jdbc(url=postgres_url, table="gold_master_table", properties=db_properties)

    # Date column se Year aur Quarter nikalna
    if "date_mutation" in df_master.columns:
        df_master = df_master.withColumn("year", year(col("date_mutation"))) \
                             .withColumn("quarter", quarter(col("date_mutation")))
    else:
        # Fallback agar date missing ho
        df_master = df_master.withColumn("year", year(col("id_mutation")))
        df_master = df_master.withColumn("quarter", quarter(col("id_mutation")))

    # Sirf valid transactions filter karein jahan surface aur price zero na ho
    valid_df = df_master.filter((col("surface_reelle_bati") > 0) & (col("valeur_fonciere") > 0))

    # Agar code_departement mojood na ho, toh code_commune ke pehle 2 digits use karein
    if "code_departement" not in valid_df.columns:
        valid_df = valid_df.withColumn("code_departement", substring(col("code_commune"), 1, 2))

    # ==========================================
    # 1. MUNICIPALITY Aggregation
    # ==========================================
    print("🔄 1. Creating Municipality Aggregates...")
    muni_stats = valid_df.groupBy("code_commune", "year", "quarter").agg(
        count("*").alias("total_transactions"),
        round(sum("valeur_fonciere"), 2).alias("total_sales_volume"),
        round(avg(col("valeur_fonciere") / col("surface_reelle_bati")), 2).alias("avg_prix_m2")
    )

    # ==========================================
    # 2. DEPARTMENT Aggregation
    # ==========================================
    print("🔄 2. Creating Department Aggregates...")
    dept_stats = valid_df.groupBy("code_departement", "year", "quarter").agg(
        count("*").alias("total_transactions"),
        round(sum("valeur_fonciere"), 2).alias("total_sales_volume"),
        round(avg(col("valeur_fonciere") / col("surface_reelle_bati")), 2).alias("avg_prix_m2")
    )

    # ==========================================
    # 3. QUARTER (Overall) Aggregation
    # ==========================================
    print("🔄 3. Creating Overall Quarter Aggregates...")
    quarter_stats = valid_df.groupBy("year", "quarter").agg(
        count("*").alias("total_transactions"),
        round(sum("valeur_fonciere"), 2).alias("total_sales_volume"),
        round(avg(col("valeur_fonciere") / col("surface_reelle_bati")), 2).alias("avg_prix_m2")
    )

    # PostgreSQL mein save karein with PROPER NAMES
    print("⏳ Saving 3 aggregated tables to PostgreSQL...")
    
    muni_stats.write.jdbc(url=postgres_url, table="gold_agg_municipality_quarterly", mode="overwrite", properties=db_properties)
    dept_stats.write.jdbc(url=postgres_url, table="gold_agg_department_quarterly", mode="overwrite", properties=db_properties)
    quarter_stats.write.jdbc(url=postgres_url, table="gold_agg_overall_quarterly", mode="overwrite", properties=db_properties)
    
    print("🏆 SUCCESS! All 3 Gold Aggregated tables saved with proper names!")

if __name__ == "__main__":
    spark = init_spark()
    create_aggregations(spark)
    spark.stop()