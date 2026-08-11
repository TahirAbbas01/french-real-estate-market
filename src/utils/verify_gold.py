from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Spark on karein
spark = SparkSession.builder \
    .appName("Verify_Gold") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
    .getOrCreate()

# Database details
postgres_url = "jdbc:postgresql://localhost:5432/frem_database"
db_properties = {
    "user": "postgres", 
    "password": "postgres_password", 
    "driver": "org.postgresql.Driver"
}

# Gold Table read karein
print("⏳ Database se 'gold_master_table' fetch ho rahi hai...")
df_gold = spark.read.jdbc(url=postgres_url, table="gold_master_table", properties=db_properties)

# 1. Total Rows check karein
print(f"\n📊 Total Rows in Master Table: {df_gold.count()}")

df_selected = df_gold.select(
    "id_mutation", 
    "valeur_fonciere", 
    "code_commune", 
    "population", 
    "lat", 
    "lon",
    "prix_m2",
    "classe_energie"
)

# 2. Paris (Series 7) ka data check karein
print("\n🔍 DATA WITH NEW FEATURES (Paris / Series 7 - Top 50 Rows):")
df_selected.filter(col("code_commune").startswith("7")).show(50, truncate=False)

# ==========================================
# 3. AUTOMATED QUALITY CHECKS (ASSERTIONS)
# ==========================================
print("\n🔎 Running Automated Data Quality Checks...")
assert df_gold.count() > 0, "❌ ERROR: Master table is empty!"
assert df_gold.filter(col("valeur_fonciere") < 0).count() == 0, "❌ ERROR: Negative prices found!"
print("✅ SUCCESS: All automated data quality checks passed!")

spark.stop()