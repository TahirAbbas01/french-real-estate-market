from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName('Verify_Gold').master('local[*]').config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0').getOrCreate()
db_properties = {'user': 'postgres', 'password': 'postgres_password', 'driver': 'org.postgresql.Driver'}
postgres_url = 'jdbc:postgresql://localhost:5432/frem_database'

print("⏳ Database se 'gold_master_table' fetch ho rahi hai...")
df_gold = spark.read.jdbc(url=postgres_url, table='gold_master_table', properties=db_properties)

print(f"\n📊 Total Rows in Master Table: {df_gold.count()}")

print("\n🔎 Running Automated Data Quality Checks...")
assert df_gold.count() > 0, "❌ ERROR: Master table is empty!"
assert df_gold.filter(col("valeur_fonciere") < 0).count() == 0, "❌ ERROR: Negative prices found!"
print("✅ SUCCESS: All automated data quality checks passed!")
spark.stop()
