from dagster import asset, ScheduleDefinition, define_asset_job, Definitions
import subprocess
import os

# Project ka main folder automatically detect karna
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

def run_script(script_path):
    full_path = os.path.join(PROJECT_ROOT, script_path)
    print(f"🚀 Chal raha hai: {script_path}")
    # cwd=PROJECT_ROOT ensure karta hai ke script sahi jagah se run ho
    subprocess.run(["python", full_path], cwd=PROJECT_ROOT, check=True)

@asset
def ingestion_layer():
    scripts = ["src/ingestion/ingest_dvf.py", "src/ingestion/ingest_ban.py", "src/ingestion/ingest_ademe.py", "src/ingestion/ingest_geo.py"]
    for s in scripts: run_script(s)

@asset(deps=[ingestion_layer])
def cleaning_layer():
    scripts = ["src/cleaning/clean_dvf.py", "src/cleaning/clean_ban.py", "src/cleaning/clean_ademe.py", "src/cleaning/clean_geo.py"]
    for s in scripts: run_script(s)

@asset(deps=[cleaning_layer])
def master_table_layer():
    run_script("src/enrichment/create_master_table.py")

@asset(deps=[master_table_layer])
def gold_aggregations_layer():
    run_script("src/enrichment/aggregate_gold.py")

@asset(deps=[gold_aggregations_layer])
def data_quality_layer():
    run_script("utils/verify_gold.py")

# Saaray assets ko ek job mein combine karna
real_estate_job = define_asset_job(
    name="real_estate_pipeline_job",
    selection=[
        ingestion_layer,
        cleaning_layer,
        master_table_layer,
        gold_aggregations_layer,
        data_quality_layer,
    ]
)
# Rozana 12:11 PM par chalne ke liye schedule (Cron: 11 12 * * *)
daily_1211_schedule = ScheduleDefinition(
    job=real_estate_job,
    cron_schedule="11 12 * * *",
    execution_timezone="Europe/Paris",
)

# Dagster definitions mein register karna
defs = Definitions(
    assets=[
        ingestion_layer,
        cleaning_layer,
        master_table_layer,
        gold_aggregations_layer,
        data_quality_layer,
    ],
    schedules=[daily_1211_schedule],
)