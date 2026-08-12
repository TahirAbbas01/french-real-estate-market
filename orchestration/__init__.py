from dagster import Definitions, load_assets_from_modules, define_asset_job, ScheduleDefinition
from . import assets

all_assets = load_assets_from_modules([assets])

frem_pipeline_job = define_asset_job(name="frem_daily_job", selection="*")

# 4:55 PM ke liye cron set kar diya hai (55 minutes, 16 hours)
frem_daily_schedule = ScheduleDefinition(
    job=frem_pipeline_job,
    cron_schedule="55 16 * * *", 
    execution_timezone="Europe/Paris"
)

defs = Definitions(
    assets=all_assets,
    schedules=[frem_daily_schedule],
)