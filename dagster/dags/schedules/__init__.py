from dagster import schedule

from jobs import daily_raw_iceberg_job
from jobs import retail_refresh_job

@schedule(cron_schedule="*/5 * * * *", job=daily_raw_iceberg_job, execution_timezone="US/Central")
def my_job_schedule(_context):
    return {}

# tous les jours à 2h
@schedule(cron_schedule="0 2 * * *", job=retail_refresh_job, execution_timezone="US/Central")
def get_tables(_context):
    return {}