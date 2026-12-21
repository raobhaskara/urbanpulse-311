"""NYC 311 creation days become available at the next New York midnight."""

import dagster as dg

# Source timestamps are offset-free. This timezone defines the project calendar.
nyc311_daily_partitions = dg.DailyPartitionsDefinition(
    start_date="2020-01-01",
    timezone="America/New_York",
    end_offset=0,
)
