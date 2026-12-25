-- Only closed requests with valid durations contribute to the average.
select
    coalesce(agency, 'UNKNOWN') as agency,
    count(*) as total_requests,
    count(*) filter (where is_closed) as currently_closed,
    count(resolution_hours) as requests_with_resolution_time,
    round(avg(resolution_hours), 2) as avg_resolution_hours
from {{ ref('fct_311_requests') }}
group by coalesce(agency, 'UNKNOWN')
