-- One row per current service request. A missing status stays unknown.
with requests as (
    select
        *,
        cast(created_at as date) as request_date,
        upper(status) = 'CLOSED' as is_closed,
        coalesce(closed_at < created_at, false) as has_early_closure
    from {{ ref('stg_311_requests') }}
)

select
    *,
    case
        when is_closed and closed_at >= created_at
        then epoch(closed_at - created_at) / 3600.0
    end as resolution_hours
from requests
