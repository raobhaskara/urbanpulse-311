select
    coalesce(borough, 'UNKNOWN') as borough,
    count(*) as total_requests,
    count(*) filter (where is_closed) as currently_closed,
    count(*) filter (where not is_closed) as currently_not_closed,
    count(*) filter (where is_closed is null) as unknown_status
from {{ ref('fct_311_requests') }}
group by coalesce(borough, 'UNKNOWN')
