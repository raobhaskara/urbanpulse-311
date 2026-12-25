-- Preserve one row per request and keep identifiers as text.
select
    unique_key,
    try_cast(created_date as timestamp) as created_at,
    try_cast(closed_date as timestamp) as closed_at,
    nullif(trim(agency), '') as agency,
    nullif(trim(agency_name), '') as agency_name,
    nullif(trim(complaint_type), '') as complaint_type,
    nullif(trim(borough), '') as borough,
    nullif(trim(status), '') as status,
    incident_zip,
    source_updated_at
from {{ source('nyc311', 'silver_311_current') }}
