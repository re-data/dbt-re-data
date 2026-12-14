
select
    name, schema, database, time_filter, metrics, columns, anomaly_detector, owners
from {{ ref('re_data_monitored')}}
where
    selected = true
    {% if var('re_data:exclude_schema_prefix', none) is not none %}
    and schema not like '{{ var("re_data:exclude_schema_prefix") }}%'
    {% endif %}