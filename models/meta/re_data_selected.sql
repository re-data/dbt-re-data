
select
    name, schema, database, time_filter, metrics, columns, anomaly_detector, owners
from {{ ref('re_data_monitored')}}
where
    selected = true
    {% if var('re_data:exclude_schema_prefix', []) | length > 0 %}
    and not (
        {% for prefix in var('re_data:exclude_schema_prefix') %}
        schema like '{{ prefix }}%'{% if not loop.last %} or {% endif %}

        {% endfor %}
    )
    {% endif %}