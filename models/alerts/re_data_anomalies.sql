{{
    config(
        materialized='view'
    )
}}

-- Standard z-score anomalies for all metrics EXCEPT missing/nulls percent.
-- Those metrics produce false positives on consistently sparse columns
-- (tiny fluctuations look anomalous because stddev ≈ 0, inflating the z-score).
-- They are handled below with a structural boundary detector.
with standard_anomalies as (
    select
        z.id,
        z.table_name,
        z.column_name,
        z.metric,
        z.z_score_value,
        z.modified_z_score_value,
        m.anomaly_detector,
        z.last_value,
        z.last_avg,
        z.last_median,
        z.last_stddev,
        z.last_median_absolute_deviation,
        z.last_mean_absolute_deviation,
        z.last_iqr,
        z.last_first_quartile - (cast( {{ json_extract('m.anomaly_detector', 'whisker_boundary_multiplier') }} as {{numeric_type()}} ) * z.last_iqr) lower_bound,
        z.last_third_quartile + (cast( {{ json_extract('m.anomaly_detector', 'whisker_boundary_multiplier') }} as {{numeric_type()}} ) * z.last_iqr) upper_bound,
        z.last_first_quartile,
        z.last_third_quartile,
        z.time_window_end,
        z.interval_length_sec,
        z.computed_on,
        {{ re_data.generate_anomaly_message('z.column_name', 'z.metric', 'z.last_value', 'z.last_avg') }} as message,
        {{ re_data.generate_metric_value_text('z.metric', 'z.last_value') }} as last_value_text
    from
        {{ ref('re_data_z_score')}} z
    left join {{ ref('re_data_selected') }} m
        on {{ split_and_return_nth_value('table_name', '.', 1) }} = m.database
        and {{ split_and_return_nth_value('table_name', '.', 2) }} = m.schema
        and {{ split_and_return_nth_value('table_name', '.', 3) }} = m.name
    where
        z.metric not in ('global__missing_percent', 'global__nulls_percent')
        and case
            when (lower(coalesce({{ json_extract('m.anomaly_detector', 'direction') }}, 'both')) = 'up' and z.last_value > z.last_avg)
                or (lower(coalesce({{ json_extract('m.anomaly_detector', 'direction') }}, 'both')) = 'down' and z.last_value < z.last_avg)
                or (lower(coalesce({{ json_extract('m.anomaly_detector', 'direction') }}, 'both')) != 'up' and lower(coalesce({{ json_extract('m.anomaly_detector', 'direction') }}, 'both')) != 'down')
            then
                case
                    when {{ json_extract('m.anomaly_detector', 'name') }} = 'z_score'
                        then abs(z_score_value) > cast({{ json_extract('m.anomaly_detector', 'threshold') }} as {{ numeric_type() }})
                    when {{ json_extract('m.anomaly_detector', 'name') }} = 'modified_z_score'
                        then abs(modified_z_score_value) > cast( {{ json_extract('m.anomaly_detector', 'threshold') }} as {{numeric_type()}} )
                    when {{ json_extract('m.anomaly_detector', 'name') }} = 'boxplot'
                        then (
                            z.last_value < z.last_first_quartile - (cast( {{ json_extract('m.anomaly_detector', 'whisker_boundary_multiplier') }} as {{numeric_type()}} ) * z.last_iqr)
                            or
                            z.last_value > z.last_third_quartile + (cast( {{ json_extract('m.anomaly_detector', 'whisker_boundary_multiplier') }} as {{numeric_type()}} ) * z.last_iqr)
                        )
                    else false
                end
            else false
        end
),

-- Structural nullability anomalies: fires only when a column crosses the
-- near-0% ↔ near-100% null boundary.
-- Example: column always ~100% null suddenly has data (or vice versa).
-- Thresholds configurable via:
--   re_data:null_anomaly_high_threshold (default 90)
--   re_data:null_anomaly_low_threshold  (default 10)
null_metrics as (
    select
        m.table_name,
        m.column_name,
        m.metric,
        m.last_value,
        s.last_avg,
        m.interval_length_sec,
        m.computed_on
    from {{ ref('re_data_last_metrics') }} m
    inner join {{ ref('re_data_last_stats') }} s
        on  m.table_name      = s.table_name
        and m.column_name     = s.column_name
        and m.metric          = s.metric
        and (
            m.interval_length_sec = s.interval_length_sec
            or (m.interval_length_sec is null and s.interval_length_sec is null)
        )
    where
        m.metric in ('global__missing_percent', 'global__nulls_percent')
        and m.column_name is not null
        and s.last_avg    is not null
        and m.last_value  is not null
),

null_structural_anomalies as (
    select
        cast(null as {{ string_type() }})   as id,
        table_name,
        column_name,
        metric,
        cast(null as {{ numeric_type() }})  as z_score_value,
        cast(null as {{ numeric_type() }})  as modified_z_score_value,
        cast(null as {{ string_type() }})   as anomaly_detector,
        last_value,
        last_avg,
        cast(null as {{ numeric_type() }})  as last_median,
        cast(null as {{ numeric_type() }})  as last_stddev,
        cast(null as {{ numeric_type() }})  as last_median_absolute_deviation,
        cast(null as {{ numeric_type() }})  as last_mean_absolute_deviation,
        cast(null as {{ numeric_type() }})  as last_iqr,
        cast(null as {{ numeric_type() }})  as lower_bound,
        cast(null as {{ numeric_type() }})  as upper_bound,
        cast(null as {{ numeric_type() }})  as last_first_quartile,
        cast(null as {{ numeric_type() }})  as last_third_quartile,
        {{ time_window_end() }}             as time_window_end,
        interval_length_sec,
        computed_on,
        case
            when last_avg >= {{ var('re_data:null_anomaly_high_threshold', 90) }}
             and last_value <= {{ var('re_data:null_anomaly_low_threshold', 10) }}
                then metric || '(' || column_name || ') was avg '
                    || cast(round(last_avg, 1) as {{ string_type() }}) || '% null but today is '
                    || cast(round(last_value, 1) as {{ string_type() }}) || '% null — data appeared in a previously empty column'
            when last_avg <= {{ var('re_data:null_anomaly_low_threshold', 10) }}
             and last_value >= {{ var('re_data:null_anomaly_high_threshold', 90) }}
                then metric || '(' || column_name || ') was avg '
                    || cast(round(last_avg, 1) as {{ string_type() }}) || '% null but today is '
                    || cast(round(last_value, 1) as {{ string_type() }}) || '% null — column went from populated to nearly all null'
        end                                 as message,
        cast(round(last_value, 2) as {{ string_type() }}) || '%' as last_value_text
    from null_metrics
    where
        (
            last_avg  >= {{ var('re_data:null_anomaly_high_threshold', 90) }}
            and last_value <= {{ var('re_data:null_anomaly_low_threshold', 10) }}
        )
        or (
            last_avg  <= {{ var('re_data:null_anomaly_low_threshold', 10) }}
            and last_value >= {{ var('re_data:null_anomaly_high_threshold', 90) }}
        )
),

-- Absolute-change detector: fires when the NULL rate shifts by ≥ N percentage
-- points vs the rolling average, catching meaningful mid-range moves (e.g. 5% → 50%)
-- that the structural detector would miss.
-- Cases already caught by the structural detector are excluded to avoid duplicates.
-- Threshold configurable via re_data:null_anomaly_absolute_threshold (default 20).
null_absolute_anomalies as (
    select
        cast(null as {{ string_type() }})   as id,
        table_name,
        column_name,
        metric,
        cast(null as {{ numeric_type() }})  as z_score_value,
        cast(null as {{ numeric_type() }})  as modified_z_score_value,
        cast(null as {{ string_type() }})   as anomaly_detector,
        last_value,
        last_avg,
        cast(null as {{ numeric_type() }})  as last_median,
        cast(null as {{ numeric_type() }})  as last_stddev,
        cast(null as {{ numeric_type() }})  as last_median_absolute_deviation,
        cast(null as {{ numeric_type() }})  as last_mean_absolute_deviation,
        cast(null as {{ numeric_type() }})  as last_iqr,
        cast(null as {{ numeric_type() }})  as lower_bound,
        cast(null as {{ numeric_type() }})  as upper_bound,
        cast(null as {{ numeric_type() }})  as last_first_quartile,
        cast(null as {{ numeric_type() }})  as last_third_quartile,
        {{ time_window_end() }}             as time_window_end,
        interval_length_sec,
        computed_on,
        metric || '(' || column_name || ') changed by '
            || cast(round(abs(last_value - last_avg), 1) as {{ string_type() }}) || ' pp'
            || ' — was avg ' || cast(round(last_avg, 1) as {{ string_type() }}) || '% null'
            || ', now ' || cast(round(last_value, 1) as {{ string_type() }}) || '% null'
                                            as message,
        cast(round(last_value, 2) as {{ string_type() }}) || '%' as last_value_text
    from null_metrics
    where
        abs(last_value - last_avg) >= {{ var('re_data:null_anomaly_absolute_threshold', 20) }}
        -- Skip rows already reported by the structural detector
        and not (
            (
                last_avg  >= {{ var('re_data:null_anomaly_high_threshold', 90) }}
                and last_value <= {{ var('re_data:null_anomaly_low_threshold', 10) }}
            )
            or (
                last_avg  <= {{ var('re_data:null_anomaly_low_threshold', 10) }}
                and last_value >= {{ var('re_data:null_anomaly_high_threshold', 90) }}
            )
        )
)

select * from standard_anomalies
union all
select * from null_structural_anomalies
union all
select * from null_absolute_anomalies
