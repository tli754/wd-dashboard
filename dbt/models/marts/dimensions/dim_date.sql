-- Grain: one row per calendar day.
-- Standard date dimension, generated rather than sourced -- it has no
-- upstream RAW table. Range comfortably covers the sample data
-- (2026-02 to 2026-08) plus headroom for future real order dates.

with date_spine as (

    select
        dateadd(day, seq4(), '2024-01-01'::date) as date_day
    from table(generator(rowcount => 2192))  -- 2024-01-01 .. 2029-12-31

),

enriched as (

    select
        to_number(to_char(date_day, 'YYYYMMDD'))  as date_key,
        date_day,
        year(date_day)                            as year,
        quarter(date_day)                         as quarter,
        month(date_day)                           as month,
        monthname(date_day)                       as month_name,
        day(date_day)                             as day_of_month,
        dayofweek(date_day)                       as day_of_week,
        dayname(date_day)                         as day_name,
        case when dayofweek(date_day) in (0, 6) then true else false end as is_weekend

    from date_spine

)

select * from enriched
