{#
  The compute of the example: `scale` order lines built inside Trino, nothing downloaded and nothing stored in Git.
  `sequence` is limited to 10 000 entries, so the numbers come from two small sequences (blocks of 1000 times 1000).
  Customer, product, quantity and day come from hashes of the line number (the same lines every run), shaped so that a few customers and products lead, sales grow over the year, Saturdays and the holiday season peak.
#}
{% set scale = var('scale') %}
{% if scale < 1000 or scale % 1000 != 0 %}
  {{ exceptions.raise_compiler_error("var scale must be a multiple of 1000, at least 1000; got " ~ scale) }}
{% endif %}

with blocks as (
    select x from unnest(sequence(0, {{ scale // 1000 - 1 }})) as t(x)
),
within_block as (
    select y from unnest(sequence(1, 1000)) as t(y)
),
numbered as (
    select x * 1000 + y as order_line_id from blocks cross join within_block
)
,
uniform as (
    select
        order_line_id,
        mod(mod(from_big_endian_64(xxhash64(to_utf8('c' || cast(order_line_id as varchar)))), 1000000) + 1000000, 1000000) / 1e6 as u_c,
        mod(mod(from_big_endian_64(xxhash64(to_utf8('p' || cast(order_line_id as varchar)))), 1000000) + 1000000, 1000000) / 1e6 as u_p,
        mod(mod(from_big_endian_64(xxhash64(to_utf8('q' || cast(order_line_id as varchar)))), 1000000) + 1000000, 1000000) / 1e6 as u_q,
        mod(mod(from_big_endian_64(xxhash64(to_utf8('d' || cast(order_line_id as varchar)))), 1000000) + 1000000, 1000000) / 1e6 as u_d,
        mod(mod(from_big_endian_64(xxhash64(to_utf8('w' || cast(order_line_id as varchar)))), 1000000) + 1000000, 1000000) / 1e6 as u_w,
        mod(mod(from_big_endian_64(xxhash64(to_utf8('h' || cast(order_line_id as varchar)))), 1000000) + 1000000, 1000000) / 1e6 as u_h,
        mod(mod(from_big_endian_64(xxhash64(to_utf8('x' || cast(order_line_id as varchar)))), 1000000) + 1000000, 1000000) / 1e6 as u_x
    from numbered
),
shaped as (
    select
        order_line_id,
        cast(1 + floor(200 * power(u_c, 1.8)) as bigint) as customer_id,
        cast(element_at(
            array[19, 13, 21, 10, 5, 28, 7, 2, 24, 1, 26, 20, 23, 14, 6, 18, 27, 9, 22, 30, 16, 29, 25, 3, 11, 15, 17, 12, 8, 4],
            cast(1 + floor(30 * power(u_p, 2.2)) as integer)) as bigint) as product_id,
        cast(case
            when u_q < 0.60 then 1
            when u_q < 0.85 then 2
            when u_q < 0.95 then 3
            else 4 + floor(7 * u_x)
        end as bigint) as quantity,
        date_add('day', cast(floor(365 * power(u_d, 0.8)) as bigint), date '2025-01-01') as base_day,
        u_w,
        u_h,
        u_x
    from uniform
)
select
    order_line_id,
    customer_id,
    product_id,
    quantity,
    case
        when u_h < 0.12 then date_add('day', cast(floor(35 * u_x) as bigint), date '2025-11-20')
        when u_w < 0.25 and date_add('day', 6 - day_of_week(base_day), base_day) between date '2025-01-01' and date '2025-12-31'
            then date_add('day', 6 - day_of_week(base_day), base_day)
        else base_day
    end as order_date
from shaped
