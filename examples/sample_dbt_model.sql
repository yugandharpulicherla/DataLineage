-- dbt model: user_orders_aggregated
-- This model aggregates user order data from the raw orders table

{{ config(materialized='table') }}

with user_orders as (
    select
        user_id,
        count(*) as total_orders,
        sum(order_amount) as total_amount,
        avg(order_amount) as avg_order_amount,
        max(order_date) as last_order_date
    from {{ ref('raw_orders') }}
    where order_status = 'completed'
    group by user_id
),

user_details as (
    select
        user_id,
        first_name,
        last_name,
        email,
        registration_date
    from {{ source('raw', 'users') }}
),

final as (
    select
        uo.user_id,
        ud.first_name,
        ud.last_name,
        ud.email,
        ud.registration_date,
        uo.total_orders,
        uo.total_amount,
        uo.avg_order_amount,
        uo.last_order_date,
        case 
            when uo.total_orders >= 10 then 'high_value'
            when uo.total_orders >= 5 then 'medium_value'
            else 'low_value'
        end as customer_segment
    from user_orders uo
    left join user_details ud on uo.user_id = ud.user_id
)

select * from final
