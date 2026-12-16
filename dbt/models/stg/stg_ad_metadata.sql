{{
  config(
    materialized = 'ephemeral',
    tags = ['stg', 'tiktok', 'ad']
  )
}}

{% set company = var('company') %}
{% set raw_schema = company ~ '_dataset_tiktok_api_raw' %}
{% set table_prefix = company ~ '_table_tiktok_' %}

{% if execute %}

    {% set tables_query %}
        select table_name
        from `{{ target.project }}.{{ raw_schema }}.INFORMATION_SCHEMA.TABLES`
        where table_name like '{{ table_prefix }}%_ad_metadata'
    {% endset %}

    {% set results = run_query(tables_query) %}
    {% set table_names = results.columns[0].values() if results is not none else [] %}

{% else %}
    {% set table_names = [] %}
{% endif %}

{% if table_names | length == 0 %}

select
    cast(null as string) as department,
    cast(null as string) as account,

    cast(null as string) as advertiser_id,
    cast(null as string) as ad_id,
    cast(null as string) as ad_name,
    cast(null as string) as currency,

    cast(null as string) as operation_status,
    cast(null as string) as optimization_event,
    cast(null as string) as optimization_goal,
    cast(null as string) as video_id,

    cast(null as string) as campaign_id,
    cast(null as string) as adgroup_id,
    cast(null as string) as adgroup_name,

    cast(null as string) as location,
    cast(null as string) as gender,
    cast(null as string) as age,
    cast(null as string) as audience,
    cast(null as string) as `format`,
    cast(null as string) as strategy,
    cast(null as string) as angle,
    cast(null as string) as content,
    cast(null as string) as `type`

from (select 1)
where false

{% else %}

select *
from (

{% for table_name in table_names %}

select
    split('{{ table_name }}', '_')[offset(3)] as department,
    split('{{ table_name }}', '_')[offset(4)] as account,

    cast(advertiser_id as string) as advertiser_id,
    cast(ad_id as string) as ad_id,
    cast(ad_name as string) as ad_name,
    cast(currency as string) as currency,

    cast(operation_status as string) as operation_status,
    cast(optimization_event as string) as optimization_event,
    cast(optimization_goal as string) as optimization_goal,
    cast(video_id as string) as video_id,

    cast(campaign_id as string) as campaign_id,
    cast(adgroup_id as string) as adgroup_id,
    cast(adgroup_name as string) as adgroup_name,

    cast(location as string) as location,
    cast(gender as string) as gender,
    cast(age as string) as age,
    cast(audience as string) as audience,
    cast(`format` as string) as `format`,
    cast(strategy as string) as strategy,
    cast(angle as string) as angle,
    cast(content as string) as content,
    cast(`type` as string) as `type`

from `{{ target.project }}.{{ raw_schema }}.{{ table_name }}`
{% if not loop.last %} union all {% endif %}

{% endfor %}

)
where true

-- Keep one row per ad so a duplicated metadata row never multiplies spend
qualify row_number() over (
    partition by department, account, advertiser_id, ad_id
    order by operation_status, adgroup_id
) = 1

{% endif %}
