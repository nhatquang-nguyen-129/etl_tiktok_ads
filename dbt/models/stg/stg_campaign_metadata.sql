{{
  config(
    materialized = 'ephemeral',
    tags = ['stg', 'tiktok', 'campaign', 'ad']
  )
}}

{% set company = var('company') %}
{% set raw_schema = company ~ '_dataset_tiktok_api_raw' %}
{% set table_prefix = company ~ '_table_tiktok_' %}

{% if execute %}

    {% set tables_query %}
        select table_name
        from `{{ target.project }}.{{ raw_schema }}.INFORMATION_SCHEMA.TABLES`
        where table_name like '{{ table_prefix }}%_campaign_metadata'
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
    cast(null as string) as campaign_id,

    cast(null as string) as campaign_name,
    cast(null as string) as advertiser_name,
    cast(null as string) as currency,
    cast(null as string) as operation_status,
    cast(null as string) as objective_type,
    cast(null as string) as optimization_goal,

    cast(null as string) as platform,
    cast(null as string) as objective,
    cast(null as string) as budget_group,
    cast(null as string) as region,
    cast(null as string) as category_level_1,
    cast(null as string) as optimization,
    cast(null as string) as track,
    cast(null as string) as pillar,
    cast(null as string) as `group`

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
    cast(campaign_id as string) as campaign_id,

    cast(campaign_name as string) as campaign_name,
    cast(advertiser_name as string) as advertiser_name,
    cast(currency as string) as currency,
    cast(operation_status as string) as operation_status,
    cast(objective_type as string) as objective_type,
    cast(optimization_goal as string) as optimization_goal,

    cast(platform as string) as platform,
    cast(objective as string) as objective,
    cast(budget_group as string) as budget_group,
    cast(region as string) as region,
    cast(category_level_1 as string) as category_level_1,
    cast(optimization as string) as optimization,
    cast(track as string) as track,
    cast(pillar as string) as pillar,
    cast(`group` as string) as `group`

from `{{ target.project }}.{{ raw_schema }}.{{ table_name }}`
{% if not loop.last %} union all {% endif %}

{% endfor %}

)
where true

-- Keep one row per campaign because both DAGs write campaign metadata in parallel
qualify row_number() over (
    partition by department, account, advertiser_id, campaign_id
    order by campaign_name, operation_status
) = 1

{% endif %}
