{{
  config(
    alias = var('company') ~ '_table_tiktok_all_all_campaign_performance',
    partition_by = {
      "field": "date",
      "data_type": "date"
    },
    cluster_by = ["advertiser_id", "campaign_id"],
    tags = ['mart', 'tiktok', 'campaign']
  )
}}

select
    date,
    month,
    year,

    department,
    account,

    advertiser_id,
    campaign_id,
    campaign_name,
    campaign_status,

    impressions,
    clicks,
    spend,
    currency,

    result,
    result_type,
    optimization_goal,
    engaged_view_15s,
    purchase,
    onsite_total_purchase,
    onsite_shopping,
    offline_shopping_events,
    messaging_total_conversation_tiktok_direct_message,

    platform,
    objective,
    region,
    budget_group,
    category_level_1,
    optimization,
    track,
    pillar,
    `group`
from {{ ref('int_campaign_insights') }}