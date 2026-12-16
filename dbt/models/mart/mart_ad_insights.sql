{{
  config(
    alias = var('company') ~ '_table_tiktok_all_all_ad_performance',
    partition_by = {
      "field": "date",
      "data_type": "date"
    },
    cluster_by = ["advertiser_id", "ad_id"],
    tags = ['mart', 'tiktok', 'ad']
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
    adgroup_id,
    ad_id,

    ad_name,
    ad_status,
    video_id,
    video_cover_url,

    impressions,
    clicks,
    spend,
    currency,

    result,
    result_type,
    optimization_event,
    optimization_goal,
    engaged_view_15s,
    purchase,
    onsite_total_purchase,
    onsite_shopping,
    offline_shopping_events,
    messaging_total_conversation_tiktok_direct_message,

    campaign_name,
    platform,
    objective,
    budget_group,
    region,
    category_level_1,
    optimization,
    track,
    pillar,
    `group`,

    adgroup_name,
    location,
    gender,
    age,
    audience,
    `format`,
    strategy,
    angle,
    content,
    `type`

from {{ ref('int_ad_insights') }}