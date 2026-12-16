{{
  config(
    materialized = 'ephemeral',
    tags = ['int', 'tiktok', 'ad']
  )
}}

select
    date(insights.date) as date,
    month,
    year,

    insights.department,
    insights.account,
    insights.advertiser_id,
    insights.ad_id,

    insights.impressions,
    insights.clicks,
    insights.spend,
    ad.currency,

    -- REACH result is deduplicated so impressions are used as a summable result
    case
        when ad.optimization_goal = 'REACH' then insights.impressions
        else insights.result
    end as result,

    case
        when ad.optimization_goal = 'REACH' then 'IMPRESSIONS'
        else ad.optimization_goal
    end as result_type,

    insights.engaged_view_15s,
    insights.purchase,
    insights.onsite_total_purchase,
    insights.onsite_shopping,
    insights.offline_shopping_events,
    insights.messaging_total_conversation_tiktok_direct_message,

    case
        when ad.operation_status in (
            'ENABLE',
            'AUDIT'
            ) then '🟢'

        when ad.operation_status in (
            'DISABLE',
            'PAUSED'
            ) then '⚪'

        when ad.operation_status in (
            'REJECT',
            'DELETE',
            'INVALID',
            'FROZEN'
            ) then '🔴'

        else '❓'
    end as ad_status,

    ad.ad_name,
    ad.adgroup_id,
    ad.adgroup_name,
    ad.optimization_event,
    ad.optimization_goal,
    ad.location,
    ad.gender,
    ad.age,
    ad.audience,
    ad.`format`,
    ad.strategy,
    ad.angle,
    ad.content,
    ad.`type`,

    ad.campaign_id,
    campaign.campaign_name,
    campaign.platform,
    campaign.objective,
    campaign.budget_group,
    campaign.region,
    campaign.category_level_1,
    campaign.optimization,
    campaign.track,
    campaign.pillar,
    campaign.`group`,

    ad.video_id,
    creative.video_cover_url

from {{ ref('stg_ad_insights') }} insights

left join {{ ref('stg_ad_metadata') }} ad
    on insights.department    = ad.department
   and insights.account       = ad.account
   and insights.advertiser_id = ad.advertiser_id
   and insights.ad_id         = ad.ad_id

left join {{ ref('stg_campaign_metadata') }} campaign
    on ad.department    = campaign.department
   and ad.account       = campaign.account
   and ad.advertiser_id = campaign.advertiser_id
   and ad.campaign_id   = campaign.campaign_id

left join {{ ref('stg_ad_creative') }} creative
    on insights.department    = creative.department
   and insights.account       = creative.account
   and insights.advertiser_id = creative.advertiser_id
   and insights.ad_id         = creative.ad_id