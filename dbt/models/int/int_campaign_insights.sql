{{
  config(
    materialized = 'ephemeral',
    tags = ['int', 'tiktok', 'campaign']
  )
}}

select
    date,
    month,
    year,

    insights.department,
    insights.account,
    insights.advertiser_id,
    insights.campaign_id,

    insights.impressions,
    insights.clicks,
    insights.spend,
    campaign.currency,

    -- REACH result is deduplicated so impressions are used as a summable result
    case
        when campaign.optimization_goal = 'REACH' then insights.impressions
        else insights.result
    end as result,

    case
        when campaign.optimization_goal = 'REACH' then 'IMPRESSIONS'
        else campaign.optimization_goal
    end as result_type,

    insights.engaged_view_15s,
    insights.purchase,
    insights.onsite_total_purchase,
    insights.onsite_shopping,
    insights.offline_shopping_events,
    insights.messaging_total_conversation_tiktok_direct_message,

    campaign.campaign_name,
    campaign.advertiser_name,
    campaign.operation_status,
    campaign.objective_type,
    campaign.optimization_goal,

    case
        when campaign.operation_status in (
            'ENABLE',
            'AUDIT'
            ) then '🟢'

        when campaign.operation_status in (
            'DISABLE',
            'PAUSED'
            ) then '⚪'

        when campaign.operation_status in (
            'REJECT',
            'DELETE',
            'INVALID',
            'FROZEN'
            ) then '🔴'

        else '❓'
    end as campaign_status,

    campaign.platform,
    campaign.objective,
    campaign.budget_group,
    campaign.region,
    campaign.category_level_1,
    campaign.optimization,
    campaign.track,
    campaign.pillar,
    campaign.`group`

from {{ ref('stg_campaign_insights') }} insights
left join {{ ref('stg_campaign_metadata') }} campaign
    on insights.department    = campaign.department
   and insights.account       = campaign.account
   and insights.advertiser_id = campaign.advertiser_id
   and insights.campaign_id   = campaign.campaign_id
