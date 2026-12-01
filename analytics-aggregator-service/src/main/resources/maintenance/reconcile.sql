with params as (select ?::text site, ?::timestamptz lo, ?::timestamptz hi),
facts as (
    select e.* from public.behavior_events e, params p
    where e.site_id=p.site and e.event_time>=p.lo and e.event_time<p.hi
      and e.event_name not like 'media\_%' escape '\'
      and e.event_name not like 'widget\_%' escape '\'
), expanded as (
    select f.*, g.level, g.area, b.granularity, b.bucket
    from facts f
    cross join lateral (
        select 'GLOBAL' level, 'GLOBAL' area
        union select 'COUNTRY', 'COUNTRY:'||f.country where nullif(btrim(f.country),'') is not null
        union select 'REGION', 'REGION:'||f.country||':'||f.region
              where nullif(btrim(f.country),'') is not null and nullif(btrim(f.region),'') is not null
        union select coalesce(a.geo_level, split_part(f.geo_area_id, ':', 1)), f.geo_area_id
              from (values(1)) v(n) left join public.geo_areas a on a.geo_area_id=f.geo_area_id
              where nullif(btrim(f.geo_area_id),'') is not null
    ) g
    cross join lateral (values
        ('5m', to_timestamp(floor(extract(epoch from f.event_time)/300)*300)),
        ('1d', date_trunc('day', f.event_time at time zone 'UTC') at time zone 'UTC')
    ) b(granularity,bucket)
), expected as (
    select jsonb_build_array(site_id,bucket,granularity,level,area,event_name,
             case when nullif(btrim(device_type),'') is null then 'unknown' else device_type end,
             case when nullif(btrim(browser),'') is null then 'unknown' else browser end,
             case when nullif(btrim(os),'') is null then 'unknown' else os end,is_bot,coalesce(country,'')) k, count(*) n
    from expanded group by k
), actual_rows as (
    select r.* from public.geo_time_rollups r, params p
    where r.site_id=p.site and r.bucket_time>=p.lo and r.bucket_time<p.hi
), actual as (
    select jsonb_build_array(site_id,bucket_time,granularity,geo_level,geo_area_id,event_type,
           device_type,browser,os,is_bot,country) k, event_count n from actual_rows
), expected_sessions as (
    select jsonb_build_array(site_id,bucket,granularity,level,area,event_name) k,
           count(distinct coalesce(session_id, 'null:'||case when nullif(btrim(device_type),'') is null
                 then 'unknown' else device_type end)) n
    from expanded group by k
), actual_sessions as (
    select jsonb_build_array(site_id,bucket_time,granularity,geo_level,geo_area_id,event_type) k,
           sum(unique_sessions) n from actual_rows group by k
), ledger as (
    select jsonb_build_array(s.site_id,s.bucket_time,s.granularity,s.geo_level,s.geo_area_id,s.event_type) k,
           count(*) n from public.analytics_rollup_sessions s, params p
    where s.site_id=p.site and s.bucket_time>=p.lo and s.bucket_time<p.hi group by k
), differences as (
    select 'event_count' metric, coalesce(e.k,a.k) dimensions, coalesce(e.n,0) expected, coalesce(a.n,0) actual
    from expected e full join actual a using(k) where coalesce(e.n,0)<>coalesce(a.n,0)
    union all
    select 'unique_sessions', coalesce(e.k,a.k), coalesce(e.n,0), coalesce(a.n,0)
    from expected_sessions e full join actual_sessions a using(k) where coalesce(e.n,0)<>coalesce(a.n,0)
    union all
    select 'session_ledger', coalesce(e.k,a.k), coalesce(e.n,0), coalesce(a.n,0)
    from expected_sessions e full join ledger a using(k) where coalesce(e.n,0)<>coalesce(a.n,0)
)
select metric, dimensions::text, expected, actual, count(*) over() total_mismatches
from differences order by metric, dimensions::text limit 200;
