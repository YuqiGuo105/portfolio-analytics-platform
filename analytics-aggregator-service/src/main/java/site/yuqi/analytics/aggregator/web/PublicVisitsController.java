package site.yuqi.analytics.aggregator.web;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Public read endpoints powering the visitor globe and the
 * {@code /analytics} page on the Portfolio dashboard. No auth — this is
 * the same trust posture as the legacy {@code visitor_logs} table the
 * Portfolio used to query directly from Supabase.
 *
 * <p>CORS is permissive on these specific endpoints because Render /
 * Cloud Run and Vercel live on different origins. Everything else on the
 * service is still locked down by the absence of any other public
 * controller + actuator's built-in security.
 *
 * <p>All query endpoints accept a {@code window} parameter
 * ({@code 7d|30d|90d|all}). For backwards compatibility, the older
 * {@code days} parameter is honoured when {@code window} is not given —
 * {@code days=0} or any non-positive value maps to {@code all}.
 */
@RestController
@RequestMapping("/api/public")
@CrossOrigin(origins = "*", allowedHeaders = "*", methods = {
        org.springframework.web.bind.annotation.RequestMethod.GET,
        org.springframework.web.bind.annotation.RequestMethod.HEAD,
        org.springframework.web.bind.annotation.RequestMethod.OPTIONS
})
@RequiredArgsConstructor
public class PublicVisitsController {

    /** Hard ceilings per level so a misbehaving client can't ask for everything. */
    private static final int LIMIT_COUNTRY = 300;
    private static final int LIMIT_REGION = 1500;
    private static final int LIMIT_METRO = 6000;
    private static final int LIMIT_DEFAULT = 6000;
    private static final int LIMIT_HARD_CEILING = 10000;

    /**
     * Largest viewport (in square degrees) allowed when {@code window=all}.
     * 180° × 360° = 64800 covers the whole globe. We allow up to one
     * hemisphere (~32400) for the page-level "show everything everywhere
     * across all time" view; anything bigger we'd rather force the client
     * to use a narrower window so the join stays small.
     */
    private static final double MAX_BBOX_AREA_ALL = 32_400.0;

    private final JdbcTemplate jdbc;
    private final ResponseCache cache;

    @Value("${analytics.backfill.site-id:yuqi.site}")
    private String siteId;

    @Value("${analytics.public.min-bucket-count:5}")
    private int minBucketCount;

    /**
     * Per-area counts joined with {@code geo_areas.center_lat/lng} so the
     * globe can place a marker. METRO buckets win over their COUNTRY
     * parents when present.
     *
     * <p>This single endpoint covers three use cases the dashboard needs:
     * <ul>
     *   <li>Page-level "All time" snapshot ({@code window=all}, no bbox).</li>
     *   <li>Sliding-window stats ({@code window=7d|30d|90d}, no bbox).</li>
     *   <li>Viewport-aware re-fetch when the globe pans/zooms — pass
     *       bbox + {@code level} and we return only what's visible.</li>
     * </ul>
     *
     * <p>Rows whose centroid is unknown ({@code center_lat IS NULL}) are
     * filtered out at the SQL layer because the client can't render them
     * anyway, and serving NULLs in the JSON only inflates the payload.
     *
     * @param window  time window: {@code 7d}, {@code 30d}, {@code 90d}, or
     *                {@code all}. Default {@code 30d}.
     * @param days    legacy alias for {@code window}; pass {@code 0} for
     *                all-time. Ignored when {@code window} is provided.
     * @param level   optional LOD filter: {@code COUNTRY|REGION|METRO} (or
     *                the older zoom-bucket aliases {@code world|continent|local}).
     * @param latMin  southern edge of the viewport, degrees [-89.9, 89.9].
     * @param latMax  northern edge of the viewport, degrees [-89.9, 89.9].
     * @param lngMin  western edge, degrees [-180, 180] (may exceed {@code lngMax}
     *                to indicate an antimeridian-wrapped window).
     * @param lngMax  eastern edge, degrees [-180, 180].
     * @param limit   server-side row cap; defaults to a per-level cap if omitted.
     */
    @GetMapping("/visits/markers")
    public ResponseEntity<?> markers(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestParam(value = "level", required = false) String level,
            @RequestParam(value = "latMin", required = false) Double latMin,
            @RequestParam(value = "latMax", required = false) Double latMax,
            @RequestParam(value = "lngMin", required = false) Double lngMin,
            @RequestParam(value = "lngMax", required = false) Double lngMax,
            @RequestParam(value = "limit", required = false) Integer limit,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {

        WindowSpec ws = resolveWindow(window, days);
        String geoLevel = normalizeLevel(level);
        BBox bbox = BBox.maybe(latMin, latMax, lngMin, lngMax);

        if (ws.allTime && bbox != null && bbox.area() > MAX_BBOX_AREA_ALL) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "bbox too large for window=all; narrow the window or shrink the viewport");
        }

        int boundedLimit = clampLimit(limit, defaultLimitFor(geoLevel));

        String cacheKey = "pub:markers:" + ws.label + ":" + geoLevel + ":" + boundedLimit
                + (bbox != null ? ":" + bbox.minLat + ":" + bbox.maxLat + ":" + bbox.minLng + ":" + bbox.maxLng : "");

        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey,
                () -> runMarkersQuery(ws, geoLevel, bbox, boundedLimit));
        return cached(result, ifNoneMatch);
    }

    /**
     * Backwards-compatible alias for the older viewport endpoint the
     * deployed frontend still calls. New clients should use
     * {@link #markers(String, Integer, String, Double, Double, Double, Double, Integer)}
     * — this thin wrapper delegates to the same query path.
     */
    @GetMapping("/visits/markers/area")
    public ResponseEntity<?> markersInArea(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestParam("latMin") double latMin,
            @RequestParam("latMax") double latMax,
            @RequestParam("lngMin") double lngMin,
            @RequestParam("lngMax") double lngMax,
            @RequestParam(value = "level", required = false) String level,
            @RequestParam(value = "limit", required = false) Integer limit,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {
        return markers(window, days, level, latMin, latMax, lngMin, lngMax, limit, ifNoneMatch);
    }

    /**
     * Topline stats for the {@code /analytics} page.
     * <ul>
     *   <li>{@code totals} — total events, clicks, page views, and window-wide deduplicated visitors</li>
     *   <li>{@code topCountries} — top 20 countries by event count</li>
     *   <li>{@code topDevices} — split by deviceType</li>
     *   <li>{@code timeSeries} — daily buckets (events/day)</li>
     * </ul>
     */
    @GetMapping("/visits/summary")
    public ResponseEntity<?> summary(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {

        WindowSpec ws = resolveWindow(window, days);
        String cacheKey = "pub:summary:v3:" + ws.label;

        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey, () -> {
            String timeFilter = ws.allTime ? "" : "  and bucket_time >= ? ";
            Object[] base = ws.allTime
                    ? new Object[]{siteId}
                    : new Object[]{siteId, ws.timestampSince()};

            // A navigation is projected to multiple geographic levels. Count GLOBAL
            // once per rollup key, falling back to older single-level records. Keep
            // the existing event and page-view totals independent of click semantics.
            Map<String, Object> totalsRow = jdbc.queryForMap("""
                    with daily as (
                        select event_type, is_bot, sum(event_count) as projected,
                               sum(event_count) filter (where geo_level = 'GLOBAL') as worldwide
                        from public.geo_time_rollups
                        where site_id = ? and granularity = '1d' %s
                        group by bucket_time, event_type, country, device_type, browser, os, is_bot
                    )
                    select coalesce(sum(projected), 0) as "events",
                           coalesce(sum(coalesce(worldwide, projected)) filter (
                               where not is_bot and event_type in (
                                   'click', 'content_open', 'project_open', 'outbound_link_clicked',
                                   'search_result_clicked', 'recommendation_click')), 0) as "clicks",
                           coalesce(sum(projected) filter (where event_type = 'page_view'), 0) as "pageViews"
                    from daily
                    """.formatted(timeFilter), base);

            String visitorTimeFilter = ws.allTime ? "" : " and event_time >= ? ";
            Map<String, Object> uniqueVisitorsRow = jdbc.queryForMap(
                    "select count(distinct case " +
                    "         when nullif(anon_id_hash, '') is not null then 'anon:' || anon_id_hash " +
                    "         when nullif(session_id, '') is not null then 'session:' || session_id " +
                    "         when nullif(ip_hash, '') is not null then 'ip:' || ip_hash " +
                    "       end) as \"uniqueVisitors\" " +
                    "from public.behavior_events " +
                    "where site_id = ? and event_name = 'page_view' and is_bot = false " +
                    "  and (page_path is null or (page_path <> '/admin' and page_path not like '/admin/%'))" +
                    visitorTimeFilter,
                    base);

            Map<String, Object> totals = new java.util.LinkedHashMap<>(totalsRow);
            totals.put("uniqueVisitors", longValue(uniqueVisitorsRow.get("uniqueVisitors")));

            List<Map<String, Object>> topCountries = jdbc.queryForList(
                    "select country as \"country\", sum(event_count) as \"count\" " +
                    "from public.geo_time_rollups " +
                    "where site_id = ? and granularity = '1d' and event_type = 'page_view'" +
                    timeFilter + " and country <> '' " +
                    "group by country order by sum(event_count) desc limit 20",
                    base);

            List<Map<String, Object>> topDevices = jdbc.queryForList(
                    "select device_type as \"deviceType\", sum(event_count) as \"count\" " +
                    "from public.geo_time_rollups " +
                    "where site_id = ? and granularity = '1d' and event_type = 'page_view'" + timeFilter +
                    "group by device_type order by sum(event_count) desc",
                    base);

            List<Map<String, Object>> timeSeries = jdbc.queryForList(
                    "select bucket_time as \"bucketTime\", sum(event_count) as \"count\" " +
                    "from public.geo_time_rollups " +
                    "where site_id = ? and granularity = '1d' and event_type = 'page_view'" + timeFilter +
                    "group by bucket_time order by bucket_time",
                    base);

            return Map.of(
                    "siteId", siteId,
                    "window", ws.label,
                    "days", ws.legacyDays,
                    "totals", totals,
                    "topCountries", topCountries,
                    "topDevices", topDevices,
                    "timeSeries", timeSeries);
        });
        return cached(result, ifNoneMatch);
    }

    /** Privacy-filtered content performance backed by canonical behavior facts. */
    @GetMapping("/visits/top-pages")
    public ResponseEntity<?> topPages(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {
        WindowSpec ws = resolveWindow(window, days);
        String cacheKey = "pub:top-pages:" + ws.label;
        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey, () -> {
            String timeFilter = ws.allTime ? "" : " AND event_time >= ? ";
            List<Object> params = new ArrayList<>(List.of(siteId));
            if (!ws.allTime) params.add(ws.timestampSince());
            params.add(minBucketCount);

            List<Map<String, Object>> items = jdbc.queryForList(
                    "SELECT page_path as \"page\", count(*) as \"views\", " +
                    "       count(DISTINCT session_id) as \"uniqueSessions\" " +
                    "FROM public.behavior_events " +
                    "WHERE site_id = ? AND event_name IN ('page_view','content_open') " +
                    "  AND is_bot = false AND page_path IS NOT NULL" + timeFilter +
                    "GROUP BY page_path HAVING count(*) >= ? " +
                    "ORDER BY count(*) DESC LIMIT 25", params.toArray());

            return Map.of("items", items, "window", ws.label,
                    "minBucketCount", minBucketCount);
        });
        return cached(result, ifNoneMatch);
    }

    /** Privacy-filtered acquisition summary; only domains, never full referrer URLs. */
    @GetMapping("/visits/referrers")
    public ResponseEntity<?> referrers(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {
        WindowSpec ws = resolveWindow(window, days);
        String cacheKey = "pub:referrers:" + ws.label;
        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey, () -> {
            String timeFilter = ws.allTime ? "" : " AND event_time >= ? ";
            List<Object> params = new ArrayList<>(List.of(siteId));
            if (!ws.allTime) params.add(ws.timestampSince());
            params.add(minBucketCount);

            List<Map<String, Object>> items = jdbc.queryForList(
                    "SELECT referrer_domain as \"referrer\", count(*) as \"count\", " +
                    "       count(DISTINCT session_id) as \"uniqueSessions\" " +
                    "FROM public.behavior_events " +
                    "WHERE site_id = ? AND event_name = 'page_view' AND is_bot = false " +
                    "  AND referrer_domain IS NOT NULL AND referrer_domain <> ''" + timeFilter +
                    "GROUP BY referrer_domain HAVING count(*) >= ? " +
                    "ORDER BY count(*) DESC LIMIT 25", params.toArray());

            return Map.of("items", items, "window", ws.label,
                    "minBucketCount", minBucketCount);
        });
        return cached(result, ifNoneMatch);
    }

    /** Reading-depth and active-time metrics for content analysis. */
    @GetMapping("/visits/engagement")
    public ResponseEntity<?> engagement(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {
        WindowSpec ws = resolveWindow(window, days);
        String cacheKey = "pub:engagement:" + ws.label;
        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey, () -> {
            String timeFilter = ws.allTime ? "" : " AND event_time >= ? ";
            Object[] params = ws.allTime
                    ? new Object[]{siteId}
                    : new Object[]{siteId, ws.timestampSince()};

            Map<String, Object> totals = jdbc.queryForMap(
                    "SELECT count(DISTINCT session_id) FILTER " +
                    "         (WHERE event_name IN ('content_open','read_progress')) " +
                    "         as \"contentSessions\", " +
                    "       count(DISTINCT session_id) FILTER (WHERE event_name = 'read_progress' " +
                    "         AND properties->>'progressPercent' = '100') as \"completedSessions\", " +
                    "       coalesce(sum(CASE WHEN event_name = 'engaged_time' " +
                    "         AND properties->>'engagedSeconds' ~ '^[0-9]+$' " +
                    "         THEN (properties->>'engagedSeconds')::bigint ELSE 0 END), 0) " +
                    "         as \"engagedSeconds\" " +
                    "FROM public.behavior_events WHERE site_id = ? AND is_bot = false" + timeFilter,
                    params);

            totals = new java.util.LinkedHashMap<>(totals);
            long contentSessions = longValue(totals.get("contentSessions"));
            totals.put("completionRate", contentSessions == 0 ? 0.0
                    : (double) longValue(totals.get("completedSessions")) / contentSessions);
            return Map.of("totals", totals, "window", ws.label);
        });
        return cached(result, ifNoneMatch);
    }

    /** Recommendation feedback joined by request/model metadata in event properties. */
    @GetMapping("/visits/recommendations")
    public ResponseEntity<?> recommendations(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {
        WindowSpec ws = resolveWindow(window, days);
        String cacheKey = "pub:recommendations:" + ws.label;
        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey, () -> {
            String timeFilter = ws.allTime ? "" : " AND event_time >= ? ";
            List<Object> base = new ArrayList<>(List.of(siteId));
            if (!ws.allTime) base.add(ws.timestampSince());

            Map<String, Object> totals = jdbc.queryForMap(
                    "SELECT count(*) FILTER (WHERE event_name = 'recommendation_impression') as \"impressions\", " +
                    "       count(*) FILTER (WHERE event_name = 'recommendation_click') as \"clicks\", " +
                    "       count(*) FILTER (WHERE event_name = 'recommendation_dismiss') as \"dismissals\" " +
                    "FROM public.behavior_events WHERE site_id = ? AND is_bot = false" + timeFilter,
                    base.toArray());

            List<Object> itemParams = new ArrayList<>(base);
            itemParams.add(minBucketCount);
            List<Map<String, Object>> items = jdbc.queryForList(
                    "SELECT properties->>'contentId' as \"contentId\", " +
                    " count(*) FILTER (WHERE event_name = 'recommendation_impression') as \"impressions\", " +
                    " count(*) FILTER (WHERE event_name = 'recommendation_click') as \"clicks\" " +
                    "FROM public.behavior_events WHERE site_id = ? AND is_bot = false " +
                    " AND event_name IN ('recommendation_impression','recommendation_click','recommendation_dismiss') " +
                    " AND properties->>'contentId' IS NOT NULL" + timeFilter +
                    " GROUP BY properties->>'contentId' " +
                    " HAVING count(*) FILTER (WHERE event_name = 'recommendation_impression') >= ? " +
                    " ORDER BY count(*) FILTER (WHERE event_name = 'recommendation_click') DESC LIMIT 25",
                    itemParams.toArray());

            totals = new java.util.LinkedHashMap<>(totals);
            long impressions = longValue(totals.get("impressions"));
            totals.put("clickThroughRate", impressions == 0 ? 0.0
                    : (double) longValue(totals.get("clicks")) / impressions);
            return Map.of("totals", totals, "items", items,
                    "window", ws.label, "minBucketCount", minBucketCount);
        });
        return cached(result, ifNoneMatch);
    }

    // ────────────────────────────────────────────────────────────────────
    // Session + funnel endpoints
    // ────────────────────────────────────────────────────────────────────

    /**
     * Session stats: total sessions, avg duration, bounce rate.
     */
    @GetMapping("/visits/sessions")
    public ResponseEntity<?> sessionStats(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {

        WindowSpec ws = resolveWindow(window, days);
        String cacheKey = "pub:sessions:" + ws.label;
        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey, () -> {
            String timeFilter = ws.allTime ? "" : " AND first_event >= ? ";
            Object[] params = ws.allTime
                    ? new Object[]{siteId}
                    : new Object[]{siteId, ws.timestampSince()};

            Map<String, Object> stats = jdbc.queryForMap(
                    "SELECT count(*) as \"totalSessions\", " +
                    "       coalesce(avg(duration_ms), 0) as \"avgDurationMs\", " +
                    "       coalesce(sum(CASE WHEN page_views <= 1 THEN 1 ELSE 0 END)::float / " +
                    "         NULLIF(count(*), 0), 0) as \"bounceRate\" " +
                    "FROM public.sessions WHERE site_id = ?" + timeFilter, params);

            List<Map<String, Object>> topEntry = jdbc.queryForList(
                    "SELECT entry_page as \"page\", count(*) as \"count\" " +
                    "FROM public.sessions WHERE site_id = ?" + timeFilter +
                    " AND entry_page IS NOT NULL " +
                    "GROUP BY entry_page ORDER BY count(*) DESC LIMIT 10", params);

            return Map.of(
                    "stats", stats,
                    "topEntryPages", topEntry,
                    "window", ws.label);
        });
        return cached(result, ifNoneMatch);
    }

    /**
     * Funnel analysis: step-by-step conversion counts.
     */
    @GetMapping("/visits/funnel")
    public ResponseEntity<?> funnel(
            @RequestParam(value = "window", required = false) String window,
            @RequestParam(value = "days", required = false) Integer days,
            @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {

        WindowSpec ws = resolveWindow(window, days);
        String cacheKey = "pub:funnel:" + ws.label;
        ResponseCache.CacheResult result = cache.getOrLoad(cacheKey, () -> {
            String timeFilter = ws.allTime ? "" : " AND event_time >= ? ";
            Object[] params = ws.allTime
                    ? new Object[]{siteId}
                    : new Object[]{siteId, ws.timestampSince()};

            List<Object> funnelParams = new ArrayList<>(java.util.Arrays.asList(params));
            funnelParams.add(minBucketCount);
            List<Map<String, Object>> steps = jdbc.queryForList(
                    "WITH first_steps AS (" +
                    " SELECT session_id, step_name, step_order, min(event_time) AS event_time" +
                    " FROM public.funnel_steps WHERE site_id = ?" + timeFilter +
                    " GROUP BY session_id, step_name, step_order" +
                    ") SELECT current.step_name as \"step\", current.step_order as \"stepOrder\"," +
                    " count(DISTINCT current.session_id) as \"sessions\"" +
                    " FROM first_steps current" +
                    " WHERE NOT EXISTS (" +
                    "   SELECT 1 FROM generate_series(1, current.step_order - 1) prior_order" +
                    "   LEFT JOIN first_steps prior ON prior.session_id = current.session_id" +
                    "     AND prior.step_order = prior_order" +
                    "   WHERE prior.event_time IS NULL OR prior.event_time > current.event_time" +
                    " ) GROUP BY current.step_name, current.step_order" +
                    " HAVING count(DISTINCT current.session_id) >= ?" +
                    " ORDER BY current.step_order", funnelParams.toArray());

            return Map.of("steps", steps, "window", ws.label);
        });
        return cached(result, ifNoneMatch);
    }

    // ────────────────────────────────────────────────────────────────────
    // Query implementation
    // ────────────────────────────────────────────────────────────────────

    /**
     * One markers query shared by both the page-level and viewport-scoped
     * endpoints. We INNER JOIN (not LEFT JOIN) because a missing centroid
     * is unusable for the globe; the legacy LEFT JOIN was returning
     * null-lat rows that the client just had to throw away.
     */
    private List<Map<String, Object>> runMarkersQuery(
            WindowSpec ws, String geoLevel, BBox bbox, int limit) {

        StringBuilder sql = new StringBuilder(
                "select r.geo_area_id      as \"geoAreaId\", " +
                "       r.geo_level        as \"geoLevel\", " +
                "       r.country          as \"country\", " +
                "       coalesce(a.name, r.country) as \"name\", " +
                "       a.region           as \"region\", " +
                "       a.center_lat       as \"lat\", " +
                "       a.center_lng       as \"lng\", " +
                "       sum(r.event_count) as \"count\" " +
                "from public.geo_time_rollups r " +
                "join public.geo_areas a on a.geo_area_id = r.geo_area_id " +
                "where r.site_id = ? and r.granularity = '1d' " +
                "  and r.event_type = 'page_view' " +
                "  and a.center_lat is not null and a.center_lng is not null ");

        List<Object> params = new ArrayList<>();
        params.add(siteId);
        if (!ws.allTime) {
            sql.append("  and r.bucket_time >= ? ");
            params.add(ws.timestampSince());
        }
        if (geoLevel != null) {
            sql.append("  and r.geo_level = ? ");
            params.add(geoLevel);
        }
        if (bbox != null) {
            sql.append("  and a.center_lat between ? and ? ");
            params.add(bbox.minLat);
            params.add(bbox.maxLat);
            if (bbox.minLng <= bbox.maxLng) {
                sql.append("  and a.center_lng between ? and ? ");
                params.add(bbox.minLng);
                params.add(bbox.maxLng);
            } else {
                // Antimeridian wrap: viewport straddles ±180°.
                sql.append("  and (a.center_lng >= ? or a.center_lng <= ?) ");
                params.add(bbox.minLng);
                params.add(bbox.maxLng);
            }
        }

        sql.append("group by r.geo_area_id, r.geo_level, r.country, a.name, a.region, a.center_lat, a.center_lng ");
        sql.append("order by sum(r.event_count) desc ");
        sql.append("limit ?");
        params.add(limit);

        return jdbc.queryForList(sql.toString(), params.toArray());
    }

    private static ResponseEntity<?> cached(ResponseCache.CacheResult result, String ifNoneMatch) {
        if (result.etag().equals(ifNoneMatch)) {
            return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(result.etag()).build();
        }
        return ResponseEntity.ok().eTag(result.etag())
                .header("Content-Type", "application/json").body(result.body());
    }

    private static long longValue(Object value) {
        return value instanceof Number number ? number.longValue() : 0L;
    }

    // ────────────────────────────────────────────────────────────────────
    // Parameter normalisation
    // ────────────────────────────────────────────────────────────────────

    /** Resolves {@code window} (preferred) / {@code days} (legacy) into a window spec. */
    private static WindowSpec resolveWindow(String window, Integer days) {
        if (window != null && !window.isBlank()) {
            String w = window.trim().toLowerCase();
            switch (w) {
                case "7d":  return new WindowSpec(false, 7, "7d");
                case "30d": return new WindowSpec(false, 30, "30d");
                case "90d": return new WindowSpec(false, 90, "90d");
                case "all": return new WindowSpec(true, 0, "all");
                default:
                    throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                            "unknown window: " + window + " (allowed: 7d, 30d, 90d, all)");
            }
        }
        if (days != null) {
            if (days <= 0) return new WindowSpec(true, 0, "all");
            return new WindowSpec(false, days, days + "d");
        }
        // Neither given — default to 30d, matching the legacy endpoint behaviour.
        return new WindowSpec(false, 30, "30d");
    }

    /**
     * Normalise an externally-provided level to one of COUNTRY / REGION /
     * METRO. Accepts both literal level names and the older zoom-bucket
     * aliases ({@code world}, {@code continent}, {@code local}). Rejects
     * GLOBAL — that level has no per-area pin to render and asking for it
     * would just return the bucket-of-everything row.
     */
    private static String normalizeLevel(String level) {
        if (level == null || level.isBlank()) return null;
        String l = level.trim().toUpperCase();
        switch (l) {
            case "COUNTRY":
            case "WORLD":
            case "CONTINENT":
                return "COUNTRY";
            case "REGION":
                return "REGION";
            case "METRO":
            case "LOCAL":
                return "METRO";
            case "GLOBAL":
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "level=GLOBAL is not supported; use COUNTRY, REGION, or METRO");
            default:
                // Unknown bucket → null lets the query return all levels.
                return null;
        }
    }

    private static int defaultLimitFor(String geoLevel) {
        if (geoLevel == null) return LIMIT_DEFAULT;
        switch (geoLevel) {
            case "COUNTRY": return LIMIT_COUNTRY;
            case "REGION":  return LIMIT_REGION;
            case "METRO":   return LIMIT_METRO;
            default:        return LIMIT_DEFAULT;
        }
    }

    private static int clampLimit(Integer requested, int fallback) {
        int n = requested == null ? fallback : requested;
        if (n < 1) n = 1;
        if (n > LIMIT_HARD_CEILING) n = LIMIT_HARD_CEILING;
        return n;
    }

    // ────────────────────────────────────────────────────────────────────
    // Value types
    // ────────────────────────────────────────────────────────────────────

    /** Resolved time window. {@code allTime=true} means no lower bound. */
    private record WindowSpec(boolean allTime, int legacyDays, String label) {
        java.sql.Timestamp timestampSince() {
            return java.sql.Timestamp.from(Instant.now().minus(legacyDays, ChronoUnit.DAYS));
        }
    }

    /**
     * Validated lat/lng bounding box. lat is clamped to ±89.9° to dodge
     * pole-induced edge cases. lng is normalised to [-180, 180]; if
     * {@code minLng > maxLng} after normalisation we treat it as an
     * antimeridian wrap (the SQL handles both shapes).
     */
    private record BBox(double minLat, double maxLat, double minLng, double maxLng) {
        static BBox maybe(Double minLat, Double maxLat, Double minLng, Double maxLng) {
            int given = (minLat != null ? 1 : 0) + (maxLat != null ? 1 : 0)
                      + (minLng != null ? 1 : 0) + (maxLng != null ? 1 : 0);
            if (given == 0) return null;
            if (given != 4
                    || minLat == null || maxLat == null
                    || minLng == null || maxLng == null) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "bbox requires all four of minLat/maxLat/minLng/maxLng");
            }
            double laMin = clampLat(Math.min(minLat.doubleValue(), maxLat.doubleValue()));
            double laMax = clampLat(Math.max(minLat.doubleValue(), maxLat.doubleValue()));
            double lnMin = normalizeLng(minLng.doubleValue());
            double lnMax = normalizeLng(maxLng.doubleValue());
            return new BBox(laMin, laMax, lnMin, lnMax);
        }

        /** Approximate area in square degrees; only used for the size guard. */
        double area() {
            double lat = Math.max(0.0, maxLat - minLat);
            double lng = minLng <= maxLng
                    ? Math.max(0.0, maxLng - minLng)
                    // wrap: take the two halves
                    : (180.0 - minLng) + (maxLng + 180.0);
            return lat * lng;
        }

        private static double clampLat(double v) {
            if (v < -89.9) return -89.9;
            if (v > 89.9) return 89.9;
            return v;
        }

        private static double normalizeLng(double v) {
            double x = ((v + 180.0) % 360.0 + 360.0) % 360.0 - 180.0;
            return x;
        }
    }
}
