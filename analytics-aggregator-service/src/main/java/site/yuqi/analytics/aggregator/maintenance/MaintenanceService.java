package site.yuqi.analytics.aggregator.maintenance;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import java.io.ByteArrayOutputStream;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.zip.GZIPOutputStream;

/** Bounded, restartable maintenance; no writes to facts or published rollups. */
public final class MaintenanceService {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate write;
    private final ArchiveStore store;
    private final ObjectMapper json = new ObjectMapper();
    private final String site;

    public MaintenanceService(JdbcTemplate jdbc, ArchiveStore store, String site) {
        this.jdbc = jdbc;
        this.store = store;
        this.site = site;
        write = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        write.setTimeout(30);
    }

    public Map<String, Object> run(int maxBatches, int batchSize, long maxSeconds) throws Exception {
        return run(maxBatches,batchSize,maxSeconds,() -> {});
    }

    public Map<String, Object> run(int maxBatches, int batchSize, long maxSeconds, Runnable cleanup) throws Exception {
        if (maxBatches<1 || maxBatches>100 || batchSize<1 || batchSize>1000 || maxSeconds<1 || maxSeconds>240) {
            throw new IllegalArgumentException("maintenance_limit_invalid");
        }
        UUID owner = UUID.randomUUID();
        int claimed = jdbc.update("""
                insert into analytics_private.maintenance_lease(name,owner,lease_until)
                values ('daily',?,now()+interval '10 minutes') on conflict(name) do update
                set owner=excluded.owner, lease_until=excluded.lease_until
                where maintenance_lease.lease_until < now()
                """, owner);
        if (claimed == 0) return Map.of("status", "BUSY");
        long deadline = System.nanoTime() + maxSeconds * 1_000_000_000L;
        try {
            jdbc.update("update analytics_private.maintenance_runs set status='ABANDONED', finished_at=now() "
                    + "where status='RUNNING' and started_at < now()-interval '10 minutes'");
            jdbc.update("insert into analytics_private.maintenance_runs(id,status) values (?,'RUNNING')", owner);
            // Expired raw data cleanup must not depend on archive availability.
            // No canonical facts or rows in the reconciliation window are deleted.
            cleanup.run();
            Instant cutoff = jdbc.queryForObject("select now()", Timestamp.class).toInstant();
            Instant end = cutoff.truncatedTo(ChronoUnit.DAYS);
            Map<String, Object> reconciliation = new ReconciliationService(jdbc).check(site, end.minus(2, ChronoUnit.DAYS), end);
            int rows = 0, batches = 0;
            for (; batches < maxBatches && System.nanoTime() < deadline; batches++) {
                int n = archive(owner, cutoff, batchSize);
                if (n == 0) break;
                rows += n;
            }
            Map<String, Object> report = new LinkedHashMap<>();
            report.put("reconciliation", reconciliation);
            report.put("archivedRows", rows);
            report.put("archiveBatches", batches);
            report.put("cutoff", cutoff.toString());
            report.put("backlogRemaining", pending(cutoff));
            report.put("cleanupCompleted", true);
            report.put("status", "SUCCEEDED");
            fence(owner);
            jdbc.update("update analytics_private.maintenance_runs set status='SUCCEEDED', finished_at=now(), report=?::jsonb where id=?",
                    json.writeValueAsString(report), owner);
            return report;
        } catch (Exception e) {
            jdbc.update("update analytics_private.maintenance_runs set status='FAILED', finished_at=now(), error_type=? where id=?",
                    e.getClass().getSimpleName(), owner);
            throw e;
        } finally {
            jdbc.update("delete from analytics_private.maintenance_lease where name='daily' and owner=?", owner);
        }
    }

    public boolean pending(Instant cutoff) {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                select exists(select 1 from public.behavior_events e where e.site_id=? and e.created_at<=?
                and not exists(select 1 from analytics_private.fact_archive_receipts r where r.event_id=e.event_id))
                """, Boolean.class, site, Timestamp.from(cutoff)));
    }

    private int archive(UUID owner, Instant cutoff, int limit) throws Exception {
        // NOT EXISTS receipts deliberately replaces a timestamp high-water mark:
        // a long transaction may commit an older created_at after yesterday's job.
        List<Map<String,Object>> facts = jdbc.queryForList("""
                select e.event_id, jsonb_build_object(
                    'event_id',e.event_id,'schema_version',e.schema_version,'site_id',e.site_id,
                    'event_name',e.event_name,'event_time',e.event_time,'server_time',e.server_time,
                    'session_id',e.session_id,'anon_id_hash',e.anon_id_hash,'consent_state',e.consent_state,
                    'page_path',e.page_path,'target_path',e.target_path,'referrer_domain',e.referrer_domain,
                    'device_type',e.device_type,'browser',e.browser,'os',e.os,'is_bot',e.is_bot,
                    'ip_hash',e.ip_hash,'country',e.country,'region',e.region,'geo_area_id',e.geo_area_id,
                    'properties',e.properties,'created_at',e.created_at) ::text as fact,
                    (select to_jsonb(g)::text from public.geo_areas g where g.geo_area_id=e.geo_area_id) as geo
                from public.behavior_events e where e.site_id=? and e.created_at<=?
                and not exists(select 1 from analytics_private.fact_archive_receipts r where r.event_id=e.event_id)
                order by e.created_at,e.event_id limit ?
                """, site, Timestamp.from(cutoff), limit);
        if (facts.isEmpty()) return 0;
        ByteArrayOutputStream raw = new ByteArrayOutputStream();
        for (var row : facts) {
            var envelope = new LinkedHashMap<String,Object>();
            envelope.put("archiveSchema", 1);
            envelope.put("projectionVersion", 1);
            envelope.put("fact", json.readTree((String) row.get("fact")));
            envelope.put("geo", row.get("geo") == null ? null : json.readTree((String) row.get("geo")));
            raw.write(json.writeValueAsBytes(envelope)); raw.write('\n');
            if (raw.size()>32*1024*1024) throw new IllegalStateException("archive_batch_too_large");
        }
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) { raw.writeTo(gzip); }
        byte[] bytes = compressed.toByteArray();
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        UUID batch = UUID.randomUUID();
        String prefix = "facts/received-before=" + cutoff.toString().substring(0,10) + "/" + batch;
        String object = prefix + ".jsonl.gz", manifest = prefix + ".manifest.json";
        byte[] metadata = json.writeValueAsBytes(Map.of("archiveSchema",1,"projectionVersion",1,
                "object",object,"sha256",sha,"rows",facts.size(),"compressedBytes",bytes.length,
                "receivedBefore",cutoff.toString(),"site",site,"retentionDays",90));
        fence(owner);
        store.putVerified(object, bytes, "application/gzip");
        store.putVerified(manifest, metadata, "application/json");
        // Only verified objects receive durable receipts. A crash before this
        // transaction leaves an orphan object, never a false success or lost fact.
        write.executeWithoutResult(status -> {
            fence(owner);
            jdbc.update("""
                    insert into analytics_private.fact_archives(id,object_name,manifest_name,sha256,row_count,compressed_bytes)
                    values (?,?,?,?,?,?)
                    """, batch, object, manifest, sha, facts.size(), bytes.length);
            jdbc.batchUpdate("insert into analytics_private.fact_archive_receipts(event_id,archive_id) values (?,?)",
                    facts.stream().map(r -> new Object[]{r.get("event_id"),batch}).toList());
        });
        return facts.size();
    }

    private void fence(UUID owner) {
        int changed = jdbc.update("update analytics_private.maintenance_lease set owner=owner "
                + "where name='daily' and owner=? and lease_until>now()", owner);
        if (changed!=1) throw new IllegalStateException("maintenance_lease_lost");
    }
}
