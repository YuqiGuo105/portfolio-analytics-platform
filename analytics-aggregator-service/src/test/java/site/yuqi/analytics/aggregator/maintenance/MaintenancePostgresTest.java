package site.yuqi.analytics.aggregator.maintenance;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.BatchAcknowledgingMessageListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import site.yuqi.analytics.aggregator.enrich.*;
import site.yuqi.analytics.aggregator.kafka.*;
import site.yuqi.analytics.aggregator.service.*;
import site.yuqi.analytics.common.event.*;

import java.time.*;
import java.time.temporal.ChronoUnit;
import java.sql.Timestamp;
import java.util.*;
import java.io.*;
import java.util.concurrent.*;
import java.util.zip.GZIPInputStream;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Real local PostgreSQL migrations/transactions + embedded real Kafka broker. */
@EnabledIfEnvironmentVariable(named="ANALYTICS_TEST_JDBC_URL",matches=".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MaintenancePostgresTest {
    JdbcTemplate jdbc;
    TransactionTemplate tx;
    EnrichmentPipeline pipeline;
    VisitorLogPersistService writer;
    RollupUpsertService rollups;
    KafkaInboxRepository inbox;
    final ObjectMapper json=new ObjectMapper().findAndRegisterModules();
    final Map<String,byte[]> objects=new LinkedHashMap<>();
    final java.util.concurrent.atomic.AtomicLong offset=new java.util.concurrent.atomic.AtomicLong();
    final Instant yesterday=Instant.now().truncatedTo(ChronoUnit.DAYS).minusSeconds(3600);
    final String site="maintenance-test";

    @BeforeAll void setup() {
        String url=System.getenv("ANALYTICS_TEST_JDBC_URL");
        assertThat(url).matches("jdbc:postgresql://(127\\.0\\.0\\.1|localhost):[0-9]+/analytics_test");
        var ds=new DriverManagerDataSource(url,System.getenv("ANALYTICS_TEST_DB_USER"),System.getenv("ANALYTICS_TEST_DB_PASSWORD"));
        jdbc=new JdbcTemplate(ds); tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
        jdbc.execute("drop schema if exists analytics_private cascade");
        jdbc.execute("drop schema public cascade"); jdbc.execute("create schema public");
        jdbc.execute("create table visitor_logs (id bigserial primary key, ip text, local_time timestamptz, event text, ua text, country text, region text, city text, latitude double precision, longitude double precision, created_at timestamptz default now())");
        for(String table:List.of("Projects","Blogs","life_blogs","experience")) jdbc.execute("create table public.\""+table+"\" (id text primary key, name text, title text, updated_at timestamptz)");
        jdbc.execute("do $$ begin if not exists(select 1 from pg_roles where rolname='anon') then create role anon; end if; "
                + "if not exists(select 1 from pg_roles where rolname='authenticated') then create role authenticated; end if; end $$");
        Flyway.configure().dataSource(ds).table("analytics_aggregator_flyway_history").baselineOnMigrate(true).baselineVersion("0").load().migrate();
        pipeline=new EnrichmentPipeline(json,new IpHashService("local-only-salt"),new UaParserService(),new BotScoreService(),
                new GeoSnapService(new GeoAreaCentroidService(jdbc)),mock(DedupService.class));
        writer=new VisitorLogPersistService(jdbc,json,new site.yuqi.analytics.aggregator.governance.EvidenceReceiptWriter(
                jdbc,new site.yuqi.analytics.aggregator.governance.GovernancePolicy(true,false,90,90,site)));
        rollups=new RollupUpsertService(jdbc,new DurableUniqueSessionCounter(jdbc));
        inbox=new KafkaInboxRepository(jdbc);
        ReflectionTestUtils.setField(inbox,"consumerGroup","maintenance-e2e");
    }

    @BeforeEach void reset() {
        jdbc.execute("truncate analytics_private.fact_archive_receipts, analytics_private.fact_archives, analytics_private.maintenance_runs, analytics_private.maintenance_lease, public.behavior_events, analytics_private.behavior_events_raw, public.geo_time_rollups, public.analytics_rollup_sessions, public.analytics_kafka_inbox, public.visitor_logs");
        objects.clear();
    }

    RawEvent raw(String id,String type,String session,String ua,Instant time) {
        return new RawEvent(id,site,type,time,Instant.now(),session,"anon", "/mcp-guide?secret=private",null,null,ua,"192.0.2.123",
                new GeoHint("US","CO","Denver",39.73123,-104.99123,"vercel"));
    }

    void ingest(RawEvent raw) {
        var enriched=pipeline.enrich(raw);
        tx.executeWithoutResult(s -> {
            if(inbox.claim(new RawEventEnvelope("analytics.raw.events",0,offset.incrementAndGet(),raw,enriched))) {
                writer.persistBatch(List.of(raw),List.of(enriched)); rollups.upsert(enriched);
            }
        });
    }

    MaintenanceService service(ArchiveStore store) { return new MaintenanceService(jdbc,store,site); }
    ArchiveStore disk() { return (name,bytes,type) -> { assertThat(objects.putIfAbsent(name,bytes)).isNull(); }; }
    Map<String,Object> reconcile() throws Exception {
        Instant end=Instant.now().truncatedTo(ChronoUnit.DAYS);
        return new ReconciliationService(jdbc).check(site,end.minus(2,ChronoUnit.DAYS),end);
    }
    long count(String table) { return jdbc.queryForObject("select count(*) from "+table,Long.class); }

    @Test void exactCountsCrossDeviceUniquenessAndReadOnlyMismatch() throws Exception {
        ingest(raw("a","click","one","Chrome/150 Windows",yesterday));
        ingest(raw("a","click","one","Chrome/150 Windows",yesterday));
        ingest(raw("b","click","one","Safari/18 iPhone",yesterday));
        ingest(raw("c","page_view","two","Googlebot/2",yesterday));
        ingest(raw("d","media_play","one","Chrome/150",yesterday));
        ingest(raw("e","widget_open","one","Chrome/150",yesterday));
        assertThat(count("public.behavior_events")).isEqualTo(5);
        assertThat(reconcile().get("status")).isEqualTo("MATCHED");
        jdbc.update("update public.geo_time_rollups set event_count=event_count+7 where geo_level='GLOBAL'");
        var before=jdbc.queryForList("select * from public.geo_time_rollups order by bucket_time,granularity,geo_level,geo_area_id,event_type,device_type,browser,os");
        assertThat(reconcile().get("status")).isEqualTo("MISMATCH");
        assertThat(jdbc.queryForList("select * from public.geo_time_rollups order by bucket_time,granularity,geo_level,geo_area_id,event_type,device_type,browser,os")).isEqualTo(before);
    }

    @Test void archiveFailureResumeLateCommitChecksumAndReconstruction() throws Exception {
        ingest(raw("a","click","one","Chrome/150",yesterday));
        ingest(raw("b","media_play","one","Chrome/150",yesterday.minusSeconds(86400*10)));
        var failAfterObject=new java.util.concurrent.atomic.AtomicInteger();
        var cleaned=new java.util.concurrent.atomic.AtomicBoolean();
        assertThatThrownBy(() -> service((n,b,t) -> {
            assertThat(cleaned.get()).isTrue();
            disk().putVerified(n,b,t);
            if(failAfterObject.incrementAndGet()==2) throw new IOException("storage_unavailable");
        }).run(10,10,10,() -> cleaned.set(true))).isInstanceOf(IOException.class);
        assertThat(count("analytics_private.fact_archive_receipts")).isZero();
        assertThat(count("public.behavior_events")).isEqualTo(2);
        assertThat(service(disk()).run(10,10,10).get("archivedRows")).isEqualTo(2);
        assertThat(service(disk()).run(10,10,10).get("archivedRows")).isEqualTo(0);
        // A transaction may have an old receipt timestamp but commit after the job.
        ingest(raw("late","click","three","Chrome/150",yesterday));
        jdbc.update("update public.behavior_events set created_at=now()-interval '20 days' where event_id='late'");
        assertThat(service(disk()).run(10,1,10).get("archivedRows")).isEqualTo(1);
        assertThat(count("analytics_private.fact_archive_receipts")).isEqualTo(3);
        List<String> restored=new ArrayList<>();
        for(var batch:jdbc.queryForList("select * from analytics_private.fact_archives")) {
            byte[] bytes=objects.get(batch.get("object_name"));
            assertThat(HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes)))
                    .isEqualTo(batch.get("sha256"));
            var manifest=json.readTree(objects.get(batch.get("manifest_name")));
            assertThat(manifest.get("rows").asInt()).isEqualTo(((Number)batch.get("row_count")).intValue());
            String text=new String(new GZIPInputStream(new ByteArrayInputStream(bytes)).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8);
            assertThat(text).doesNotContain("192.0.2.123","secret=private","uaRaw","39.73123");
            for(String line:text.lines().toList()) restored.add(json.readTree(line).get("fact").toString());
        }
        assertThat(restored).hasSize(3);
        // Restore into an isolated copy, not the live fact or rollup table.
        jdbc.execute("drop table if exists restored_behavior");
        jdbc.execute("create table restored_behavior (like public.behavior_events including defaults)");
        for(String fact:restored) jdbc.update("insert into restored_behavior select * from jsonb_populate_record(null::public.behavior_events,?::jsonb)",fact);
        assertThat(jdbc.queryForObject("select count(*) from restored_behavior",Long.class)).isEqualTo(3);
        assertThat(jdbc.queryForObject("select count(*) from ((select * from restored_behavior except select * from public.behavior_events) "
                + "union all (select * from public.behavior_events except select * from restored_behavior)) d",Long.class)).isZero();
    }

    @Test void privateMetadataIsNotReadableByBrowserRoles() {
        for (String table:List.of("maintenance_lease","maintenance_runs","fact_archives","fact_archive_receipts")) {
            String qualified="analytics_private."+table;
            assertThat(jdbc.queryForObject("select relrowsecurity from pg_class where oid=?::regclass",Boolean.class,qualified)).isTrue();
            for (String role:List.of("anon","authenticated")) {
                assertThat(jdbc.queryForObject("select has_table_privilege(?,?,'SELECT,INSERT,UPDATE,DELETE')",Boolean.class,role,qualified)).isFalse();
            }
        }
    }

    @Test void overlappingWorkersLeaseExpiryAndPartialBatchRecovery() throws Exception {
        ingest(raw("a","click","one","Chrome/150",yesterday));
        ingest(raw("b","click","two","Chrome/150",yesterday));
        assertThat(service(disk()).run(1,1,10).get("backlogRemaining")).isEqualTo(true);
        var slow=service((n,b,t) -> {
            assertThat(service(disk()).run(1,1,10).get("status")).isEqualTo("BUSY"); disk().putVerified(n,b,t);
        });
        assertThat(slow.run(1,1,10).get("archivedRows")).isEqualTo(1);
        UUID dead=UUID.randomUUID();
        jdbc.update("insert into analytics_private.maintenance_lease values ('daily',?,now()-interval '1 second')",dead);
        jdbc.update("insert into analytics_private.maintenance_runs(id,started_at,status) values (?,now()-interval '11 minutes','RUNNING')",dead);
        service(disk()).run(1,1,10);
        assertThat(jdbc.queryForObject("select status from analytics_private.maintenance_runs where id=?",String.class,dead)).isEqualTo("ABANDONED");
        assertThatThrownBy(() -> service(disk()).run(101,1,10)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void leaseFencingPreventsStaleSuccess() throws Exception {
        ingest(raw("a","click","one","Chrome/150",yesterday));
        assertThatThrownBy(() -> service((n,b,t) -> {
            disk().putVerified(n,b,t);
            jdbc.update("update analytics_private.maintenance_lease set owner=?",UUID.randomUUID());
        }).run(1,1,10)).isInstanceOf(IllegalStateException.class);
        assertThat(count("analytics_private.fact_archive_receipts")).isZero();
    }

    @Test void kafkaWakeWaitsForDurableCommitThenReplayDoesNotInflateCounts() throws Exception {
        String topic="analytics.raw.events";
        var broker=new EmbeddedKafkaKraftBroker(1,1,topic);
        broker.afterPropertiesSet();
        var producerFactory=new DefaultKafkaProducerFactory<String,String>(KafkaTestUtils.producerProps(broker));
        var producer=new KafkaTemplate<>(producerFactory);
        KafkaMessageListenerContainer<String,String> container=null;
        try {
            String payload=json.writeValueAsString(raw("kafka-one","click","one","Chrome/150",yesterday));
            producer.send(topic,payload).get(5,TimeUnit.SECONDS);
            var properties=new KafkaProperties(); properties.setBootstrapServers(List.of(broker.getBrokersAsString()));
            var probe=new KafkaRecoveryProbe(properties,topic,"maintenance-e2e",true);
            assertThat(probe.awaitCommitted(1000).get("status")).isEqualTo("PENDING");
            var consumerProps=KafkaTestUtils.consumerProps("maintenance-e2e","false",broker);
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
            var cp=new ContainerProperties(topic); cp.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
            cp.setMessageListener((BatchAcknowledgingMessageListener<String,String>)(records,ack) -> {
                for(var record:records) {
                    try { ingest(json.readValue(record.value(),RawEvent.class)); }
                    catch(Exception e) { throw new IllegalStateException(e); }
                }
                ack.acknowledge();
            });
            container=new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(consumerProps,
                    new org.apache.kafka.common.serialization.StringDeserializer(),new org.apache.kafka.common.serialization.StringDeserializer()),cp);
            container.start();
            assertThat(probe.awaitCommitted(15000).get("status")).isEqualTo("CAUGHT_UP");
            assertThat(count("public.behavior_events")).isEqualTo(1);
            container.stop();
            producer.send(topic,payload).get(5,TimeUnit.SECONDS);
            container.start();
            assertThat(probe.awaitCommitted(15000).get("status")).isEqualTo("CAUGHT_UP");
            assertThat(count("public.behavior_events")).isEqualTo(1);
            assertThat(reconcile().get("status")).isEqualTo("MATCHED");
            assertThat(service(disk()).run(2,10,10).get("archivedRows")).isEqualTo(1);
        } finally {
            if(container!=null) container.stop(); producer.destroy(); producerFactory.destroy(); broker.destroy();
        }
    }
}
