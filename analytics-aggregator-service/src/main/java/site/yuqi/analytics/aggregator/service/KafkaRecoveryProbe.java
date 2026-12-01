package site.yuqi.analytics.aggregator.service;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.concurrent.TimeUnit;

/** Keeps request CPU available until committed offsets reach an entry snapshot. */
@Service
public class KafkaRecoveryProbe {
    private final Map<String,Object> config;
    private final String topic;
    private final String group;
    private final boolean enabled;

    public KafkaRecoveryProbe(KafkaProperties properties,
                              @Value("${analytics.topics.raw:analytics.raw.events}") String topic,
                              @Value("${spring.kafka.consumer.group-id:portfolio-analytics-aggregator}") String group,
                              @Value("${analytics.recovery.kafka-probe-enabled:false}") boolean enabled) {
        config = new java.util.HashMap<>(properties.buildAdminProperties(null));
        config.put("default.api.timeout.ms", 5000);
        config.put("request.timeout.ms", 5000);
        this.topic=topic; this.group=group; this.enabled=enabled;
    }

    public Map<String,Object> awaitCommitted(long budgetMs) throws Exception {
        if (!enabled) return Map.of("status", "DISABLED");
        long deadline = System.nanoTime()+Math.min(30000,Math.max(1000,budgetMs))*1_000_000L;
        Admin admin = Admin.create(config);
        try {
            var description = admin.describeTopics(java.util.List.of(topic)).allTopicNames()
                    .get(remaining(deadline),TimeUnit.MILLISECONDS).get(topic);
            Map<TopicPartition,OffsetSpec> query = new LinkedHashMap<>();
            description.partitions().forEach(p -> query.put(new TopicPartition(topic,p.partition()),OffsetSpec.latest()));
            var targets = admin.listOffsets(query, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
                    .all().get(remaining(deadline),TimeUnit.MILLISECONDS);
            long lag;
            do {
                var commits = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                        .get(remaining(deadline),TimeUnit.MILLISECONDS);
                lag=0;
                for (var entry : targets.entrySet()) {
                    var commit=commits.get(entry.getKey());
                    lag+=Math.max(0, entry.getValue().offset()-(commit==null?0:commit.offset()));
                }
                if (lag==0) return Map.of("status","CAUGHT_UP","remaining",0);
                if (deadline-System.nanoTime()<400_000_000L) return Map.of("status","PENDING","remaining",lag);
                Thread.sleep(250);
            } while (true);
        } finally { admin.close(Duration.ofMillis(200)); }
    }

    private static long remaining(long deadline) throws java.util.concurrent.TimeoutException {
        long millis=TimeUnit.NANOSECONDS.toMillis(deadline-System.nanoTime());
        if(millis<=0) throw new java.util.concurrent.TimeoutException("kafka_recovery_deadline");
        return millis;
    }
}
