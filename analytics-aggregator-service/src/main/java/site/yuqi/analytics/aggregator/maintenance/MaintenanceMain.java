package site.yuqi.analytics.aggregator.maintenance;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.storage.StorageOptions;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import site.yuqi.analytics.aggregator.service.RetentionService;

/** No web server, Kafka listener, Redis, or public endpoint in the daily job. */
public final class MaintenanceMain {
    private MaintenanceMain() {}

    public static void main(String[] args) {
        try {
            HikariConfig config = new HikariConfig();
            config.setJdbcUrl(required("SPRING_DATASOURCE_URL"));
            config.setUsername(required("SPRING_DATASOURCE_USERNAME"));
            config.setPassword(required("SPRING_DATASOURCE_PASSWORD"));
            config.setMaximumPoolSize(2);
            config.setMinimumIdle(0);
            config.setConnectionTimeout(10000);
            config.setConnectionInitSql("set statement_timeout='5s'");
            try (var pool = new HikariDataSource(config)) {
                JdbcTemplate jdbc = new JdbcTemplate(pool);
                jdbc.setQueryTimeout(20);
                var storage = StorageOptions.newBuilder().setRetrySettings(StorageOptions.getDefaultRetrySettings()
                        .toBuilder().setMaxAttempts(2).setTotalTimeoutDuration(java.time.Duration.ofSeconds(20)).build()).build().getService();
                var service = new MaintenanceService(jdbc, new GcsArchiveStore(storage, required("ANALYTICS_ARCHIVE_BUCKET")),
                        System.getenv().getOrDefault("ANALYTICS_SITE_ID", "yuqi.site"));
                var result = service.run(50, 500, 180, () -> {
                    // Existing retention periods; bounded sweeps, no canonical fact deletion.
                    var retention = new RetentionService(jdbc, true, 3, 500, 500);
                    retention.purgeStale5mRows();
                    retention.purgeStaleRawEvents();
                    retention.purgeOperationalState();
                });
                // Detailed dimension samples remain in the private database only.
                var summary = new java.util.LinkedHashMap<>(result);
                if (summary.get("reconciliation") instanceof java.util.Map<?,?> check) {
                    summary.put("reconciliation", check.get("status"));
                    summary.put("severity", "MISMATCH".equals(check.get("status"))
                            || Boolean.TRUE.equals(result.get("backlogRemaining")) ? "WARNING" : "INFO");
                }
                summary.put("event", "analytics_daily_maintenance");
                System.out.println(new ObjectMapper().writeValueAsString(summary));
            }
        } catch (Exception e) {
            // Do not put connection strings or fact content into Cloud Logging.
            System.err.println("analytics_maintenance_failed:" + e.getClass().getSimpleName());
            System.exit(1);
        }
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value==null || value.isBlank()) throw new IllegalArgumentException("missing_"+name);
        return value;
    }
}
