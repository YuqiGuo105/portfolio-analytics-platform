package site.yuqi.analytics.aggregator.maintenance;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.core.io.ClassPathResource;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.sql.Timestamp;
import java.util.Map;
import java.util.List;

public final class ReconciliationService {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate read;
    private final String sql;

    public ReconciliationService(JdbcTemplate jdbc) throws Exception {
        this.jdbc = jdbc;
        read = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        read.setReadOnly(true);
        read.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        read.setTimeout(30);
        sql = new ClassPathResource("maintenance/reconcile.sql").getContentAsString(StandardCharsets.UTF_8);
    }

    public Map<String, Object> check(String site, Instant from, Instant to) {
        if (!from.isBefore(to) || to.minusSeconds(172800).isAfter(from)) {
            throw new IllegalArgumentException("reconciliation_window_must_be_at_most_two_days");
        }
        return read.execute(status -> {
            jdbc.execute("set local statement_timeout = '20s'");
            // This is enforced by PostgreSQL, not only a convention in Java.
            if (!"on".equals(jdbc.queryForObject("show transaction_read_only", String.class))) {
                throw new IllegalStateException("read_only_transaction_required");
            }
            List<Map<String, Object>> rows = jdbc.queryForList(sql, site, Timestamp.from(from), Timestamp.from(to));
            long mismatches = rows.isEmpty() ? 0 : ((Number) rows.getFirst().get("total_mismatches")).longValue();
            return Map.of("mode", "READ_ONLY", "from", from.toString(), "to", to.toString(),
                    "status", mismatches == 0 ? "MATCHED" : "MISMATCH", "mismatches", mismatches,
                    "samples", rows, "sampleLimit", 200, "projectionVersion", 1);
        });
    }
}
