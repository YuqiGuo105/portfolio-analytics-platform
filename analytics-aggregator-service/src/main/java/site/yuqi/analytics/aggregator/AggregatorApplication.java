package site.yuqi.analytics.aggregator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class AggregatorApplication {

    public static void main(String[] args) {
        if ("true".equals(System.getenv("ANALYTICS_MAINTENANCE_JOB"))) {
            site.yuqi.analytics.aggregator.maintenance.MaintenanceMain.main(args);
            return;
        }
        SpringApplication.run(AggregatorApplication.class, args);
    }
}
