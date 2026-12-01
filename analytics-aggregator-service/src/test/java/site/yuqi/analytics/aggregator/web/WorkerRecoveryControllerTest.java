package site.yuqi.analytics.aggregator.web;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import site.yuqi.analytics.aggregator.service.*;
import site.yuqi.analytics.aggregator.governance.*;
import java.util.Map;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerRecoveryControllerTest {
    @Test void drainsOutboxAndReportsPendingWithoutChangingOffsets() throws Exception {
        var outbox=mock(AnalyticsEventOutboxRelay.class);
        var governance=mock(GovernanceWorker.class);
        var kafka=mock(KafkaRecoveryProbe.class);
        when(outbox.drainOnce()).thenReturn(2,1,0);
        when(kafka.awaitCommitted(anyLong())).thenReturn(Map.of("status","PENDING","remaining",3));
        var result=new WorkerRecoveryController(outbox,governance,kafka).drain(10000,null);
        assertThat(result).containsEntry("claimed",3).containsEntry("status","pending");
        verify(outbox,times(3)).drainOnce(); verify(governance).runIfDue();
    }

    @Test void governanceOnlyDoesNotTouchKafkaOrOutbox() throws Exception {
        var outbox=mock(AnalyticsEventOutboxRelay.class);
        var kafka=mock(KafkaRecoveryProbe.class);
        var controller=new WorkerRecoveryController(outbox,mock(GovernanceWorker.class),kafka);
        assertThat(controller.drain(1000,"visitor-governance")).containsEntry("status","completed");
        verifyNoInteractions(outbox,kafka);
        assertThatThrownBy(() -> controller.drain(1000,"other")).isInstanceOf(GovernanceException.class);
    }

    @Test void disabledProbeDoesNotNeedBroker() throws Exception {
        assertThat(new KafkaRecoveryProbe(new KafkaProperties(),"raw","test",false).awaitCommitted(1000))
                .containsEntry("status","DISABLED");
    }
}
