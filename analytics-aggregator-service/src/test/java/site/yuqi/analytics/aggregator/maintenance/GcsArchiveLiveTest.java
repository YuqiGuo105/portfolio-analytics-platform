package site.yuqi.analytics.aggregator.maintenance;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.storage.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.*;

/** Opt-in acceptance: tiny synthetic object only, expired by bucket lifecycle. */
@EnabledIfEnvironmentVariable(named="ANALYTICS_TEST_GCS_BUCKET", matches=".+")
class GcsArchiveLiveTest {
    @Test void realCreateReadbackDuplicateProtectionAndAnonymousDenial() throws Exception {
        String bucket=System.getenv("ANALYTICS_TEST_GCS_BUCKET");
        String gcloud=System.getenv().getOrDefault("ANALYTICS_TEST_GCLOUD_BIN","gcloud");
        // OAuth remains in memory; never print it or write a service-account key.
        Process auth=new ProcessBuilder(gcloud,"auth","print-access-token").start();
        assertThat(auth.waitFor(20,TimeUnit.SECONDS)).isTrue();
        if(auth.exitValue()!=0) throw new IllegalStateException("gcloud_auth_failed");
        String token=new String(auth.getInputStream().readAllBytes(),StandardCharsets.UTF_8).trim();
        Storage storage=StorageOptions.newBuilder().setProjectId("portfolio-notify-prod")
                .setCredentials(GoogleCredentials.create(new AccessToken(token,Date.from(Instant.now().plusSeconds(300)))))
                .build().getService();
        String object="verification/"+UUID.randomUUID()+".json";
        byte[] payload="{\"synthetic\":true,\"purpose\":\"archive acceptance\"}".getBytes(StandardCharsets.UTF_8);
        var store=new GcsArchiveStore(storage,bucket);
        store.putVerified(object,payload,"application/json");
        assertThat(storage.readAllBytes(bucket,object)).isEqualTo(payload);
        assertThatThrownBy(() -> store.putVerified(object,payload,"application/json"))
                .isInstanceOfSatisfying(StorageException.class,e -> assertThat(e.getCode()).isEqualTo(412));
        var request=HttpRequest.newBuilder(URI.create("https://storage.googleapis.com/"+bucket+"/"+object))
                .timeout(Duration.ofSeconds(20)).GET().build();
        int code=HttpClient.newHttpClient().send(request,HttpResponse.BodyHandlers.discarding()).statusCode();
        assertThat(code).isEqualTo(403);
    }
}
