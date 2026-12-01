package site.yuqi.analytics.aggregator.maintenance;

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import java.util.Arrays;

/** Uses the job's workload identity, never a downloaded service-account key. */
public final class GcsArchiveStore implements ArchiveStore {
    private final Storage storage;
    private final String bucket;

    public GcsArchiveStore(Storage storage, String bucket) {
        this.storage = storage;
        this.bucket = bucket;
    }

    @Override
    public void putVerified(String name, byte[] bytes, String contentType) {
        var blob = storage.create(BlobInfo.newBuilder(bucket, name).setContentType(contentType)
                .setCacheControl("private, no-store").build(), bytes, Storage.BlobTargetOption.doesNotExist());
        byte[] stored = storage.readAllBytes(BlobId.of(bucket, name, blob.getGeneration()));
        if (!Arrays.equals(bytes, stored)) throw new IllegalStateException("archive_verification_failed");
    }
}
