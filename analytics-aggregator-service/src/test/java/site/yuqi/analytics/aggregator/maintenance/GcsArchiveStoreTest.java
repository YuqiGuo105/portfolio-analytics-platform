package site.yuqi.analytics.aggregator.maintenance;

import com.google.cloud.storage.*;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class GcsArchiveStoreTest {
    @Test void createOnlyGenerationPinnedReadback() {
        var storage=mock(Storage.class);
        var blob=mock(Blob.class);
        byte[] bytes={1,2,3};
        when(blob.getGeneration()).thenReturn(42L);
        when(storage.create(any(BlobInfo.class),eq(bytes),any(Storage.BlobTargetOption.class))).thenReturn(blob);
        when(storage.readAllBytes(BlobId.of("private-test","facts/test",42L))).thenReturn(bytes);
        new GcsArchiveStore(storage,"private-test").putVerified("facts/test",bytes,"application/gzip");
        var info=ArgumentCaptor.forClass(BlobInfo.class);
        verify(storage).create(info.capture(),eq(bytes),eq(Storage.BlobTargetOption.doesNotExist()));
        assertThat(info.getValue().getCacheControl()).isEqualTo("private, no-store");
        assertThat(info.getValue().getAcl()).isNull();
        verify(storage).readAllBytes(BlobId.of("private-test","facts/test",42L));
    }

    @Test void corruptionCannotBeAcknowledged() {
        var storage=mock(Storage.class);
        var blob=mock(Blob.class);
        when(blob.getGeneration()).thenReturn(1L);
        when(storage.create(any(BlobInfo.class),any(byte[].class),any(Storage.BlobTargetOption.class))).thenReturn(blob);
        when(storage.readAllBytes(any(BlobId.class))).thenReturn(new byte[]{9});
        assertThatThrownBy(() -> new GcsArchiveStore(storage,"private-test")
                .putVerified("facts/test",new byte[]{1},"application/gzip"))
                .isInstanceOf(IllegalStateException.class).hasMessage("archive_verification_failed");
    }
}
