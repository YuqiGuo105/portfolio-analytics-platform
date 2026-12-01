package site.yuqi.analytics.aggregator.maintenance;

/** Create-only writes; an implementation must verify the uploaded bytes. */
public interface ArchiveStore {
    void putVerified(String name, byte[] bytes, String contentType) throws Exception;
}
