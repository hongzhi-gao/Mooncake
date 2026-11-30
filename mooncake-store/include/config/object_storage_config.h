#pragma once

#include <cstdint>
#include <string>
#include <ylt/reflection/user_reflect_macro.hpp>

namespace mooncake {

enum class ObjectStorageWriteMode : uint8_t { SYNC };

// Non-secret cluster configuration. Credentials remain process-local.
// 例如两个进程都指向同一个 MinIO endpoint、bucket 和 prefix，就能
// 使用同一命名空间。各进程可以分别加载自己的访问凭据。
struct ObjectReplicaTarget {
    std::string provider;
    std::string endpoint;
    std::string bucket;
    std::string region;
    std::string prefix;
    bool path_style{false};
    YLT_REFL(ObjectReplicaTarget, provider, endpoint, bucket, region, prefix,
             path_style);
    bool operator==(const ObjectReplicaTarget&) const = default;
};

struct ObjectStorageConfig {
    bool enabled{false};
    ObjectReplicaTarget target;
    // max_object_bytes 限制一笔写入的总字节数，max_staging_bytes 限制同一
    // 后端为并发写入额外占用的主机缓冲。全是主机片段的写入仍受前者约束。
    uint64_t max_object_bytes{256ULL * 1024 * 1024};
    uint64_t max_staging_bytes{1024ULL * 1024 * 1024};
    uint64_t max_pending_records{10000};
    uint64_t maintenance_batch_size{32};
    uint64_t cleanup_interval_ms{10000};
    uint64_t max_gc_records{100000};
    uint64_t unknown_upload_retention_ms{24ULL * 60 * 60 * 1000};
    uint64_t gc_scan_interval_ms{24ULL * 60 * 60 * 1000};
    uint64_t gc_min_object_age_ms{24ULL * 60 * 60 * 1000};
    uint64_t cleanup_max_backoff_ms{60ULL * 60 * 1000};
    bool Validate() const;
    std::string NamespaceId() const;
    YLT_REFL(ObjectStorageConfig, enabled, target, max_object_bytes,
             max_staging_bytes, max_pending_records, maintenance_batch_size,
             cleanup_interval_ms, max_gc_records, unknown_upload_retention_ms,
             gc_scan_interval_ms, gc_min_object_age_ms, cleanup_max_backoff_ms);
};

// Disjoint logical namespace for immutable uploads owned by this HA cluster.
std::string ObjectStorageGcPrefix(const std::string& cluster_id);

}  // namespace mooncake
