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
    // 对象服务适配器，支持 s3 和 oss；Master 的 object_storage_provider 默认 s3。
    std::string provider;
    // 服务地址，启用时必填。例如本地 MinIO 可填 http://127.0.0.1:9000。
    std::string endpoint;
    // 目标桶名，启用时必填。Master 和客户端都在这个桶里操作同一批对象。
    std::string bucket;
    // 请求签名用的区域，启用时显式填写。MinIO 测试使用 us-east-1。
    std::string region;
    // 桶内的部署前缀，启用时必填。集群内的 GC 对象名前缀另外由 cluster_id 派生。
    std::string prefix;
    // 默认 false。为 true 时使用 endpoint/bucket/key，可用于本地 MinIO。
    bool path_style{false};
    YLT_REFL(ObjectReplicaTarget, provider, endpoint, bucket, region, prefix,
             path_style);
    bool operator==(const ObjectReplicaTarget&) const = default;
};

struct ObjectStorageConfig {
    // 默认关闭。Master 启用后，写请求仍需通过 os_replica_num 指定是否申请对象份。
    bool enabled{false};
    // 全体客户端共享的非秘密连接目标。切换目标会改变 NamespaceId。
    ObjectReplicaTarget target;
    // max_object_bytes 限制一笔写入的总字节数，max_staging_bytes 限制同一
    // 后端为并发写入额外占用的主机缓冲。全是主机片段的写入仍受前者约束。
    // 默认 256 MiB。Master 用它校验申请对象副本的整笔写入大小，单位为字节。
    uint64_t max_object_bytes{256ULL * 1024 * 1024};
    // 默认 1 GiB。每个客户端用于设备片段等额外复制的暂存总预算，单位为字节。
    uint64_t max_staging_bytes{1024ULL * 1024 * 1024};
    // 默认 10,000 条。授权中和已上传但尚未提交的对象占用这一额度。
    uint64_t max_pending_records{10000};
    // 默认 32 条。限制一次回收 worker 调用处理的记录数，也限制孤儿扫描页大小。
    uint64_t maintenance_batch_size{32};
    // 默认 10 秒。用于未完成对象的复查和失败删除的初始等待，单位为毫秒。
    uint64_t cleanup_interval_ms{10000};
    // 默认 100,000 条。退役记录达到该高水位时暂停新对象授权。
    uint64_t max_gc_records{100000};
    // 默认 24 小时。先等读保护结束，再用这段毫秒数判断不确定上传何时可移交孤儿扫描。
    uint64_t unknown_upload_retention_ms{24ULL * 60 * 60 * 1000};
    // 默认 24 小时。完整扫描一轮之后的等待时间，单位为毫秒。
    uint64_t gc_scan_interval_ms{24ULL * 60 * 60 * 1000};
    // 默认 24 小时。以对象服务的 LastModified 判断孤儿是否够旧，单位为毫秒。
    uint64_t gc_min_object_age_ms{24ULL * 60 * 60 * 1000};
    // 默认 1 小时。退役对象的删除退避与失败扫描的等待上限，单位为毫秒。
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
