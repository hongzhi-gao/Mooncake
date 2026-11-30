#include "config/object_storage_config.h"
#include <ylt/struct_pack.hpp>

namespace mooncake {
// 功能关闭时允许省略目标配置。启用后，endpoint、bucket、region 和
// prefix 共同确定访问目标，还需要非零的容量和回收参数。
bool ObjectStorageConfig::Validate() const {
    return !enabled ||
           ((target.provider == "s3" || target.provider == "oss") &&
            !target.endpoint.empty() && !target.bucket.empty() &&
            !target.region.empty() && !target.prefix.empty() &&
            // 数量、字节和时长下限均为正值。比如维护批量设为 0 会让 worker 无法前进。
            max_object_bytes && max_staging_bytes && max_pending_records &&
            maintenance_batch_size && cleanup_interval_ms && max_gc_records &&
            unknown_upload_retention_ms && gc_scan_interval_ms &&
            gc_min_object_age_ms &&
            // 最大退避至少覆盖初始清理间隔。下面四个长周期参数均以毫秒计，最多为 365 天。
            cleanup_max_backoff_ms >= cleanup_interval_ms &&
            cleanup_max_backoff_ms <= 365ULL * 24 * 60 * 60 * 1000 &&
            unknown_upload_retention_ms <= 365ULL * 24 * 60 * 60 * 1000 &&
            gc_scan_interval_ms <= 365ULL * 24 * 60 * 60 * 1000 &&
            gc_min_object_age_ms <= 365ULL * 24 * 60 * 60 * 1000);
}
// 描述符携带这个目标标识。客户端改变 bucket 或 prefix 后，旧描述符的
// 标识会与新配置不匹配，可在发出对象请求前发现配置错位。
std::string ObjectStorageConfig::NamespaceId() const {
    auto bytes =
        struct_pack::serialize<struct_pack::sp_config::DISABLE_TYPE_INFO>(
            target);
    return {bytes.begin(), bytes.end()};
}
// 逐字节把 cluster_id 编成十六进制再加固定前后缀。比如集群 a 对应
// mc-gc-v1-61-；这样集群名中的符号也不会混入对象名的分隔结构。
std::string ObjectStorageGcPrefix(const std::string& cluster_id) {
    constexpr char hex[] = "0123456789abcdef";
    std::string prefix = "mc-gc-v1-";
    for (unsigned char c : cluster_id) {
        prefix += hex[c >> 4];
        prefix += hex[c & 15];
    }
    return prefix + "-";
}
}  // namespace mooncake
