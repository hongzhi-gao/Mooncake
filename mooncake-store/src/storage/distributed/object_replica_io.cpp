#include "storage/distributed/object_replica_io.h"
#ifdef HAVE_S3_ADAPTER
#include "storage/distributed/s3_adapter.h"
#endif
#ifdef HAVE_OSS_ADAPTER
#include "storage/distributed/oss_adapter.h"
#endif
namespace mooncake {
// Master 和客户端根据同一份目标配置各自创建适配器。比如 provider=s3
// 会选择 S3 适配器，访问凭据仍由适配器在自己的进程中加载。
tl::expected<std::shared_ptr<ObjectStorageAdapter>, ErrorCode>
CreateObjectReplicaAdapter(const ObjectStorageConfig& config) {
    if (!config.enabled || !config.Validate())
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    std::shared_ptr<ObjectStorageAdapter> adapter;
#ifdef HAVE_S3_ADAPTER
    if (config.target.provider == "s3")
        adapter = std::make_shared<S3ObjectStorageAdapter>(config.target);
#endif
#ifdef HAVE_OSS_ADAPTER
    if (config.target.provider == "oss")
        adapter = std::make_shared<OssObjectStorageAdapter>(config.target);
#endif
    if (!adapter) return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    auto initialized = adapter->Init();
    if (!initialized) return tl::make_unexpected(initialized.error());
    // 同步副本需要能判断一次具体 PUT 的结果。只有保证单次向量 PUT 的
    // 适配器才能通过这里，客户端才能把结果准确关联到本次授权。
    if (!adapter->SupportsSinglePutVAttempt())
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    return adapter;
}
}  // namespace mooncake
