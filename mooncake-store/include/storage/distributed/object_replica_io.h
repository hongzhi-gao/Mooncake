#pragma once
#include "config/object_storage_config.h"
#include "storage/distributed/object_storage_backend.h"
namespace mooncake {
// 调用方用同一个工厂打开显式对象目标。错误会在建后端时暴露，
// 例如选择了当前二进制没有编译的 provider 会返回 NOT_SUPPORTED。
tl::expected<std::shared_ptr<ObjectStorageAdapter>, ErrorCode>
CreateObjectReplicaAdapter(const ObjectStorageConfig& config);
}
