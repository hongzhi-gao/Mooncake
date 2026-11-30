#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "replica.h"
#include "config/object_storage_config.h"

namespace mooncake {

// Object addressing only; this review unit does not add a Store replica type.
struct ObjectStorageLocation {
    std::string object_key;
    uint64_t object_size{0};
    YLT_REFL(ObjectStorageLocation, object_key, object_size);
};

enum class ObjectUploadPhase : uint8_t {
    AUTHORIZED = 0,
    UPLOADED = 1,
    RETIRED = 2,
};

// 此处只记录对象事实，逻辑键的可见性由 Master 元数据决定。
// 可扫描命名空间内，结果不确定的退役上传会保留一段有限时间。
// 记录移交后才出现的 PUT 由孤儿扫描回收。
struct ObjectUploadRecord {
    ObjectReplicaTarget target;
    std::string tenant_id;
    std::string key;
    UUID writer{};
    ReplicaID replica_id{0};
    ObjectStorageLocation object;
    ObjectUploadPhase phase{ObjectUploadPhase::AUTHORIZED};
    uint64_t not_before_ms{0};
    // 标记客户端已确认上传结束。超时后对象即使已退役，也可能晚于第一次 DELETE 到达。
    bool upload_finished{false};
    // 任何服务过此不可变对象的 Master 可授予的最大读租约时长。
    struct_pack::compatible<uint64_t, 1> read_lease_ttl_ms;
    YLT_REFL(ObjectUploadRecord, target, tenant_id, key, writer, replica_id,
             object, phase, not_before_ms, upload_finished, read_lease_ttl_ms);
};

// One ordered-log entry changes visibility and its upload/retirement
// obligations together. metadata_payload is the existing MetadataPayload codec.
struct ObjectReplicaMutation {
    ObjectReplicaTarget target;
    std::vector<ObjectUploadRecord> records;
    std::vector<std::string> forget;
    std::string metadata_payload;
    bool remove_value{false};
    // 超时退役记录可移交命名空间的孤儿回收，移交不表示已确认上传完成。
    // 带任期保护的日志回放会分别校验两类清理列表。
    // 该列表表示保留期已过并移交孤儿扫描。回放仍会核对目标与对象身份，
    // 保证这种忘记操作只能针对允许移交的退役记录。
    struct_pack::compatible<std::vector<std::string>, 1> expired_forget;
    struct_pack::compatible<std::vector<std::string>, 1> orphan_deletes;
    YLT_REFL(ObjectReplicaMutation, target, records, forget, metadata_payload,
             remove_value, expired_forget, orphan_deletes);
};

struct ObjectReplicaSnapshot {
    std::optional<ObjectReplicaTarget> target;
    std::vector<ObjectUploadRecord> records;
    YLT_REFL(ObjectReplicaSnapshot, target, records);
};

}  // namespace mooncake
