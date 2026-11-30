#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "storage/distributed/object_storage_adapter.h"

namespace mooncake {

struct ObjectStorageBackendConfig {
    // 这是本机数据搬运层的限制。写入总字节和共享暂存分别检查；
    // 读上限可单独配置，未指定时沿用 max_object_bytes。
    uint64_t max_object_bytes{256ULL * 1024 * 1024};
    uint64_t max_staging_bytes{1024ULL * 1024 * 1024};
    // 独立使用的读取后端默认采用与写入相同的对象尺寸上限。
    std::optional<uint64_t> max_read_object_bytes{std::nullopt};
};

// Synchronous I/O for a caller-selected immutable object name. The caller owns
// name allocation, upload claims/retries, leases and deletion safety; this
// component does not publish replicas or retry an ambiguous PUT.
// The adapter must be initialized and support concurrent calls if shared.
// Write requires SupportsSinglePutAttempt(); WriteV requires
// SupportsSinglePutVAttempt(). Uses PutOnce/PutVOnce without upload retries.
class ObjectStorageBackend {
   public:
    // Copy between caller memory (possibly device memory) and host staging.
    // Return only when copying is complete; false reports TRANSFER_FAIL.
    using Copy = std::function<bool(void*, const void*, size_t)>;

    // True only when the entire slice is host-accessible. WriteV invokes this
    // once per nonempty slice; Read only for a single nonempty destination.
    using IsHostMemory = std::function<bool(const Slice&)>;

    // Throws std::invalid_argument for a null adapter or zero limits.
    ObjectStorageBackend(ObjectStorageBackendConfig config,
                         std::shared_ptr<ObjectStorageAdapter> adapter);

    // 新主节点改变暂存上限时，
    // 正在使用的额度继续计入当前占用。
    void SetMaxStagingBytes(uint64_t limit);

    // Gather a full object before issuing one PUT. upload_started is reset on
    // entry and set just before invoking PutOnce: true means PUT may have
    // begun, including when the adapter returns an error.
    ErrorCode Write(const std::string& object_key, uint64_t object_size,
                    const std::vector<Slice>& slices, const Copy& to_host,
                    bool* upload_started = nullptr);

    // Borrow host slices and stage only the remaining slices before one
    // PutVOnce. The caller supplies memory classification; no pointer probing
    // is done. Requires SupportsSinglePutVAttempt(). to_host may be empty when
    // every nonempty slice is borrowed. Borrowed payloads must remain valid and
    // unchanged until return. upload_started has the same meaning as Write.
    ErrorCode WriteV(const std::string& object_key, uint64_t object_size,
                     const std::vector<Slice>& slices,
                     const IsHostMemory& is_host, const Copy& to_host,
                     bool* upload_started = nullptr);

    // 额外返回单次 PUT 后对象是否可能已经存在。
    // 同步返回前须保证切片仍有效。遇到超时，可以同时得到上传错误和
    // may_exist=true，调用方据此保留清理记录。
    ErrorCode WriteV(const std::string& object_key, uint64_t object_size,
                     const std::vector<Slice>& slices,
                     const IsHostMemory& is_host, const Copy& to_host,
                     bool* upload_started, bool* may_exist);

    // Coalesce continuous object ranges across destination slice boundaries,
    // then scatter using at most min(4 MiB, max_staging_bytes) of
    // staging. Errors may leave destination slices partially written.
    ErrorCode Read(const std::string& object_key, uint64_t object_size,
                   const std::vector<Slice>& slices, uint64_t offset,
                   const Copy& from_host);

    // Opt into direct GetRange for a single nonempty host slice. The caller
    // must keep that destination valid, writable and exclusively owned until
    // return. Direct reads skip from_host and payload staging; failures may
    // modify the destination, including with an HTTP error body. GETs retain
    // the same chunk bound as staged reads. Other layouts use from_host and
    // staging as above. An empty predicate keeps the staged behavior.
    ErrorCode Read(const std::string& object_key, uint64_t object_size,
                   const std::vector<Slice>& slices, uint64_t offset,
                   const Copy& from_host, const IsHostMemory& is_host);

   private:
    const ObjectStorageBackendConfig config_;
    const std::shared_ptr<ObjectStorageAdapter> adapter_;
    // 已持有的缓冲占用 staging_bytes_；新请求读原子上限做准入。
    // 因此热更新预算无需销毁正在被其他线程使用的后端。
    std::atomic<uint64_t> max_staging_bytes_;
    std::atomic<uint64_t> staging_bytes_{0};
};

}  // namespace mooncake
