#include "storage/distributed/object_storage_backend.h"

#include <algorithm>
#include <limits>
#include <new>
#include <optional>
#include <stdexcept>
#include <utility>

namespace mooncake {
namespace {

constexpr uint64_t kMaxReadChunkBytes = 4ULL * 1024 * 1024;

class StagingReservation {
   public:
    static std::optional<StagingReservation> TryAcquire(
        std::atomic<uint64_t>& bytes, uint64_t limit, uint64_t size) {
        auto current = bytes.load();
        do {
            // 先比较 current，再做剩余容量减法。调低上限后 current 可能暂时已超额；
            // 这种情况直接拒绝新借用，避免无符号减法绕回成一个很大的可用值。
            if (size && (current >= limit || size > limit - current)) {
                return std::nullopt;
            }
        } while (!bytes.compare_exchange_weak(current, current + size));
        return StagingReservation(bytes, size);
    }

    StagingReservation(const StagingReservation&) = delete;
    StagingReservation& operator=(const StagingReservation&) = delete;
    StagingReservation(StagingReservation&& other) noexcept
        : bytes_(std::exchange(other.bytes_, nullptr)), size_(other.size_) {}
    StagingReservation& operator=(StagingReservation&&) = delete;

    ~StagingReservation() {
        if (bytes_ != nullptr) {
            bytes_->fetch_sub(size_);
        }
    }

   private:
    StagingReservation(std::atomic<uint64_t>& bytes, uint64_t size)
        : bytes_(&bytes), size_(size) {}

    std::atomic<uint64_t>* bytes_;
    uint64_t size_;
};

tl::expected<uint64_t, ErrorCode> SliceBytes(const std::vector<Slice>& slices,
                                             uint64_t available) {
    uint64_t total_bytes = 0;
    for (const auto& slice : slices) {
        if (slice.size != 0 && slice.ptr == nullptr) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (slice.size > available - total_bytes) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        total_bytes += slice.size;
    }
    return total_bytes;
}

ErrorCode ValidateWriteSlices(uint64_t object_size, uint64_t max_object_bytes,
                              const std::vector<Slice>& slices) {
    if (object_size > max_object_bytes ||
        object_size > std::numeric_limits<size_t>::max()) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto total_bytes = SliceBytes(slices, object_size);
    if (!total_bytes) {
        return total_bytes.error();
    }
    return *total_bytes == object_size ? ErrorCode::OK
                                       : ErrorCode::INVALID_PARAMS;
}

tl::expected<uint64_t, ErrorCode> ValidateReadSlices(
    uint64_t object_size, uint64_t max_object_bytes,
    const std::vector<Slice>& slices, uint64_t offset) {
    if (object_size > max_object_bytes || offset > object_size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto total_bytes = SliceBytes(slices, object_size - offset);
    if (!total_bytes || *total_bytes == 0) {
        return total_bytes;
    }
    const auto max_offset =
        static_cast<uint64_t>(std::numeric_limits<off_t>::max());
    if (offset > max_offset || *total_bytes - 1 > max_offset - offset) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return total_bytes;
}

}  // namespace

ObjectStorageBackend::ObjectStorageBackend(
    ObjectStorageBackendConfig config,
    std::shared_ptr<ObjectStorageAdapter> adapter)
    : config_(config),
      adapter_(std::move(adapter)),
      max_staging_bytes_(config.max_staging_bytes) {
    if (!adapter_ || config_.max_object_bytes == 0 ||
        config_.max_staging_bytes == 0) {
        throw std::invalid_argument(
            "Invalid object storage backend configuration");
    }
}

// 修改的是整个后端的共享暂存额度。已经占用的暂存会随请求结束释放，
// 后续 WriteV 使用新的上限检查还能否借到空间。
void ObjectStorageBackend::SetMaxStagingBytes(uint64_t limit) {
    if (limit == 0) throw std::invalid_argument("Invalid object staging limit");
    max_staging_bytes_.store(limit);
}

ErrorCode ObjectStorageBackend::Write(const std::string& object_key,
                                      uint64_t object_size,
                                      const std::vector<Slice>& slices,
                                      const Copy& to_host,
                                      bool* upload_started) {
    if (upload_started != nullptr) {
        *upload_started = false;
    }
    const auto validation =
        ValidateWriteSlices(object_size, config_.max_object_bytes, slices);
    if (validation != ErrorCode::OK) {
        return validation;
    }
    if (object_size != 0 && !to_host) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!adapter_->SupportsSinglePutAttempt()) {
        return ErrorCode::NOT_SUPPORTED;
    }

    auto reservation = StagingReservation::TryAcquire(
        staging_bytes_, max_staging_bytes_.load(), object_size);
    if (!reservation) {
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }
    std::unique_ptr<char[]> staging(new (std::nothrow) char[object_size]);
    if (!staging) {
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }

    size_t offset = 0;
    for (const auto& slice : slices) {
        if (slice.size != 0 &&
            !to_host(staging.get() + offset, slice.ptr, slice.size)) {
            return ErrorCode::TRANSFER_FAIL;
        }
        offset += slice.size;
    }

    if (upload_started != nullptr) {
        *upload_started = true;
    }
    const auto result =
        adapter_->PutOnce(object_key, {staging.get(), object_size});
    return result ? ErrorCode::OK : result.error();
}

ErrorCode ObjectStorageBackend::WriteV(const std::string& object_key,
                                       uint64_t object_size,
                                       const std::vector<Slice>& slices,
                                       const IsHostMemory& is_host,
                                       const Copy& to_host,
                                       bool* upload_started) {
    return WriteV(object_key, object_size, slices, is_host, to_host,
                  upload_started, nullptr);
}

ErrorCode ObjectStorageBackend::WriteV(const std::string& object_key,
                                       uint64_t object_size,
                                       const std::vector<Slice>& slices,
                                       const IsHostMemory& is_host,
                                       const Copy& to_host,
                                       bool* upload_started, bool* may_exist) {
    // 先按「尚未开始上传」初始化结果。参数、预算或设备复制失败都会在发送
    // 请求前返回，因此这些路径不会留下需要跟踪的远端对象。
    if (may_exist) *may_exist = false;
    if (upload_started != nullptr) {
        *upload_started = false;
    }
    const auto validation =
        ValidateWriteSlices(object_size, config_.max_object_bytes, slices);
    if (validation != ErrorCode::OK) {
        return validation;
    }
    if (object_size != 0 && !is_host) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (slices.size() > static_cast<size_t>(std::numeric_limits<int>::max())) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!adapter_->SupportsSinglePutVAttempt()) {
        return ErrorCode::NOT_SUPPORTED;
    }

    // 保持各片段的原始顺序。比如 8 MiB 主机内存 + 4 MiB 设备内存会生成
    // 两个 iovec，但只占用 4 MiB 主机暂存。主机片段一直借用到同步 PUT 返回。
    std::vector<iovec> iov;
    iov.reserve(slices.size());
    uint64_t staging_bytes = 0;
    for (const auto& slice : slices) {
        const bool borrow = slice.size != 0 && is_host(slice);
        iov.push_back({borrow ? slice.ptr : nullptr, slice.size});
        if (!borrow) {
            staging_bytes += slice.size;
        }
    }
    if (staging_bytes != 0 && !to_host) {
        return ErrorCode::INVALID_PARAMS;
    }
    // 额度由同一个后端的并发写入共享。拿到额度后若分配缓冲失败，reservation
    // 会在离开作用域时归还额度，其他请求随后就能使用这部分空间。
    auto reservation =
        staging_bytes != 0
            ? StagingReservation::TryAcquire(
                  staging_bytes_, max_staging_bytes_.load(), staging_bytes)
            : std::nullopt;
    if (staging_bytes != 0 && !reservation) {
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }
    std::unique_ptr<char[]> staging;
    if (staging_bytes != 0) {
        staging.reset(new (std::nothrow) char[staging_bytes]);
        if (!staging) {
            return ErrorCode::NO_AVAILABLE_HANDLE;
        }
    }
    size_t offset = 0;
    for (size_t i = 0; i < slices.size(); ++i) {
        if (iov[i].iov_len != 0 && iov[i].iov_base == nullptr) {
            if (!to_host(staging.get() + offset, slices[i].ptr,
                         slices[i].size)) {
                return ErrorCode::TRANSFER_FAIL;
            }
            iov[i].iov_base = staging.get() + offset;
            offset += slices[i].size;
        }
    }
    // 到这里所有数据都已就绪，接下来只发一次 PUT。upload_started 表示
    // 已经进入发送阶段，may_exist 则表示远端可能留下对象，两者含义不同。
    if (upload_started != nullptr) {
        *upload_started = true;
    }
    const int count = static_cast<int>(iov.size());
    const auto result = may_exist
                            ? adapter_->PutVOnceWithOutcome(
                                  object_key, iov.data(), count, *may_exist)
                            : adapter_->PutVOnce(object_key, iov.data(), count);
    return result ? ErrorCode::OK : result.error();
}

ErrorCode ObjectStorageBackend::Read(const std::string& object_key,
                                     uint64_t object_size,
                                     const std::vector<Slice>& slices,
                                     uint64_t offset, const Copy& from_host) {
    // 读请求先以描述符校验偏移和目标切片总量。客户端可以降低写入上限，
    // 很早以前已经提交的大对象仍可按读取配置分块读取。
    const auto total_bytes = ValidateReadSlices(
        object_size,
        config_.max_read_object_bytes.value_or(config_.max_object_bytes),
        slices, offset);
    if (!total_bytes) {
        return total_bytes.error();
    }
    if (*total_bytes != 0 && !from_host) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (*total_bytes == 0) {
        return ErrorCode::OK;
    }

    const auto chunk =
        // 每块最多同时满足待读量、固定分块上限和当前暂存额度。
        // 比如只给 1 MiB 暂存，后端会将较大的范围拆成若干次小读。
        std::min({*total_bytes, kMaxReadChunkBytes, max_staging_bytes_.load()});
    auto reservation = StagingReservation::TryAcquire(
        staging_bytes_, max_staging_bytes_.load(), chunk);
    if (!reservation) {
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }
    std::unique_ptr<char[]> staging(new (std::nothrow) char[chunk]);
    if (!staging) {
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }

    size_t slice_index = 0;
    size_t slice_offset = 0;
    for (uint64_t remaining = *total_bytes; remaining != 0;) {
        const auto length = std::min(chunk, remaining);
        const auto result = adapter_->GetRange(
            object_key, staging.get(), length, static_cast<off_t>(offset));
        if (!result) {
            return result.error();
        }
        if (*result != length) {
            return ErrorCode::FILE_READ_FAIL;
        }

        for (size_t done = 0; done < length;) {
            while (slice_offset == slices[slice_index].size) {
                ++slice_index;
                slice_offset = 0;
            }
            const auto count = std::min<uint64_t>(
                length - done, slices[slice_index].size - slice_offset);
            if (!from_host(
                    static_cast<char*>(slices[slice_index].ptr) + slice_offset,
                    staging.get() + done, count)) {
                return ErrorCode::TRANSFER_FAIL;
            }
            done += count;
            slice_offset += count;
        }
        remaining -= length;
        offset += length;
    }
    return ErrorCode::OK;
}

ErrorCode ObjectStorageBackend::Read(const std::string& object_key,
                                     uint64_t object_size,
                                     const std::vector<Slice>& slices,
                                     uint64_t offset, const Copy& from_host,
                                     const IsHostMemory& is_host) {
    if (!is_host) {
        return Read(object_key, object_size, slices, offset, from_host);
    }
    const Slice* direct = nullptr;
    for (const auto& slice : slices) {
        if (slice.size == 0) {
            continue;
        }
        if (direct != nullptr) {
            return Read(object_key, object_size, slices, offset, from_host);
        }
        direct = &slice;
    }
    if (direct == nullptr) {
        return Read(object_key, object_size, slices, offset, from_host);
    }
    const auto total_bytes = ValidateReadSlices(
        object_size,
        config_.max_read_object_bytes.value_or(config_.max_object_bytes),
        slices, offset);
    if (!total_bytes) {
        return total_bytes.error();
    }
    if (!is_host(*direct)) {
        return Read(object_key, object_size, slices, offset, from_host);
    }
    const auto chunk =
        // 单个主机缓冲可直接接收范围读，无需借用暂存空间。
        // 每次请求仍受分块和当前额度限制，避免构造过大的单次 GET。
        std::min({*total_bytes, kMaxReadChunkBytes, max_staging_bytes_.load()});
    for (uint64_t done = 0; done < *total_bytes;) {
        const auto length = std::min(chunk, *total_bytes - done);
        const auto result = adapter_->GetRange(
            object_key, static_cast<char*>(direct->ptr) + done, length,
            static_cast<off_t>(offset + done));
        if (!result) {
            return result.error();
        }
        if (*result != length) {
            return ErrorCode::FILE_READ_FAIL;
        }
        done += length;
    }
    return ErrorCode::OK;
}

}  // namespace mooncake
