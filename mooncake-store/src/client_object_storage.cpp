#include "client_service.h"

#include <limits>

#include "device/accelerator_registry.h"
#include "storage/distributed/object_replica_io.h"

namespace mooncake {
namespace {
bool ShouldRetryObjectCompletion(const tl::expected<void, ErrorCode>& result) {
    return !result && result.error() != ErrorCode::ILLEGAL_CLIENT &&
           result.error() != ErrorCode::INVALID_PARAMS;
}
}  // namespace

tl::expected<std::shared_ptr<ObjectStorageBackend>, ErrorCode>
// 后端按描述符的 namespace_id 复用。比如换主后配置指向另一个 bucket，
// 必须先校验与描述符一致，避免拿旧对象名去错误的目标读写。
Client::GetObjectStorageBackend(const std::string& namespace_id) {
    std::lock_guard lock(object_storage_init_mutex_);
    if (object_storage_config_current_ && object_storage_backend_ &&
        namespace_id == object_storage_namespace_)
        return object_storage_backend_;
    if (!transfer_submitter_) return tl::unexpected(ErrorCode::NOT_SUPPORTED);

    // A new leader may enable object storage or select its first target.
    // Only install the target the master confirms for this descriptor.
    auto config = master_client_.GetObjectStorageConfig();
    if (!config) return tl::unexpected(config.error());
    if (!config->enabled) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto target_namespace = config->NamespaceId();
    if (namespace_id != target_namespace)
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    if (object_storage_backend_ &&
        object_storage_namespace_ == target_namespace) {
        // 同一命名空间只改变暂存预算时，复用已初始化的适配器并刷新额度，
        // 已有调用仍可持有同一个后端。
        object_storage_backend_->SetMaxStagingBytes(config->max_staging_bytes);
        object_storage_config_current_ = true;
        return object_storage_backend_;
    }
    auto adapter = CreateObjectReplicaAdapter(*config);
    if (!adapter) return tl::unexpected(adapter.error());
    // object_storage_max_object_bytes 已由签发描述符的 Master 检查；客户端按
    // 描述符处理可读对象。object_storage_max_staging_bytes 则约束本地临时复制。
    object_storage_backend_ = std::make_shared<ObjectStorageBackend>(
        // The issuing master enforces its current write limit. Descriptors
        // can outlive a limit change across leader switches.
        ObjectStorageBackendConfig{
            .max_object_bytes = std::numeric_limits<uint64_t>::max(),
            .max_staging_bytes = config->max_staging_bytes},
        *adapter);
    object_storage_namespace_ = std::move(target_namespace);
    object_storage_config_current_ = true;
    EnsureStorageControlPlaneStarted();
    return object_storage_backend_;
}
// 使用 Start 返回的物理对象名上传，内存片段则交给 WriteV 按设备类型
// 选择借用或复制。例如 GPU 片段要先复制到主机，再与其他片段一起发送。
ErrorCode Client::WriteObjectStorageReplica(const Replica::Descriptor& replica,
                                            const std::vector<Slice>& slices) {
    const auto& object = replica.get_object_storage_descriptor();
    auto backend = GetObjectStorageBackend(object.namespace_id);
    if (!backend) {
        ReportObjectStorageUpload(object.object_key,
                                  ObjectUploadOutcome::NOT_STARTED);
        return backend.error();
    }
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    bool may_exist = false;
    auto start = std::chrono::steady_clock::now();
    auto error = (*backend)->WriteV(
        object.object_key, object.object_size, slices,
        [&](const Slice& slice) {
            return !runtime.FindDeviceForPointer(slice.ptr);
        },
        [&](void* dst, const void* src, size_t size) {
            return runtime.CopyToHost(dst, src, size);
        },
        nullptr, &may_exist);
    if (metrics_)
        metrics_->transfer_metric.object_put_latency_us.observe(
            elapsed_us_since(start));
    if (error == ErrorCode::OK) {
        if (metrics_)
            metrics_->transfer_metric.total_write_bytes.inc(object.object_size);
        // PutEnd persists completion. Only a failed/abandoned finalization
        // queues a separate completion notification.
    } else {
        // 接入失败若能排除远端写入，就报告 NOT_WRITTEN。等待 PUT 响应超时
        // 则报告 UNKNOWN，Master 会为这个名字保留后续清理所需的状态。
        ReportObjectStorageUpload(object.object_key,
                                  may_exist ? ObjectUploadOutcome::UNKNOWN
                                            : ObjectUploadOutcome::NOT_WRITTEN);
    }
    return error;
}
// 读请求使用已有描述符，例如旧租约上的 obj-A 仍可直读。
// offset 和所有目标片段的总长度一起决定本次读取的对象范围。
ErrorCode Client::ReadObjectStorageReplica(const Replica::Descriptor& replica,
                                           const std::vector<Slice>& slices,
                                           uint64_t offset) {
    const auto& object = replica.get_object_storage_descriptor();
    auto backend = GetObjectStorageBackend(object.namespace_id);
    if (!backend) return backend.error();
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    auto start = std::chrono::steady_clock::now();
    auto result = (*backend)->Read(
        object.object_key, object.object_size, slices, offset,
        [&](void* dst, const void* src, size_t size) {
            return runtime.CopyFromHost(dst, src, size);
        },
        [&](const Slice& slice) {
            return !runtime.FindDeviceForPointer(slice.ptr);
        });
    if (metrics_) {
        metrics_->transfer_metric.object_get_latency_us.observe(
            elapsed_us_since(start));
        if (result == ErrorCode::OK) {
            uint64_t bytes_read = 0;
            for (const auto& slice : slices) bytes_read += slice.size;
            metrics_->transfer_metric.total_read_bytes.inc(bytes_read);
        }
    }
    return result;
}
// 这条 RPC 只告知 Master 上传结果。例如 PUT 超时后上报 UNKNOWN 遇到
// 短暂的换主错误，之后重试的是结果通知，远端 PUT 仍只有原来那次。
void Client::ReportObjectStorageUpload(const std::string& name,
                                       ObjectUploadOutcome outcome) {
    const auto result = master_client_.FinishObjectStorageUpload(name, outcome);
    if (ShouldRetryObjectCompletion(result)) {
        {
            std::lock_guard lock(object_storage_completions_mutex_);
            object_storage_completions_.insert_or_assign(name, outcome);
        }
        EnsureStorageControlPlaneStarted();
    }
}
// 当 PUT 已成功但 KV 的 End 失败或放弃时，按物理对象名排队补报 COMPLETE。
// Master 由此知道上传已结束，仍按自己的 KV 提交和退役状态决定下一步。
void Client::QueueObjectStorageCompletions(
    const std::vector<Replica::Descriptor>& replicas) {
    bool queued = false;
    {
        std::lock_guard lock(object_storage_completions_mutex_);
        for (const auto& replica : replicas) {
            if (!replica.is_object_storage_replica()) continue;
            const auto& object = replica.get_object_storage_descriptor();
            if (object.write_mode != ObjectStorageWriteMode::SYNC) continue;
            object_storage_completions_.insert_or_assign(
                object.object_key, ObjectUploadOutcome::COMPLETE);
            queued = true;
        }
    }
    if (queued) EnsureStorageControlPlaneStarted();
}
void Client::PollObjectStorage() {
    std::vector<std::pair<std::string, ObjectUploadOutcome>> pending;
    {
        std::lock_guard lock(object_storage_completions_mutex_);
        // 每轮从上次处理的位置接着遍历并在末尾回绕。某个结果长期重试时，
        // 排在它后面的对象也能收到处理机会。
        auto it = object_storage_completions_.upper_bound(last_polled_object_);
        const auto count =
            std::min(kTaskBatchSize, object_storage_completions_.size());
        for (size_t i = 0; i < count; ++i) {
            if (it == object_storage_completions_.end())
                it = object_storage_completions_.begin();
            pending.push_back(*it++);
        }
    }
    for (const auto& [name, outcome] : pending) {
        if (!task_poll_running_.load()) break;
        last_polled_object_ = name;
        const auto result =
            master_client_.FinishObjectStorageUpload(name, outcome);
        if (!ShouldRetryObjectCompletion(result)) {
            std::lock_guard lock(object_storage_completions_mutex_);
            const auto it = object_storage_completions_.find(name);
            // Do not erase a newer outcome queued while this RPC was running.
            if (it != object_storage_completions_.end() &&
                it->second == outcome)
                object_storage_completions_.erase(it);
        }
    }
}
}  // namespace mooncake
