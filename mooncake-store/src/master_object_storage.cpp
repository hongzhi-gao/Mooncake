#include "master_service.h"

#include <future>
#include <stdexcept>

#include "config/dfs_enablement_config.h"
#include "config/distributed_storage_config.h"
#include "ha/ha_types.h"
#include "ha/standby_metadata_store.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "storage/distributed/object_replica_io.h"

namespace mooncake {
namespace {
uint64_t ObjectNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}
// 保留旧记录中的租约上限与当前配置两者较大值，防止换主后缩短已给出的读保护。
uint64_t ObjectLeaseTtl(const ObjectUploadRecord& record, uint64_t current) {
    return std::max(current, record.read_lease_ttl_ms.value_or(0));
}
// 先转换状态，再把最早可删时间推进到租约窗口之后。若记录本来就有
// 更晚的限制，就继续采用那个时间。
void RetireObject(ObjectUploadRecord& record, uint64_t ttl, uint64_t now) {
    record.phase = ObjectUploadPhase::RETIRED;
    record.not_before_ms =
        std::max(record.not_before_ms, now + ObjectLeaseTtl(record, ttl));
}
std::string EncodeObjectMutation(const ObjectReplicaMutation& mutation) {
    auto bytes = struct_pack::serialize(mutation);
    return {bytes.begin(), bytes.end()};
}
struct ObjectCompletion {
    std::promise<ErrorCode> promise;
    std::atomic<bool> completed{false};
    void Finish(ErrorCode error) {
        if (!completed.exchange(true)) promise.set_value(error);
    }
};
}  // namespace

// 同步对象副本把上传授权和完成状态都交给带任期保护的 HA 日志。
// 例如仅配好 MinIO 但未启用有序 OpLog，Master 会在启动时拒绝启用。
std::shared_ptr<ObjectStorageAdapter>
MasterService::PrepareObjectStorageAdapter(const MasterServiceConfig& config) {
    // enable_ha 和 enable_oplog 都须为 true。ha_backend_type 接受 etcd/redis。
    // cluster_id 必须非空，用于生成集群的对象命名空间。
    // DFS 开关 MOONCAKE_ENABLE_DFS（旧别名 MOONCAKE_DFS_ENABLED）须为关闭状态。
    // MOONCAKE_DFS_FS_ADAPTER（旧别名 MOONCAKE_DISTRIBUTED_FS_TYPE）
    // 不能设为 kvcs-lowlevel，旧共享文件的 root_fs_dir 须为空。
    if (!config.object_storage.Validate() || !config.enable_ha ||
        !config.enable_oplog || config.cluster_id.empty() ||
        !ha::HaBackendSupportsOpLog(config.ha_backend_type) ||
        DfsEnablementConfig::FromEnvironment().enabled ||
        DistributedStorageConfig::FromEnvironment().UsesKvcs() ||
        !config.root_fs_dir.empty()) {
        throw std::invalid_argument(
            "Object replicas require a valid target including an explicit "
            "object_storage_region, a nonempty cluster_id, and fenced HA "
            "ordered-log recovery with DFS "
            "and legacy shared-file replicas disabled");
    }
    auto adapter = CreateObjectReplicaAdapter(config.object_storage);
    if (!adapter)
        throw std::runtime_error("Cannot initialize object replica adapter: " +
                                 toString(adapter.error()));
    return *adapter;
}

void MasterService::InitObjectStorage(const MasterServiceConfig& config) {
    object_storage_config_ = config.object_storage;
    if (!object_storage_config_.enabled) return;
    if (!ordered_oplog_writer_ || view_version_ == 0)
        throw std::invalid_argument("Object replicas require a fenced writer");
    object_storage_adapter_ = PrepareObjectStorageAdapter(config);
    object_uploads_ = std::make_unique<StandbyMetadataStore>();
}

tl::expected<ObjectStorageConfig, ErrorCode>
MasterService::GetObjectStorageConfig() {
    return object_storage_config_;
}

// 超时只意味着本次等待未得到结果。异步通知由共享状态持有，
// 即使等待者已经退出，回调也能安全收尾。
tl::expected<void, ErrorCode> MasterService::WaitObjectDurable(
    uint64_t sequence, uint64_t timeout_ms) {
    auto done = std::make_shared<std::promise<ErrorCode>>();
    auto result = done->get_future();
    [[maybe_unused]] auto waiter =
        ordered_oplog_writer_->AwaitDurable(sequence).thenValue(
            [done](ErrorCode error) { done->set_value(error); });
    if (timeout_ms && result.wait_for(std::chrono::milliseconds(timeout_ms)) !=
                          std::future_status::ready) {
        LOG(ERROR) << "Timed out waiting for durable object repair, sequence="
                   << sequence;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto error = result.get();
    if (error != ErrorCode::OK) return tl::make_unexpected(error);
    return {};
}

// 调用方持有逻辑键锁。这把对象锁串联所有键的记录准备和日志排序。
// 持有期间不会发起网络 I/O，也不会等待持久化。
// 这里将常规 KV 序号和对象记录放进同一条有序变更。对象锁保护所有键
// 共用的索引，持锁期间只准备日志，不进行远端 I/O。
tl::expected<OrderedOpLogWriter::PendingHandle, ErrorCode>
MasterService::CommitObjectAware(OrderedOpLogWriter::Reservation&& reservation,
                                 OpLogEntry entry,
                                 DurableFinalizeCallback callback,
                                 uint64_t* object_sequence) {
    if (!object_uploads_ ||
        (entry.op_type != OpType::OBJECT_STORAGE_MUTATION &&
         entry.op_type != OpType::REMOVE && entry.op_type != OpType::PUT_END &&
         entry.op_type != OpType::PUT_REVOKE)) {
        return ordered_oplog_writer_->Commit(
            std::move(reservation), std::move(entry), std::move(callback));
    }
    std::lock_guard lock(object_storage_mutex_);
    // 从活跃索引拿到同一键的对象历史。即使内存中的 Upsert 暂时隐藏旧值，
    // 仍可根据这份记录判断旧物理对象是否能退役。
    auto previous = object_uploads_->ActiveObjectUploadsForKey(
        entry.tenant_id, entry.object_key);
    if (previous.empty()) {
        auto retired = object_uploads_->FirstObjectUploadForKey(
            entry.tenant_id, entry.object_key);
        if (retired) previous.push_back(*retired);
    }
    ObjectReplicaMutation mutation;
    if (entry.op_type == OpType::OBJECT_STORAGE_MUTATION) {
        if (struct_pack::deserialize_to(mutation, entry.payload) !=
            struct_pack::errc::ok)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        std::unordered_set<std::string> included;
        for (const auto& record : previous)
            included.insert(record.object.object_key);
        auto include = [&](const std::string& name) {
            if (included.insert(name).second) {
                auto old = object_uploads_->FindObjectUpload(name);
                if (old) previous.push_back(*old);
            }
        };
        for (const auto& record : mutation.records)
            include(record.object.object_key);
        for (const auto& name : mutation.forget) include(name);
        if (mutation.expired_forget)
            for (const auto& name : *mutation.expired_forget) include(name);
        if (mutation.orphan_deletes)
            for (const auto& name : *mutation.orphan_deletes)
                if (!name.starts_with(ObjectStorageGcPrefix(cluster_id_)) ||
                    object_uploads_->FindObjectUpload(name))
                    return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    } else {
        if (previous.empty())
            return ordered_oplog_writer_->Commit(
                std::move(reservation), std::move(entry), std::move(callback));
        mutation.target = object_storage_config_.target;
        mutation.remove_value = entry.op_type == OpType::REMOVE ||
                                entry.op_type == OpType::PUT_REVOKE;
        std::unordered_set<std::string> retained;
        if (!mutation.remove_value) {
            MetadataPayload payload;
            if (struct_pack::deserialize_to(payload, entry.payload) !=
                struct_pack::errc::ok)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            mutation.metadata_payload = entry.payload;
            for (const auto& replica : payload.replicas)
                if (replica.is_object_storage_replica())
                    retained.insert(
                        replica.get_object_storage_descriptor().object_key);
        }
        for (auto record : previous) {
            if (!retained.contains(record.object.object_key) &&
                record.phase != ObjectUploadPhase::RETIRED) {
                RetireObject(record, default_kv_lease_ttl_, ObjectNowMs());
            }
            mutation.records.push_back(std::move(record));
        }
        entry.op_type = OpType::OBJECT_STORAGE_MUTATION;
        entry.payload = EncodeObjectMutation(mutation);
    }
    // 对带 KV 变化的记录计算仍被引用的物理名。比如新值只保留 obj-B，
    // 同一键此前使用的 obj-A 才会进入退役候选。
    if (!mutation.metadata_payload.empty() || mutation.remove_value) {
        MetadataPayload metadata;
        std::unordered_set<std::string> retained, changed;
        if (!mutation.metadata_payload.empty()) {
            if (struct_pack::deserialize_to(metadata,
                                            mutation.metadata_payload) !=
                struct_pack::errc::ok)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            for (const auto& replica : metadata.replicas)
                if (replica.is_object_storage_replica())
                    retained.insert(
                        replica.get_object_storage_descriptor().object_key);
        }
        for (const auto& record : mutation.records)
            changed.insert(record.object.object_key);
        for (auto record : previous) {
            if (changed.contains(record.object.object_key)) continue;
            if (!retained.contains(record.object.object_key) &&
                record.phase != ObjectUploadPhase::RETIRED) {
                RetireObject(record, default_kv_lease_ttl_, ObjectNowMs());
            }
            mutation.records.push_back(std::move(record));
        }
        entry.payload = EncodeObjectMutation(mutation);
    }
    auto forget = mutation.forget;
    if (mutation.expired_forget)
        forget.insert(forget.end(), mutation.expired_forget->begin(),
                      mutation.expired_forget->end());
    size_t new_records = 0;
    for (const auto& record : mutation.records)
        if (!object_uploads_->FindObjectUpload(record.object.object_key))
            ++new_records;
    const auto pending_writes =
        object_pending_deadlines_.size() - object_gc_records_.size();
    // 仅新增登记受这两个阈值限制。默认 pending 为 10,000 条，GC 为 100,000 条。
    // 当前结束、撤销与清理可以继续推进，从而释放额度。
    if (new_records &&
        (object_gc_records_.size() >= object_storage_config_.max_gc_records ||
         pending_writes >= object_storage_config_.max_pending_records ||
         new_records >
             object_storage_config_.max_pending_records - pending_writes))
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    // 应用候选变更前记住状态转换的边界。
    // 重复通知不能推迟既有的清理或重新检查期限。
    std::unordered_map<std::string, ObjectUploadRecord> old_records;
    for (const auto& record : mutation.records) {
        auto old = object_uploads_->FindObjectUpload(record.object.object_key);
        if (old) old_records.emplace(record.object.object_key, std::move(*old));
    }
    // 在日志入队前完成校验，这一步不发布候选逻辑元数据。
    // 在临时备库里跑一次与重放相同的校验。失败时整个候选不会进入日志，
    // 也不会在服务端留下部分发布的对象状态。
    StandbyMetadataStore validation;
    if (!validation.RestoreObjectReplicas({mutation.target, previous}) ||
        !validation.ApplyObjectReplicaMutation(entry.tenant_id,
                                               entry.object_key, mutation))
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    auto pending = ordered_oplog_writer_->Commit(std::move(reservation), entry,
                                                 std::move(callback));
    if (!pending) return pending;
    // 在本地按备库回放同样的顺序登记日志，用于判定对象是否仍有引用。
    // 客户端可见性仍由常规 Master 元数据决定。
    // Upsert 暂时隐藏的旧值在这里保有引用，
    // 直到替换或移除日志生效；
    // 清理也须等到那次变更的序号持久化。
    if (!object_uploads_->ApplyObjectReplicaMutation(
            entry.tenant_id, entry.object_key, mutation))
        throw std::logic_error("Validated object record transition failed");
    if (object_sequence) *object_sequence = pending->sequence_id();
    for (const auto& record : mutation.records)
        // 记下对象变更所属的序号。清理 worker 用它确认记录已持久化；
        // PutEnd 的可见状态则等单独的本地发布回调。
        object_upload_sequences_[record.object.object_key] =
            pending->sequence_id();
    const auto logical =
        object_uploads_->GetMetadata(entry.tenant_id, entry.object_key);
    const auto now = BackgroundWorker::Clock::now();
    for (const auto& record : mutation.records) {
        const auto& name = record.object.object_key;
        const bool committed =
            record.phase == ObjectUploadPhase::UPLOADED && logical &&
            std::any_of(
                logical->replicas.begin(), logical->replicas.end(),
                [&](const auto& replica) {
                    return replica.is_object_storage_replica() &&
                           replica.status == ReplicaStatus::COMPLETE &&
                           replica.id == record.replica_id &&
                           replica.get_object_storage_descriptor().object_key ==
                               name;
                });
        if (committed) {
            SetObjectWorkLocked(name, std::nullopt);
            continue;
        }
        const auto old = old_records.find(name);
        // 只在阶段或完成状态发生变化时调整工作期限。重复通知不能把
        // 失败 DELETE 的退避清零，也不能延长既有的读保护。
        const auto work = object_pending_deadlines_.find(name);
        if (work == object_pending_deadlines_.end() ||
            old == old_records.end() || old->second.phase != record.phase ||
            old->second.not_before_ms != record.not_before_ms ||
            old->second.upload_finished != record.upload_finished) {
            if (record.phase != ObjectUploadPhase::RETIRED) {
                SetObjectWorkLocked(
                    name,
                    now + std::chrono::milliseconds(
                              object_storage_config_.cleanup_interval_ms));
                continue;
            }
            // 收到完成通知时保留原有读租约窗口。
            // 恢复退役记录后，先等上一任保存的保护时长过去。
            std::chrono::steady_clock::time_point lease_deadline;
            if (old != old_records.end() &&
                old->second.phase == ObjectUploadPhase::RETIRED) {
                lease_deadline =
                    work != object_pending_deadlines_.end()
                        ? work->second.lease_deadline
                        : object_restore_time_ +
                              std::chrono::milliseconds(
                                  record.read_lease_ttl_ms.value_or(
                                      default_kv_lease_ttl_));
            } else {
                lease_deadline = now + std::chrono::milliseconds(ObjectLeaseTtl(
                                           record, default_kv_lease_ttl_));
            }
            SetObjectWorkLocked(name, lease_deadline, lease_deadline);
        }
    }
    for (const auto& name : forget) {
        object_upload_sequences_.erase(name);
        SetObjectWorkLocked(name, std::nullopt);
    }
    if (!forget.empty() && !object_uploads_->FirstObjectUploadForKey(
                               entry.tenant_id, entry.object_key))
        object_uploads_->Remove(entry.tenant_id, entry.object_key);
    return pending;
}

// 第一道持久化边界从这里开始。把 kv/demo 与 obj-A 的授权一起写进
// 日志，换主后即使没有收到 End，也能按记录追踪这个物理对象。
tl::expected<void, ErrorCode> MasterService::AuthorizeObjectStorage(
    const UUID& writer, const TenantId& tenant, const std::string& key,
    uint64_t size, std::vector<Replica>& replicas) {
    if (!object_uploads_) return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    auto replica =
        std::find_if(replicas.begin(), replicas.end(), [](const auto& replica) {
            return replica.is_object_storage_replica();
        });
    // 同一个逻辑 key 可以覆盖多次。每个新尝试在本集群前缀下分配新的 UUID，
    // 旧读者即使迟到也只会读它手里的旧对象名。
    if (replica == replicas.end()) {
        replicas.emplace_back(
            ObjectStorageDescriptor{ObjectStorageGcPrefix(cluster_id_) +
                                        UuidToString(generate_uuid()),
                                    size, ObjectStorageWriteMode::SYNC,
                                    object_storage_config_.NamespaceId()},
            ReplicaStatus::PROCESSING);
        replica = std::prev(replicas.end());
    }
    const auto& descriptor = replica->get_object_storage_descriptor();
    // 替换写先为新副本保留上传授权，然后才拆开旧值。
    // InsertMetadata 直接接收刚获准的那组副本，
    // 不会再为同一次写入授权第二次 PUT。
    auto existing = object_uploads_->FindObjectUpload(descriptor.object_key);
    if (existing) {
        if (existing->writer != writer ||
            existing->tenant_id != tenant.value() || existing->key != key ||
            existing->replica_id != replica->id() ||
            existing->phase != ObjectUploadPhase::AUTHORIZED)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        return {};
    }
    // 记录包括写入方、副本 ID、物理名和授出读租约所用的时长。新 Master
    // 据此关联对象与逻辑键，也能为已经授出的读租约保留足够时间。
    ObjectUploadRecord record;
    record.target = object_storage_config_.target;
    // default_kv_lease_ttl 默认 10 秒。把这一时长随授权持久化，使接任者
    // 仍能保留上一任可能已经给读者的窗口。
    record.read_lease_ttl_ms = default_kv_lease_ttl_;
    record.tenant_id = tenant.value();
    record.key = key;
    record.writer = writer;
    record.replica_id = replica->id();
    record.object = {descriptor.object_key, size};
    ObjectReplicaMutation mutation;
    mutation.target = record.target;
    mutation.records.push_back(record);
    auto appended = AppendOpLogWithDurableFinalize(
        OpType::OBJECT_STORAGE_MUTATION, record.tenant_id, record.key,
        EncodeObjectMutation(mutation), {});
    if (!appended) return tl::make_unexpected(appended.error());
    return {};
}

// 日志追加成功后还要等待其持久化。只有这个等待通过，PutStart 才把
// 对象描述符返回给客户端，客户端这时才能开始 PUT。
tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
MasterService::AwaitObjectAuthorization(
    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> result) {
    if (!result) return result;
    for (const auto& replica : *result) {
        if (!replica.is_object_storage_replica()) continue;
        uint64_t sequence;
        {
            std::lock_guard lock(object_storage_mutex_);
            const auto& name =
                replica.get_object_storage_descriptor().object_key;
            auto it = object_upload_sequences_.find(name);
            if (it == object_upload_sequences_.end())
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            sequence = it->second;
        }
        // 先从索引中取出序号并释放锁，再等 HA 日志。这样持久化回调可继续
        // 更新对象状态，其他 key 的授权也不需要一直等在同一把锁上。
        auto durable = WaitObjectDurable(sequence);
        if (!durable) return tl::make_unexpected(durable.error());
    }
    return result;
}

auto MasterService::PutStart(const UUID& writer, const std::string& key,
                             const TenantId& tenant, uint64_t size,
                             const ReplicateConfig& config)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    return AwaitObjectAuthorization(
        PutStartImpl(writer, key, tenant, size, config));
}
auto MasterService::UpsertStart(const UUID& writer, const std::string& key,
                                const TenantId& tenant, uint64_t size,
                                const ReplicateConfig& config)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    return AwaitObjectAuthorization(
        UpsertStartImpl(writer, key, tenant, size, config));
}

// 补报只更新指定对象的上传事实。例如 End 响应丢失后补报 COMPLETE，
// 不会通过这条 RPC 重新提交逻辑键或再次发 PUT。
tl::expected<void, ErrorCode> MasterService::FinishObjectStorageUpload(
    const UUID& writer, const std::string& name, ObjectUploadOutcome outcome,
    const TenantId& tenant) {
    if (outcome != ObjectUploadOutcome::COMPLETE &&
        outcome != ObjectUploadOutcome::NOT_WRITTEN &&
        outcome != ObjectUploadOutcome::UNKNOWN)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    // 关闭对象副本的 Master 只有在恢复确认没有遗留上传记录后，
    // 才能开始提供服务。
    if (!object_uploads_) return {};
    auto record = object_uploads_->FindObjectUpload(name);
    // 已经忘记的不可变尝试不会重新开始。即使原完成应答丢失，
    // GC 后对补报返回成功也不表示又授权了一次 PUT。
    if (!record) return {};
    if (record->writer != writer || record->tenant_id != tenant.value())
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    uint64_t sequence;
    {
        std::shared_lock state_lock(master_state_mutex_);
        MetadataAccessorRW accessor(this, {tenant, record->key});
        record = object_uploads_->FindObjectUpload(name);
        if (!record) return {};
        // 退役状态保留，其上传完成标记还可以被迟到的确定结果补齐。
        // 收到较早的 UNKNOWN 无权把已知完成的状态改回未知。
        const auto old_phase = record->phase;
        const auto old_finished = record->upload_finished;
        if (outcome == ObjectUploadOutcome::COMPLETE) {
            if (record->phase != ObjectUploadPhase::RETIRED)
                record->phase = ObjectUploadPhase::UPLOADED;
            record->upload_finished = true;
        } else if (!record->upload_finished) {
            if (record->phase != ObjectUploadPhase::RETIRED) {
                RetireObject(*record, default_kv_lease_ttl_, ObjectNowMs());
            }
            record->upload_finished =
                outcome == ObjectUploadOutcome::NOT_WRITTEN;
        }
        if (record->phase == old_phase &&
            record->upload_finished == old_finished) {
            // 对象记录入队时便写到本地视图，此刻尚未持久化。
            // 发生并发重复通知时仍需等待原来的持久化边界。
            // 同一结果来两次，只复用已有日志序号并等待它。这样调用方得到同样的
            // 持久化保证，而重试不会再占用一个日志条目。
            std::lock_guard lock(object_storage_mutex_);
            auto it = object_upload_sequences_.find(name);
            // 从已持久化快照恢复的存活记录可以没有本地序号。
            sequence = it == object_upload_sequences_.end() ? 0 : it->second;
        } else {
            ObjectReplicaMutation mutation;
            mutation.target = record->target;
            mutation.records.push_back(*record);
            auto appended = AppendOpLogWithDurableFinalize(
                OpType::OBJECT_STORAGE_MUTATION, tenant.value(), record->key,
                EncodeObjectMutation(mutation), {});
            if (!appended) return tl::make_unexpected(appended.error());
            sequence = appended->sequence_id;
        }
    }
    return WaitObjectDurable(sequence);
}

auto MasterService::PutEnd(const UUID& writer, const ObjectMeta& meta,
                           const TenantId& tenant, ReplicaType type)
    -> tl::expected<void, ErrorCode> {
    if (meta.object_storage_target)
        return CommitObjectStorage(writer, meta, tenant, type);
    return PutEndImpl(writer, meta, tenant, type);
}

// 第二道持久化边界从这里开始。End 携带的身份要能匹配当前写入，
// 对象数据已在桶中也还需要经过下面的 KV 提交才对新读者可见。
tl::expected<void, ErrorCode> MasterService::CommitObjectStorage(
    const UUID& writer, const ObjectMeta& meta, const TenantId& tenant,
    ReplicaType type, std::future<ErrorCode>* deferred) {
    TestFailPoint::Wait("object_before_commit_append");
    auto completion = std::make_shared<ObjectCompletion>();
    auto result = completion->promise.get_future();
    uint64_t sequence;
    {
        std::shared_lock lock(master_state_mutex_);
        MetadataAccessorRW accessor(
            this, MakeObjectIdentityForRequest(meta.key, tenant));
        if (!accessor.Exists())
            return tl::make_unexpected(object_uploads_
                                           ? ErrorCode::OBJECT_NOT_FOUND
                                           : ErrorCode::INVALID_WRITE);
        auto& metadata = accessor.Get();
        // 例如 obj-A 的 End 在 obj-B 开始后才到。即使逻辑 key 相同，甚至
        // 副本 ID 碰巧复用，只要写入方、token 或完成类型不匹配就会拒绝。
        if (metadata.client_id != writer ||
            !metadata.object_storage_write_attempt ||
            *metadata.object_storage_write_attempt !=
                *meta.object_storage_target ||
            type != ReplicaType::ALL)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        if (accessor.GetState().object_storage_commit_pending)
            return tl::make_unexpected(ErrorCode::OBJECT_REPLICA_BUSY);
        if (!accessor.InProcessing()) {
            // 即使最初的内存副本已经卸载，或者新主已经关闭对象存储，
            // token 仍能识别此前提交的尝试。
            if (metadata.HasReplica(&Replica::fn_is_completed)) return {};
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        }
        auto* replica =
            metadata.GetReplicaByID(meta.object_storage_target->replica_id);
        if (!object_uploads_ || !replica)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        // 在提交日志持久化前先预留导入准入。
        // 对象上传时导入组可能超时或被中止；
        // 元数据一旦落盘，发布阶段就不能再依赖一次可能失败的准入。
        // 先拿到导入准入，再写提交日志。测试可以分别模拟上传期间导入取消、
        // 或准入后才取消，验证已经持久化的提交仍能完成发布。
        auto tracked =
            weight_manager_.TrackImportWrite(tenant, metadata.group_id);
        if (!tracked) return tl::make_unexpected(tracked.error());
        auto admission = std::make_shared<WeightStoreManager::ImportWriteGuard>(
            std::move(*tracked));
        TestFailPoint::Wait("object_after_import_admission");
        std::optional<ObjectUploadRecord> record;
        if (replica->is_object_storage_replica()) {
            record = object_uploads_->FindObjectUpload(
                replica->get_object_storage_descriptor().object_key);
            if (!record || record->phase == ObjectUploadPhase::RETIRED)
                return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
            record->phase = ObjectUploadPhase::UPLOADED;
            record->upload_finished = true;
        }
        // 为日志构造 COMPLETE 描述符，内存中的副本仍保持 PROCESSING。
        // 混合写的内存份和对象份一起进入最终元数据，让读者看到同一次提交。
        std::vector<Replica::Descriptor> descriptors;
        std::unordered_set<ReplicaID> committed_ids;
        for (const auto& target : metadata.GetAllReplicas()) {
            if (target.has_invalid_mem_handle() ||
                target.has_invalid_nof_handle())
                return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
            if (target.status() != ReplicaStatus::PROCESSING)
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            auto descriptor = target.get_descriptor();
            descriptor.status = ReplicaStatus::COMPLETE;
            committed_ids.insert(target.id());
            descriptors.push_back(std::move(descriptor));
        }
        MetadataPayload payload;
        auto encoded = SerializeMetadataForOpLogFromReplicaDescriptors(
            metadata, descriptors);
        if (struct_pack::deserialize_to(payload, encoded) !=
            struct_pack::errc::ok)
            throw std::logic_error("Cannot decode own metadata");
        payload.object_checksum = meta.object_checksum;
        if (metadata.pending_session_tag &&
            std::any_of(descriptors.begin(), descriptors.end(),
                        [&](const auto& descriptor) {
                            return metadata.pending_session_tag
                                ->eligible_replica_ids.contains(descriptor.id);
                        }))
            payload.session_id = metadata.pending_session_tag->session_id;
        auto bytes = struct_pack::serialize(payload);
        OpType commit_type = OpType::PUT_END;
        std::string commit_payload(bytes.begin(), bytes.end());
        // 把对象记录的 UPLOADED 状态和 KV 元数据放进同一条日志。
        // 如果日志持久化后、发布前宕机，接任者能用同一条记录恢复两部分。
        if (record) {
            ObjectReplicaMutation mutation;
            mutation.target = record->target;
            mutation.records.push_back(*record);
            mutation.metadata_payload = std::move(commit_payload);
            commit_type = OpType::OBJECT_STORAGE_MUTATION;
            commit_payload = EncodeObjectMutation(mutation);
        }
        // 即使旧对象的清理记录已经移除，新内存尝试仍有效。
        // 普通日志路径会在同一次变更中退役剩余历史记录，
        // 新尝试完成不依赖这些旧记录是否还在。
        auto appended = AppendOpLogWithDurableFinalize(
            commit_type, tenant.value(), meta.key, std::move(commit_payload),
            [this, writer, meta, tenant, completion, admission,
             committed_ids = std::move(committed_ids)](const OpLogEntry&) {
                // 回调在日志持久化后发布内存里的可读副本，再完成 End 的应答。
                // 如果此处之前宕机，旧进程没有回复；接任者仍可重放已持久化的结果。
                TestFailPoint::Wait("object_commit_durable_before_publish");
                auto published =
                    PutEndImpl(writer, meta, tenant, ReplicaType::ALL,
                               &committed_ids, admission.get());
                TestFailPoint::Wait("object_commit_after_publish_before_reply");
                completion->Finish(published ? ErrorCode::OK
                                             : published.error());
            });
        if (!appended) return tl::make_unexpected(appended.error());
        accessor.GetState().object_storage_commit_pending = true;
        sequence = appended->sequence_id;
    }
    [[maybe_unused]] auto failure =
        ordered_oplog_writer_->AwaitDurable(sequence).thenValue(
            [completion](ErrorCode error) {
                if (error != ErrorCode::OK) completion->Finish(error);
            });
    if (deferred) {
        *deferred = std::move(result);
        return {};
    }
    auto error = result.get();
    if (error != ErrorCode::OK) return tl::make_unexpected(error);
    return {};
}

tl::expected<void, ErrorCode> MasterService::RevokeObjectStorageWrite(
    const UUID& writer, const std::string& key,
    const ObjectWriteAttempt& attempt, const TenantId& tenant) {
    if (!object_uploads_) return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    auto revoke = [&]() -> tl::expected<std::future<ErrorCode>, ErrorCode> {
        std::shared_lock lock(master_state_mutex_);
        MetadataAccessorRW accessor(this,
                                    MakeObjectIdentityForRequest(key, tenant));
        if (!accessor.IsPublished())
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        auto& metadata = accessor.Get();
        // 撤销也检查完整的尝试身份和当前处理状态。obj-A 的旧 Revoke
        // 不能撤销 obj-B，正在提交的尝试也不能和撤销同时推进。
        if (metadata.client_id != writer ||
            !metadata.GetReplicaByID(attempt.replica_id) ||
            !metadata.object_storage_write_attempt ||
            *metadata.object_storage_write_attempt != attempt ||
            !accessor.InProcessing() ||
            accessor.GetState().object_storage_commit_pending)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        return BeginObjectWriteRevocation(
            accessor,
            std::chrono::system_clock::now() + put_start_release_timeout_sec_);
    }();
    if (!revoke) return tl::make_unexpected(revoke.error());
    auto error = revoke->get();
    if (error != ErrorCode::OK) return tl::make_unexpected(error);
    return {};
}

tl::expected<std::future<ErrorCode>, ErrorCode>
MasterService::BeginObjectWriteRevocation(
    MetadataAccessorRW& accessor,
    std::chrono::system_clock::time_point release_at) {
    auto completion = std::make_shared<ObjectCompletion>();
    auto result = completion->promise.get_future();
    // 撤销由持久化日志驱动。这里把处理中的内存副本延迟释放，
    // 对象端则由退役记录保留清理所需的信息。
    // CommitObjectAware 会退役此逻辑键的每笔活跃上传，
    // 也包括被一笔内存替换暂时隐藏的已提交值。
    auto appended = AppendOpLogWithDurableFinalize(
        OpType::PUT_REVOKE, accessor.GetTenantId().value(), accessor.GetKey(),
        {},
        [this, object = accessor.GetRef(), release_at,
         completion](const OpLogEntry& entry) {
            std::shared_lock lock(master_state_mutex_);
            MetadataAccessorRW current(this, TenantId(entry.tenant_id), object);
            if (current.IsPublished()) {
                auto replicas =
                    current.Get().PopReplicas(&Replica::fn_is_processing);
                if (!replicas.empty()) {
                    std::lock_guard discarded_lock(discarded_replicas_mutex_);
                    discarded_replicas_.emplace_back(std::move(replicas),
                                                     release_at);
                }
                current.Erase();
            }
            completion->Finish(ErrorCode::OK);
        });
    if (!appended) return tl::make_unexpected(appended.error());
    accessor.GetState().object_storage_commit_pending = true;
    [[maybe_unused]] auto failure =
        ordered_oplog_writer_->AwaitDurable(appended->sequence_id)
            .thenValue([completion](ErrorCode error) {
                if (error != ErrorCode::OK) completion->Finish(error);
            });
    return result;
}

// object_storage_mutex_ 同时保护准入计数和两组调度索引。
// 按物理名重设工作时，同时维护到期排序、退役统计和代次。
// 删除旧索引项之后再安装新期限，避免 worker 多次拾取同一个对象。
void MasterService::SetObjectWorkLocked(
    const std::string& name,
    std::optional<BackgroundWorker::Clock::time_point> run_at,
    BackgroundWorker::Clock::time_point lease_deadline) {
    auto existing = object_pending_deadlines_.find(name);
    uint64_t retry_delay = object_storage_config_.cleanup_interval_ms;
    if (existing != object_pending_deadlines_.end()) {
        retry_delay = existing->second.retry_delay_ms;
        if (existing->second.retired)
            object_gc_records_.erase(
                {existing->second.retired_not_before_ms, name});
        object_work_.erase({existing->second.run_at, name});
        object_pending_deadlines_.erase(existing);
    }
    if (run_at) {
        const auto record = object_uploads_->FindObjectUpload(name);
        const bool retired =
            record && record->phase == ObjectUploadPhase::RETIRED;
        const uint64_t not_before = retired ? record->not_before_ms : 0;
        if (retired) object_gc_records_.emplace(not_before, name);
        object_pending_deadlines_.emplace(
            name, ObjectPendingWork{*run_at, ++object_work_generation_,
                                    lease_deadline, retry_delay, not_before,
                                    retired});
        object_work_.emplace(*run_at, name);
    }
    UpdateObjectGcMetricsLocked();
}

void MasterService::UpdateObjectGcMetricsLocked() {
    const auto now = ObjectNowMs();
    const auto oldest =
        object_gc_records_.empty() ? now : object_gc_records_.begin()->first;
    MasterMetricManager::instance().set_object_gc_stats(
        object_pending_deadlines_.size() - object_gc_records_.size(),
        object_gc_records_.size(), now > oldest ? now - oldest : 0);
}

// 接任时从已回放的备库或快照恢复对象登记，接下来把每个可读描述符
// 和登记逐一对齐。例如写入前只留下 AUTHORIZED 的对象会走退役修复。
tl::expected<void, ErrorCode> MasterService::RestoreObjectStorageLocked(
    const StandbyMetadataStore* source, const ObjectReplicaSnapshot* snapshot,
    size_t chunk_size) {
    if (!object_uploads_) {
        // 日志在最后一条删除记录被忘记后仍保留目标身份。
        // 恢复元数据时仍有可读对象引用则不能以关闭对象存储的方式继续。
        if (source ? source->ObjectUploadCount() != 0
                   : !snapshot->records.empty())
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        return {};
    }
    object_uploads_->Clear();
    const auto& target = object_storage_config_.target;
    if (source) {
        if (!object_uploads_->RestoreObjectReplicas(*source, target))
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    } else if ((snapshot->target && *snapshot->target != target) ||
               !object_uploads_->RestoreObjectReplicas(*snapshot)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    bool valid = true;
    VisitNamespaces([&](const TenantId& tenant, metadata::Namespace& ns) {
        for (auto object : ns.objects.ReadCursor()) {
            const auto& metadata = object.metadata();
            for (const auto& replica : metadata.GetAllReplicas()) {
                if (!replica.is_object_storage_replica()) continue;
                const auto& descriptor =
                    replica.get_object_storage_descriptor();
                // 可读副本需要有同租户、同逻辑键和同一次上传的记录。找到同名对象
                // 还不够，大小、状态、写入者、token 和旧租约保护也必须一致。
                auto record =
                    object_uploads_->FindObjectUpload(descriptor.object_key);
                const auto& attempt = metadata.object_storage_write_attempt;
                if (record && !record->read_lease_ttl_ms.has_value()) {
                    LOG(ERROR) << "Cannot restore a live object without its "
                                  "prior read lease TTL";
                    valid = false;
                }
                if (!record || record->tenant_id != tenant.value() ||
                    record->key != object.key() ||
                    record->writer != metadata.client_id ||
                    record->replica_id != replica.id() ||
                    record->object.object_size != descriptor.object_size ||
                    record->phase != ObjectUploadPhase::UPLOADED ||
                    !record->upload_finished || !attempt ||
                    attempt->replica_id != replica.id() ||
                    attempt->token != descriptor.object_key)
                    valid = false;
            }
        }
    });
    if (!valid) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    {
        std::lock_guard lock(object_storage_mutex_);
        object_restore_time_ = std::chrono::steady_clock::now();
        object_upload_sequences_.clear();
        object_pending_deadlines_.clear();
        object_work_.clear();
        object_gc_records_.clear();
        UpdateObjectGcMetricsLocked();
    }
    const auto now = ObjectNowMs();
    uint64_t pending_sequence = 0;
    size_t pending_count = 0;
    std::string after;
    for (;;) {
        auto records = object_uploads_->ObjectUploadChunk(after, chunk_size);
        if (records.empty()) break;
        after = records.back().object.object_key;
        for (auto& record : records) {
            if (pending_count && pending_count >= oplog_batch_max_entries_) {
                auto durable = WaitObjectDurable(
                    pending_sequence, restore_repair_durable_timeout_ms_);
                if (!durable) return durable;
                pending_count = 0;
            }
            MetadataAccessorRW accessor(
                this, {TenantId(record.tenant_id), record.key});
            const auto* replica =
                accessor.Exists()
                    ? accessor.Get().GetReplicaByID(record.replica_id)
                    : nullptr;
            if (replica && replica->is_completed()) {
                if (!replica->is_object_storage_replica() ||
                    record.phase != ObjectUploadPhase::UPLOADED ||
                    replica->get_object_storage_descriptor().object_key !=
                        record.object.object_key ||
                    replica->get_object_storage_descriptor().object_size !=
                        record.object.object_size)
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                // 接任者以新旧 TTL 中较长的一个补上保护窗口。例如上一任可能授出了
                // 30 秒租约，即使新配置只有 10 秒，旧读者仍应有时间完成读取。
                accessor.Get().GrantReadLease(std::chrono::milliseconds(
                    ObjectLeaseTtl(record, default_kv_lease_ttl_)));
                auto encoded = SerializeMetadataForOpLog(accessor.Get());
                MetadataPayload payload;
                if (struct_pack::deserialize_to(payload, encoded) !=
                        struct_pack::errc::ok ||
                    !object_uploads_->PutMetadata(record.tenant_id, record.key,
                                                  payload.ToStandbyMetadata()))
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                if (*record.read_lease_ttl_ms >= default_kv_lease_ttl_)
                    continue;
                // 当前主若要授予更长的租约，先持久化提高后的上限。
                record.read_lease_ttl_ms = default_kv_lease_ttl_;
            } else if (record.phase == ObjectUploadPhase::RETIRED) {
                // 交接数据已经保存了持久化的退役记录。
                // 实际删除前要恢复上一任 Master 的读保护窗口，
                // 让仍持有旧租约的读者有机会完成。
                std::lock_guard lock(object_storage_mutex_);
                const auto deadline =
                    object_restore_time_ +
                    std::chrono::milliseconds(record.read_lease_ttl_ms.value_or(
                        default_kv_lease_ttl_));
                object_upload_sequences_[record.object.object_key] = 0;
                SetObjectWorkLocked(record.object.object_key, deadline,
                                    deadline);
                continue;
            } else {
                // 恢复后如果没有已提交的副本，又没有既成的退役记录，就补写退役。
                // 例如 obj-A 上传后未提交，换主后可回收它，而查询仍不会返回它。
                RetireObject(record, default_kv_lease_ttl_, now);
            }
            ObjectReplicaMutation mutation;
            mutation.target = record.target;
            mutation.records.push_back(record);
            auto appended = AppendOpLogWithDurableFinalize(
                OpType::OBJECT_STORAGE_MUTATION, record.tenant_id, record.key,
                EncodeObjectMutation(mutation), {});
            if (!appended) return tl::make_unexpected(appended.error());
            pending_sequence = appended->sequence_id;
            ++pending_count;
        }
    }
    if (pending_count)
        return WaitObjectDurable(pending_sequence,
                                 restore_repair_durable_timeout_ms_);
    return {};
}
// 对象感知的移除把本地摘除放进持久化回调。这样调用方收到成功后，
// 随后的 Put 不会还遇到前一个待清理的逻辑值。
tl::expected<OpLogEntry, ErrorCode>
MasterService::AppendReplicaRemovalWithCompletion(
    OrderedOpLogWriter::Reservation&& reservation, OpType type,
    const std::string& tenant, const std::string& key,
    const std::string& payload, std::vector<ReplicaID> removed_ids,
    std::vector<std::shared_future<ErrorCode>>& completions) {
    auto completion = std::make_shared<ObjectCompletion>();
    auto future = completion->promise.get_future().share();
    uint64_t object_sequence = 0;
    auto appended = AppendReservedOpLogWithDurableFinalize(
        std::move(reservation), type, tenant, key, payload,
        [this, completion,
         removed_ids = std::move(removed_ids)](const OpLogEntry& entry) {
            FinalizeRemovedReplicasAfterDurable(entry, removed_ids);
            completion->Finish(ErrorCode::OK);
        },
        &object_sequence);
    if (!appended) return appended;
    // 普通 HA 移除维持原有的异步模式。对象相关的移除
    // 已向调用者承诺持久化完成，因此还要等本地摘除回调。
    if (object_sequence) {
        [[maybe_unused]] auto failure =
            ordered_oplog_writer_->AwaitDurable(object_sequence)
                .thenValue([completion](ErrorCode error) {
                    if (error != ErrorCode::OK) completion->Finish(error);
                });
        completions.push_back(std::move(future));
    }
    return appended;
}

// 调用方在锁外等待本地摘除结束。批量和按租户删除可先发出多个变更，
// 再等待各回调的真实结果。
tl::expected<void, ErrorCode> MasterService::WaitReplicaRemovals(
    const std::vector<std::shared_future<ErrorCode>>& completions) {
    auto error = ErrorCode::OK;
    for (const auto& completion : completions) {
        const auto result = completion.get();
        if (error == ErrorCode::OK) error = result;
    }
    if (error != ErrorCode::OK) return tl::make_unexpected(error);
    return {};
}

auto MasterService::RemoveObject(const std::string& key, const TenantId& tenant,
                                 bool force, bool allow_managed)
    -> tl::expected<void, ErrorCode> {
    std::vector<std::shared_future<ErrorCode>> completions;
    auto result =
        RemoveObjectImpl(key, tenant, force, allow_managed, completions);
    if (!result) return result;
    return WaitReplicaRemovals(completions);
}
}  // namespace mooncake
