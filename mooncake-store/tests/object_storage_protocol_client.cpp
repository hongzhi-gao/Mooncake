// object_storage_e2e.py 用它交互控制单条 RPC。
// 真实 Master 被杀掉并重启时，驱动仍保留同一个写入者 UUID 及旧 token。
#include <iostream>
#include <optional>
#include <string>
#include <vector>

#include <glog/logging.h>

#include "master_client.h"

// 测试脚本可分别发送 start、uploaded、end 和 revoke，精确控制 RPC
// 顺序。例如只发 start 后停掉 Master，能单独检验已授权但未提交的恢复。
int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    mooncake::MasterClient client(mooncake::generate_uuid());
    std::optional<mooncake::ObjectWriteAttempt> old, current;
    uint64_t generation = 0;
    std::string command, argument;
    std::optional<mooncake::WeightRevisionMetadata> importing;
    const std::string key = "reused-attempt";
    while (std::cin >> command) {
        mooncake::ErrorCode error = mooncake::ErrorCode::OK;
        if (command == "connect") {
            std::cin >> argument;
            error = client.Connect(argument);
            if (error == mooncake::ErrorCode::OK) {
                auto mounted = client.ReMountSegment({});
                if (!mounted) error = mounted.error();
            }
        } else if (command == "begin_import") {
            ++generation;
            std::vector<mooncake::WeightAffinityMappingEntry> layout{
                {generation == 1 ? "import-aborted" : "import-admitted", 4096,
                 "unit3-affinity"}};
            auto result = client.BeginWeightImport(
                {.identity = {"default", "unit3", "weights", "revision1",
                              generation},
                 .payload_group_id = {},
                 .expected_payload_count = 1,
                 .expected_logical_bytes = 4096,
                 .policy =
                     mooncake::WeightStoragePolicy{
                         .preferred_residency =
                             mooncake::WeightResidencyState::HOT,
                         .migration_mode =
                             mooncake::WeightMigrationMode::MANUAL},
                 .affinity_summary =
                     {1, mooncake::ComputeWeightAffinityMappingSha256(layout)},
                 .payload_layout = layout});
            if (!result)
                error = result.error();
            else if (!*result) {
                std::cerr << "BeginWeightImport rejected: "
                          << static_cast<int>(result->error()) << std::endl;
                return 4;
            } else
                importing = **result;
        } else if (command == "abort_import" && importing) {
            auto result = client.AbortWeightImport(
                {importing->identity, importing->metadata_generation});
            if (!result)
                error = result.error();
            else if (!*result)
                return 5;
        } else if ((command == "start" || command == "start_memory" ||
                    command == "start_object")) {
            mooncake::ReplicateConfig config;
            config.replica_num = command == "start_object" ? 0 : 1;
            config.os_replica_num = command == "start_memory" ? 0 : 1;
            // 读取 Start 返回的对象描述符或内存替换身份。这个驱动只推进协议，
            // 需要真正写入对象时由外部测试脚本向 MinIO 发送数据。
            auto result = client.PutStart(key, {4096}, config);
            if (!result)
                error = result.error();
            else {
                for (const auto& replica : *result) {
                    if (replica.is_object_storage_replica())
                        current = mooncake::ObjectWriteAttempt{
                            replica.id,
                            replica.get_object_storage_descriptor().object_key};
                    else if (replica.object_write_attempt.has_value())
                        current = replica.object_write_attempt.value();
                }
                // 保住第一次授权作为 old，后续 start 只更新 current。例如重连后发
                // old_end，测试能验证 Master 拒绝旧 token，同时仍接受当前尝试的操作。
                if (!current) return 2;
                if (!old) old = current;
            }
        } else if ((command == "not_started" || command == "uploaded") &&
                   current) {
            // 把对象上传完成与 End 拆成两条 RPC。比如先发 uploaded 再暂停，
            // 能单独验证对象已在桶里、逻辑键尚未提交时的行为。
            auto result = client.FinishObjectStorageUpload(
                current->token,
                command == "uploaded"
                    ? mooncake::ObjectUploadOutcome::COMPLETE
                    : mooncake::ObjectUploadOutcome::NOT_STARTED);
            if (!result) error = result.error();
        } else if (command == "revoke" && current) {
            auto result = client.RevokeObjectStorageWrite(key, *current);
            if (!result) error = result.error();
        } else if (command == "partial_end" && current) {
            auto result = client.PutEnd({key, std::nullopt, current},
                                        mooncake::ReplicaType::MEMORY);
            if (!result) error = result.error();
        } else if (command == "end" && current) {
            auto result = client.PutEnd({key, std::nullopt, current},
                                        mooncake::ReplicaType::ALL);
            if (!result) error = result.error();
        // 这里故意用第一笔尝试的身份重发过期操作，用来检验新主不会把它套在新值上。
        } else if (command == "old_end" && old) {
            auto result = client.PutEnd({key, std::nullopt, old},
                                        mooncake::ReplicaType::ALL);
            if (!result) error = result.error();
        } else if (command == "old_revoke" && old) {
            auto result = client.RevokeObjectStorageWrite(key, *old);
            if (!result) error = result.error();
        } else if (command == "old_finished" && old) {
            auto result = client.FinishObjectStorageUpload(
                old->token, mooncake::ObjectUploadOutcome::COMPLETE);
            if (!result) error = result.error();
        } else {
            return 3;
        }
        std::cout << static_cast<int>(error);
        if ((command == "start" || command == "start_memory" ||
             command == "start_object") &&
            error == mooncake::ErrorCode::OK)
            std::cout << ' ' << current->replica_id << ' ' << current->token;
        if (command == "begin_import" && importing)
            std::cout << ' ' << importing->manifest.payload_group_id;
        std::cout << std::endl;
    }
    return 0;
}
