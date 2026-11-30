#pragma once

#include <string>

#include <ylt/util/tl/expected.hpp>

#include "types.h"
#include "config/object_storage_config.h"

namespace mooncake {

struct S3AdapterConfig {
    std::string endpoint;
    std::string bucket;
    std::string region = "us-east-1";
    std::string access_key_id;
    std::string access_key_secret;
    std::string security_token;
    bool path_style = false;
    bool anonymous = false;
    int max_connections = 64;
    int receive_buffer_size = 1024 * 1024;
    int upload_buffer_size = 1024 * 1024;

    // 同步副本传入显式目标，原有调用可沿用环境配置。对象地址的来源不同，
    // 访问凭据始终由当前进程加载。
    static tl::expected<S3AdapterConfig, ErrorCode> FromEnvironment(
        const ObjectReplicaTarget* target = nullptr);
};

}  // namespace mooncake
