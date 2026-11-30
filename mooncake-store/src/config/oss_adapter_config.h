#pragma once

#include <string>

#include <ylt/util/tl/expected.hpp>

#include "types.h"
#include "config/object_storage_config.h"

namespace mooncake {

struct OssAdapterConfig {
    std::string endpoint;
    std::string bucket;
    std::string region;
    std::string access_key_id;
    std::string access_key_secret;
    std::string security_token;
    bool path_style = false;
    bool anonymous = false;
    int max_connections = 64;
    int receive_buffer_size = 1024 * 1024;
    int upload_buffer_size = 1024 * 1024;

    // 可传 Master 的对象目标来覆盖连接信息。保留无参入口供原有环境变量部署使用。
    static tl::expected<OssAdapterConfig, ErrorCode> FromEnvironment(
        const ObjectReplicaTarget* target = nullptr);
};

}  // namespace mooncake
