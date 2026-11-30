#include "oss_adapter_config.h"

#include <algorithm>
#include <boost/algorithm/string.hpp>
#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"

namespace mooncake {
namespace {

std::string ReadPrimaryOrAlias(const EnvironmentVariable<std::string>& primary,
                               const EnvironmentVariable<std::string>& alias) {
    const auto alias_value = Environ::Read(alias);
    return Environ::Read(primary).value_or(alias_value.value_or(""));
}

}  // namespace

tl::expected<OssAdapterConfig, ErrorCode> OssAdapterConfig::FromEnvironment(
    const ObjectReplicaTarget* target) {
    using Variables = OssAdapterEnvironmentVariables;
    OssAdapterConfig config;

    // 通用适配器分别读取 MOONCAKE_OSS_ENDPOINT、MOONCAKE_OSS_BUCKET、
    // MOONCAKE_OSS_REGION；未设置时按字段使用对应的 OSS_* 别名。
    config.endpoint = ReadPrimaryOrAlias(Variables::MOONCAKE_OSS_ENDPOINT,
                                         Variables::OSS_ENDPOINT);
    config.bucket = ReadPrimaryOrAlias(Variables::MOONCAKE_OSS_BUCKET,
                                       Variables::OSS_BUCKET);
    config.region = ReadPrimaryOrAlias(Variables::MOONCAKE_OSS_REGION,
                                       Variables::OSS_REGION);
    // MOONCAKE_OSS_ACCESS_KEY_ID 是签名的访问 ID，缺省时读 OSS_ACCESS_KEY_ID。
    config.access_key_id = ReadPrimaryOrAlias(
        Variables::MOONCAKE_OSS_ACCESS_KEY_ID, Variables::OSS_ACCESS_KEY_ID);
    // MOONCAKE_OSS_ACCESS_KEY_SECRET 是对应密钥，缺省时读 OSS_ACCESS_KEY_SECRET。
    config.access_key_secret =
        ReadPrimaryOrAlias(Variables::MOONCAKE_OSS_ACCESS_KEY_SECRET,
                           Variables::OSS_ACCESS_KEY_SECRET);
    // MOONCAKE_OSS_SECURITY_TOKEN 用于临时凭据，缺省时读 OSS_SESSION_TOKEN。
    config.security_token = ReadPrimaryOrAlias(
        Variables::MOONCAKE_OSS_SECURITY_TOKEN, Variables::OSS_SESSION_TOKEN);
    boost::algorithm::trim(config.security_token);
    // MOONCAKE_OSS_PATH_STYLE 默认 false；同步副本使用 Master 下发的地址格式。
    config.path_style =
        Environ::ReadOr(Variables::MOONCAKE_OSS_PATH_STYLE, false);
    // MOONCAKE_OSS_ANONYMOUS 默认 false。为 true 时适配器允许无签名请求。
    config.anonymous =
        Environ::ReadOr(Variables::MOONCAKE_OSS_ANONYMOUS, false);
    // MOONCAKE_OSS_MAX_CONNECTIONS 默认 64，最少 1。控制每个适配器的连接数。
    config.max_connections =
        std::max(1, Environ::ReadOr(Variables::MOONCAKE_OSS_MAX_CONNECTIONS,
                                    config.max_connections));
    // MOONCAKE_OSS_RECEIVE_BUFFER_SIZE 默认 1 MiB，范围 16 KiB 到 10 MiB，单位为字节。
    config.receive_buffer_size =
        std::clamp(Environ::ReadOr(Variables::MOONCAKE_OSS_RECEIVE_BUFFER_SIZE,
                                   config.receive_buffer_size),
                   16 * 1024, 10 * 1024 * 1024);
    // MOONCAKE_OSS_UPLOAD_BUFFER_SIZE 默认 1 MiB，范围 16 KiB 到 2 MiB，单位为字节。
    config.upload_buffer_size =
        std::clamp(Environ::ReadOr(Variables::MOONCAKE_OSS_UPLOAD_BUFFER_SIZE,
                                   config.upload_buffer_size),
                   16 * 1024, 2 * 1024 * 1024);

    // 同步副本使用 Master 的地址、桶、区域和路径式设置；凭据仍逐项从本进程读取。
    if (target) {
        config.endpoint = target->endpoint;
        config.bucket = target->bucket;
        config.region = target->region;
        config.path_style = target->path_style;
    }

    while (!config.endpoint.empty() && config.endpoint.back() == '/') {
        config.endpoint.pop_back();
    }

    if (config.endpoint.empty() || config.bucket.empty() ||
        config.region.empty()) {
        LOG(ERROR) << "OSS requires MOONCAKE_OSS_ENDPOINT, "
                      "MOONCAKE_OSS_BUCKET and MOONCAKE_OSS_REGION";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!config.anonymous &&
        (config.access_key_id.empty() || config.access_key_secret.empty())) {
        LOG(ERROR)
            << "OSS credentials are missing; set MOONCAKE_OSS_ACCESS_KEY_ID "
               "and MOONCAKE_OSS_ACCESS_KEY_SECRET";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    return config;
}

}  // namespace mooncake
