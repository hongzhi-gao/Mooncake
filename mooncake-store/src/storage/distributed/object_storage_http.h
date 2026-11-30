#pragma once

#include <curl/curl.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "object_storage_xml.h"

namespace mooncake::object_storage_http {

// 只发一次请求且禁止重定向。服务端可能先写完，再丢失应答或返回错误。
// 若失败发生在请求发送前，或者已经收到明确的 HTTP 拒绝，
// 则能排除这一次写入。
// 这里判断的是「这次请求能否留下对象」。例如明确的 403 表示服务端拒绝，
// 而客户端等响应超时，服务端仍可能已写完数据，后续必须按可能存在处理。
inline bool PutMayExist(CURLcode result, long status, std::string_view body) {
    // 即使读取错误体失败，已经收到的明确拒绝状态仍有效。
    switch (status) {
        case 301:  // 请求的服务地址不正确，未跟随重定向
        case 307:
        case 308:
        case 401:  // 身份验证失败
        case 403:  // 没有访问权限
        case 404:  // 目标桶或路径不存在
        case 405:  // 服务端不允许此方法
        case 411:  // 必须提供内容长度
        case 412:  // 写入前置条件未满足
        case 413:  // 请求体过大
        case 414:  // 请求地址过长
        case 415:  // 不支持此内容类型
        case 417:  // 无法满足请求头中的预期条件
            return false;
        case 400:
        case 409: {
            // 400 也可能携带 RequestTimeout。
            // 只有读到完整且能明确请求被拒的服务端错误，才排除写入。
            // 400/409 需要结合完整的服务端错误码。例如 BadDigest 表示内容被拒绝，
            // 而 RequestTimeout 或不完整的错误体不足以排除写入。
            if (result != CURLE_OK) return true;
            const auto code = object_storage_xml::ParseErrorCode(body);
            if (status == 409) {
                return code != "FileAlreadyExists" && code != "FileImmutable" &&
                       code != "ConditionalRequestConflict";
            }
            static constexpr auto rejected = std::to_array<std::string_view>({
                "AuthorizationHeaderMalformed",
                "BadDigest",
                "EntityTooLarge",
                "ExpiredToken",
                "IncorrectEndpoint",
                "InvalidAccessKeyId",
                "InvalidArgument",
                "InvalidBucketName",
                "InvalidDigest",
                "InvalidEncryptionAlgorithmError",
                "InvalidObjectName",
                "InvalidRequest",
                "InvalidSecurityToken",
                "InvalidToken",
                "KeyTooLongError",
                "SecurityTokenExpired",
                "SignatureDoesNotMatch",
                "TokenRefreshRequired",
                "XAmzContentSHA256Mismatch",
            });
            return std::ranges::find(rejected, code) == rejected.end();
        }
    }
    // DNS 解析、建连或证书校验失败发生在发送请求正文之前。其他不确定的
    // 传输错误继续报告「可能存在」，让上层保留对象记录供回收。
    return result != CURLE_COULDNT_RESOLVE_PROXY &&
           result != CURLE_COULDNT_RESOLVE_HOST &&
           result != CURLE_COULDNT_CONNECT &&
           result != CURLE_PEER_FAILED_VERIFICATION;
}

struct ContentRange {
    uint64_t first;
    uint64_t last;
    std::optional<uint64_t> total;
};

inline std::optional<uint64_t> ParseRangeNumber(std::string_view value) {
    if (value.empty()) {
        return std::nullopt;
    }
    uint64_t number = 0;
    const auto result =
        std::from_chars(value.data(), value.data() + value.size(), number);
    if (result.ec != std::errc{} || result.ptr != value.data() + value.size()) {
        return std::nullopt;
    }
    return number;
}

inline std::optional<ContentRange> ParseContentRange(std::string_view value) {
    constexpr std::string_view kPrefix = "bytes ";
    if (!value.starts_with(kPrefix)) {
        return std::nullopt;
    }
    value.remove_prefix(kPrefix.size());
    const auto dash = value.find('-');
    if (dash == std::string_view::npos) {
        return std::nullopt;
    }
    const auto first = ParseRangeNumber(value.substr(0, dash));
    if (!first) {
        return std::nullopt;
    }
    value.remove_prefix(dash + 1);
    const auto slash = value.find('/');
    if (slash == std::string_view::npos) {
        return std::nullopt;
    }
    const auto last = ParseRangeNumber(value.substr(0, slash));
    if (!last) {
        return std::nullopt;
    }
    if (*last < *first) {
        return std::nullopt;
    }
    value.remove_prefix(slash + 1);
    if (value == "*") {
        return ContentRange{*first, *last, std::nullopt};
    }
    const auto total = ParseRangeNumber(value);
    if (!total) {
        return std::nullopt;
    }
    if (*total <= *last) {
        return std::nullopt;
    }
    return ContentRange{*first, *last, total};
}

// Validate a single HTTP byte range, including its declared total if known.
inline bool MatchesContentRange(
    const std::map<std::string, std::string>& headers, uint64_t first,
    size_t length) {
    const auto it = headers.find("content-range");
    if (it == headers.end()) {
        return false;
    }
    if (length == 0) {
        return false;
    }
    const auto range = ParseContentRange(it->second);
    if (!range) {
        return false;
    }
    return range->first == first && range->last - range->first == length - 1;
}

}  // namespace mooncake::object_storage_http
