#pragma once

#include "aws_credentials.hpp"
#include "timestar_config.hpp"

#include <cstdint>
#include <memory>
#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/http/client.hh>
#include <seastar/http/reply.hh>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace timestar::backup {

struct S3EndpointInfo {
    bool useTls = true;
    std::string host;
    uint16_t port = 443;
    std::string hostHeader;  // Host[:port] for HTTP Host header and SigV4
    std::string basePath;    // Optional endpoint base path (no trailing slash)
    bool usePathStyle = false;
};

// Resolve scheme, host, port, and path-style mode from BackupS3Config.
// Throws std::invalid_argument on empty bucket or malformed endpoint URL.
S3EndpointInfo resolveS3Endpoint(const BackupS3Config& cfg);

// Native async Seastar S3 client (HTTP/1.1 + GnuTLS TLS + AWS SigV4).
// Single-shard object: construct, use, and close() on the same Seastar shard.
class S3Client {
public:
    static constexpr uint32_t kDefaultRequestTimeoutSec = 60;
    static constexpr uint32_t kDefaultStreamTimeoutSec = 300;

    explicit S3Client(BackupS3Config cfg, seastar::abort_source* externalAbort = nullptr,
                      uint32_t requestTimeoutSec = kDefaultRequestTimeoutSec,
                      uint32_t streamTimeoutSec = kDefaultStreamTimeoutSec,
                      std::shared_ptr<AwsCredentialsProvider> credsProvider = nullptr);
    ~S3Client();

    S3Client(const S3Client&) = delete;
    S3Client& operator=(const S3Client&) = delete;

    // Must be called before issuing requests (initializes TLS credentials and HTTP pool).
    seastar::future<> init();

    // Must be called before destruction to close pooled sockets cleanly.
    seastar::future<> close();

    const BackupS3Config& config() const noexcept { return cfg_; }
    const S3EndpointInfo& endpoint() const noexcept { return endpoint_; }

    // Check object existence via HEAD. Returns true on 200, false on 404, throws on other errors.
    seastar::future<bool> headObject(const std::string& key);

    // Upload an in-memory buffer with exact SHA-256 verification.
    seastar::future<> putBytes(const std::string& key, std::string_view data,
                               const std::string& contentType = "application/octet-stream");

    // Stream a local file via Seastar DMA I/O. Automatically uses single-shot PUT for
    // files <= multipart_threshold_bytes and S3 Multipart Upload for larger files.
    // If fileSha256Hex is non-empty and single-shot PUT is used, avoids re-hashing.
    seastar::future<> putFile(const std::string& key, const std::string& localPath, uint64_t fileSize,
                              const std::string& fileSha256Hex = {},
                              const std::string& contentType = "application/octet-stream");

    // Download an object into memory. Throws on non-200 status.
    seastar::future<std::string> getBytes(const std::string& key);

    // Stream an object directly to destPath via Seastar DMA I/O while computing SHA-256.
    // If expectedSha256Hex is non-empty, verifies digest before returning and removes destPath on mismatch.
    // Returns the verified lowercase hex SHA-256 of the downloaded file.
    seastar::future<std::string> getFile(const std::string& key, const std::string& destPath,
                                         const std::string& expectedSha256Hex = {});

    // List all object keys matching prefix using ListObjectsV2 pagination.
    seastar::future<std::vector<std::string>> listKeys(const std::string& prefix);

    // Delete an object (treats 200, 204, and 404 as success).
    seastar::future<> deleteObject(const std::string& key);

    // Build an S3 object key under cfg.prefix (normalizing leading/trailing slashes).
    std::string prefixedKey(std::string_view relKey) const;

    // XML helper exposed for unit testing.
    static std::string xmlUnescape(std::string_view in);
    static std::string extractXmlTag(std::string_view xml, std::string_view tag);
    static std::vector<std::string> extractAllXmlTags(std::string_view xml, std::string_view tag);

private:
    struct RawResponse {
        seastar::http::reply::status_type status = seastar::http::reply::status_type::internal_server_error;
        std::string etag;
        std::string body;
    };

    std::string buildCanonicalUri(std::string_view key) const;
    seastar::http::request buildSignedRequest(std::string_view method, std::string_view key,
                                              const std::vector<std::pair<std::string, std::string>>& queryParams,
                                              std::string_view payloadSha256Hex, const AwsCredentials& creds) const;

    seastar::future<RawResponse> executeWithRetry(std::string_view opName, std::string_view method,
                                                  std::string_view key,
                                                  const std::vector<std::pair<std::string, std::string>>& queryParams,
                                                  std::string_view payloadSha256Hex, std::string_view bodyBytes,
                                                  const std::string& contentType);

    seastar::future<> putFileSingle(const std::string& key, const std::string& localPath, uint64_t fileSize,
                                    const std::string& fileSha256Hex, const std::string& contentType);
    seastar::future<> putFileMultipart(const std::string& key, const std::string& localPath, uint64_t fileSize,
                                       const std::string& contentType);

    static bool isRetryableStatus(seastar::http::reply::status_type status) noexcept;
    static bool isExpiredTokenResponse(std::string_view method, seastar::http::reply::status_type status,
                                       std::string_view body) noexcept;
    bool isAborted() const noexcept;
    seastar::future<> retryBackoff(uint32_t attempt) const;

    BackupS3Config cfg_;
    S3EndpointInfo endpoint_;
    seastar::abort_source* externalAbort_ = nullptr;
    uint32_t requestTimeoutSec_ = kDefaultRequestTimeoutSec;
    uint32_t streamTimeoutSec_ = kDefaultStreamTimeoutSec;
    std::shared_ptr<AwsCredentialsProvider> credsProvider_;
    std::unique_ptr<seastar::http::client> httpClient_;
    bool closed_ = false;
};

}  // namespace timestar::backup
