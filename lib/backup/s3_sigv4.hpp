#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace timestar::backup {

// Streaming FIPS 180-4 SHA-256 implementation (zero external crypto dependencies).
class Sha256 {
public:
    static constexpr size_t kDigestSize = 32;
    static constexpr const char* kEmptyHex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    Sha256();

    void reset();
    void update(const void* data, size_t len);
    void update(std::string_view sv) { update(sv.data(), sv.size()); }

    std::array<uint8_t, kDigestSize> finalBytes();
    std::string finalHex();

    static std::array<uint8_t, kDigestSize> hashBytes(std::string_view data);
    static std::string hashHex(std::string_view data);
    static std::string hexEncode(const uint8_t* bytes, size_t len);

private:
    void compressBlock(const uint8_t block[64]);

    std::array<uint32_t, 8> state_{};
    uint64_t totalBytes_ = 0;
    std::array<uint8_t, 64> buf_{};
    size_t bufLen_ = 0;
};

// RFC 2104 HMAC-SHA256.
std::array<uint8_t, Sha256::kDigestSize> hmacSha256(std::string_view key, std::string_view data);

// RFC 3986 URI encoding used by AWS SigV4.
// Unreserved characters (A-Z, a-z, 0-9, '-', '_', '.', '~') are never encoded.
// When encodeSlash is false, '/' is left unencoded (for canonical URI paths).
std::string uriEncode(std::string_view input, bool encodeSlash = true);

// Build AWS SigV4 canonical query string (sorted by encoded key, then encoded value).
// Empty values are serialized as "key=" per AWS SigV4 specification.
std::string canonicalQueryString(const std::vector<std::pair<std::string, std::string>>& params);

// Format UTC timestamp as ISO-8601 basic format "YYYYMMDDTHHMMSSZ".
std::string formatAmzDate(std::time_t utcTime);

struct SigV4SignedHeaders {
    std::string amzDate;
    std::string payloadHash;
    std::string authorization;
    std::string securityToken;  // Non-empty only when STS session token is supplied
};

// Compute AWS Signature Version 4 headers for an S3 HTTP request.
//
// Parameters:
//   method           - HTTP verb ("GET", "PUT", "HEAD", "POST", "DELETE")
//   canonicalUri     - URI-encoded path beginning with '/' (slashes unencoded)
//   canonicalQuery   - Output of canonicalQueryString() (may be empty)
//   hostHeader       - Exact value of the HTTP Host header (including non-default port)
//   payloadSha256Hex - Lowercase hex SHA-256 of request body (or Sha256::kEmptyHex / "UNSIGNED-PAYLOAD")
//   region           - AWS region (e.g. "us-east-1")
//   accessKeyId      - AWS access key ID (if empty, returns unsigned headers with empty authorization)
//   secretAccessKey  - AWS secret access key
//   sessionToken     - Optional STS temporary security token
//   amzDateOverride  - Optional fixed "YYYYMMDDTHHMMSSZ" timestamp for deterministic unit tests
SigV4SignedHeaders signS3Request(std::string_view method, std::string_view canonicalUri,
                                 std::string_view canonicalQuery, std::string_view hostHeader,
                                 std::string_view payloadSha256Hex, std::string_view region,
                                 std::string_view accessKeyId, std::string_view secretAccessKey,
                                 std::string_view sessionToken = {}, std::string_view amzDateOverride = {});

}  // namespace timestar::backup
