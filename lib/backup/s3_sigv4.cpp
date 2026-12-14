#include "s3_sigv4.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>

namespace timestar::backup {

namespace {

constexpr std::array<uint32_t, 64> kSha256K = {
    0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U, 0x3956c25bU, 0x59f111f1U, 0x923f82a4U, 0xab1c5ed5U,
    0xd807aa98U, 0x12835b01U, 0x243185beU, 0x550c7dc3U, 0x72be5d74U, 0x80deb1feU, 0x9bdc06a7U, 0xc19bf174U,
    0xe49b69c1U, 0xefbe4786U, 0x0fc19dc6U, 0x240ca1ccU, 0x2de92c6fU, 0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU,
    0x983e5152U, 0xa831c66dU, 0xb00327c8U, 0xbf597fc7U, 0xc6e00bf3U, 0xd5a79147U, 0x06ca6351U, 0x14292967U,
    0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU, 0x53380d13U, 0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U,
    0xa2bfe8a1U, 0xa81a664bU, 0xc24b8b70U, 0xc76c51a3U, 0xd192e819U, 0xd6990624U, 0xf40e3585U, 0x106aa070U,
    0x19a4c116U, 0x1e376c08U, 0x2748774cU, 0x34b0bcb5U, 0x391c0cb3U, 0x4ed8aa4aU, 0x5b9cca4fU, 0x682e6ff3U,
    0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U, 0x90befffaU, 0xa4506cebU, 0xbef9a3f7U, 0xc67178f2U,
};

inline uint32_t rotr(uint32_t x, unsigned n) noexcept {
    return (x >> n) | (x << (32U - n));
}

inline uint32_t loadBE32(const uint8_t* p) noexcept {
    return (static_cast<uint32_t>(p[0]) << 24) | (static_cast<uint32_t>(p[1]) << 16) |
           (static_cast<uint32_t>(p[2]) << 8) | static_cast<uint32_t>(p[3]);
}

inline void storeBE32(uint8_t* p, uint32_t v) noexcept {
    p[0] = static_cast<uint8_t>((v >> 24) & 0xFFU);
    p[1] = static_cast<uint8_t>((v >> 16) & 0xFFU);
    p[2] = static_cast<uint8_t>((v >> 8) & 0xFFU);
    p[3] = static_cast<uint8_t>(v & 0xFFU);
}

inline void storeBE64(uint8_t* p, uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) {
        p[i] = static_cast<uint8_t>((v >> (56 - i * 8)) & 0xFFU);
    }
}

bool isUnreservedUriChar(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
           c == '.' || c == '~';
}

}  // namespace

Sha256::Sha256() {
    reset();
}

void Sha256::reset() {
    state_ = {0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU, 0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U};
    totalBytes_ = 0;
    bufLen_ = 0;
}

void Sha256::compressBlock(const uint8_t block[64]) {
    uint32_t w[64];
    for (int i = 0; i < 16; ++i) {
        w[i] = loadBE32(block + i * 4);
    }
    for (int i = 16; i < 64; ++i) {
        uint32_t s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
        uint32_t s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }

    uint32_t a = state_[0];
    uint32_t b = state_[1];
    uint32_t c = state_[2];
    uint32_t d = state_[3];
    uint32_t e = state_[4];
    uint32_t f = state_[5];
    uint32_t g = state_[6];
    uint32_t h = state_[7];

    for (int i = 0; i < 64; ++i) {
        uint32_t s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
        uint32_t ch = (e & f) ^ ((~e) & g);
        uint32_t temp1 = h + s1 + ch + kSha256K[static_cast<size_t>(i)] + w[i];
        uint32_t s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
        uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
        uint32_t temp2 = s0 + maj;

        h = g;
        g = f;
        f = e;
        e = d + temp1;
        d = c;
        c = b;
        b = a;
        a = temp1 + temp2;
    }

    state_[0] += a;
    state_[1] += b;
    state_[2] += c;
    state_[3] += d;
    state_[4] += e;
    state_[5] += f;
    state_[6] += g;
    state_[7] += h;
}

void Sha256::update(const void* data, size_t len) {
    if (len == 0) {
        return;
    }
    const auto* p = static_cast<const uint8_t*>(data);
    totalBytes_ += len;

    if (bufLen_ > 0) {
        size_t take = std::min(len, 64 - bufLen_);
        std::memcpy(buf_.data() + bufLen_, p, take);
        bufLen_ += take;
        p += take;
        len -= take;
        if (bufLen_ == 64) {
            compressBlock(buf_.data());
            bufLen_ = 0;
        }
    }

    while (len >= 64) {
        compressBlock(p);
        p += 64;
        len -= 64;
    }

    if (len > 0) {
        std::memcpy(buf_.data(), p, len);
        bufLen_ = len;
    }
}

std::array<uint8_t, Sha256::kDigestSize> Sha256::finalBytes() {
    uint64_t totalBits = totalBytes_ * 8ULL;

    buf_[bufLen_++] = 0x80U;
    if (bufLen_ > 56) {
        std::memset(buf_.data() + bufLen_, 0, 64 - bufLen_);
        compressBlock(buf_.data());
        bufLen_ = 0;
    }
    std::memset(buf_.data() + bufLen_, 0, 56 - bufLen_);
    storeBE64(buf_.data() + 56, totalBits);
    compressBlock(buf_.data());

    std::array<uint8_t, kDigestSize> out{};
    for (size_t i = 0; i < 8; ++i) {
        storeBE32(out.data() + i * 4, state_[i]);
    }
    reset();
    return out;
}

std::string Sha256::finalHex() {
    auto bytes = finalBytes();
    return hexEncode(bytes.data(), bytes.size());
}

std::array<uint8_t, Sha256::kDigestSize> Sha256::hashBytes(std::string_view data) {
    Sha256 h;
    h.update(data);
    return h.finalBytes();
}

std::string Sha256::hashHex(std::string_view data) {
    Sha256 h;
    h.update(data);
    return h.finalHex();
}

std::string Sha256::hexEncode(const uint8_t* bytes, size_t len) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.resize(len * 2);
    for (size_t i = 0; i < len; ++i) {
        out[i * 2] = kHex[(bytes[i] >> 4) & 0x0FU];
        out[i * 2 + 1] = kHex[bytes[i] & 0x0FU];
    }
    return out;
}

std::array<uint8_t, Sha256::kDigestSize> hmacSha256(std::string_view key, std::string_view data) {
    std::array<uint8_t, 64> keyBlock{};
    if (key.size() > 64) {
        auto hashed = Sha256::hashBytes(key);
        std::memcpy(keyBlock.data(), hashed.data(), hashed.size());
    } else if (!key.empty()) {
        std::memcpy(keyBlock.data(), key.data(), key.size());
    }

    std::array<uint8_t, 64> ipad{};
    std::array<uint8_t, 64> opad{};
    for (size_t i = 0; i < 64; ++i) {
        ipad[i] = static_cast<uint8_t>(keyBlock[i] ^ 0x36U);
        opad[i] = static_cast<uint8_t>(keyBlock[i] ^ 0x5cU);
    }

    Sha256 inner;
    inner.update(ipad.data(), ipad.size());
    inner.update(data);
    auto innerDigest = inner.finalBytes();

    Sha256 outer;
    outer.update(opad.data(), opad.size());
    outer.update(innerDigest.data(), innerDigest.size());
    return outer.finalBytes();
}

std::string uriEncode(std::string_view input, bool encodeSlash) {
    static constexpr char kUpperHex[] = "0123456789ABCDEF";
    std::string out;
    out.reserve(input.size() + input.size() / 4);
    for (char ch : input) {
        auto c = static_cast<unsigned char>(ch);
        if (isUnreservedUriChar(c) || (!encodeSlash && c == '/')) {
            out.push_back(ch);
        } else {
            out.push_back('%');
            out.push_back(kUpperHex[(c >> 4) & 0x0FU]);
            out.push_back(kUpperHex[c & 0x0FU]);
        }
    }
    return out;
}

std::string canonicalQueryString(const std::vector<std::pair<std::string, std::string>>& params) {
    if (params.empty()) {
        return {};
    }
    std::vector<std::pair<std::string, std::string>> encoded;
    encoded.reserve(params.size());
    for (const auto& [k, v] : params) {
        encoded.emplace_back(uriEncode(k, true), uriEncode(v, true));
    }
    std::sort(encoded.begin(), encoded.end());

    std::string out;
    for (size_t i = 0; i < encoded.size(); ++i) {
        if (i > 0) {
            out.push_back('&');
        }
        out.append(encoded[i].first);
        out.push_back('=');
        out.append(encoded[i].second);
    }
    return out;
}

std::string formatAmzDate(std::time_t utcTime) {
    std::tm tmUtc{};
    gmtime_r(&utcTime, &tmUtc);
    char buf[32];
    std::strftime(buf, sizeof(buf), "%Y%m%dT%H%M%SZ", &tmUtc);
    return std::string(buf);
}

SigV4SignedHeaders signS3Request(std::string_view method, std::string_view canonicalUri,
                                 std::string_view canonicalQuery, std::string_view hostHeader,
                                 std::string_view payloadSha256Hex, std::string_view region,
                                 std::string_view accessKeyId, std::string_view secretAccessKey,
                                 std::string_view sessionToken, std::string_view amzDateOverride) {
    SigV4SignedHeaders result;
    if (!amzDateOverride.empty()) {
        result.amzDate = std::string(amzDateOverride);
    } else {
        auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        result.amzDate = formatAmzDate(now);
    }
    result.payloadHash = payloadSha256Hex.empty() ? std::string(Sha256::kEmptyHex) : std::string(payloadSha256Hex);
    result.securityToken = std::string(sessionToken);

    if (accessKeyId.empty() || secretAccessKey.empty()) {
        return result;
    }

    const std::string dateStamp = result.amzDate.substr(0, 8);
    const std::string regionStr = region.empty() ? "us-east-1" : std::string(region);

    // Canonical headers (already sorted lexicographically by lowercase header name)
    std::string canonicalHeaders;
    canonicalHeaders.reserve(256);
    canonicalHeaders.append("host:").append(hostHeader).push_back('\n');
    canonicalHeaders.append("x-amz-content-sha256:").append(result.payloadHash).push_back('\n');
    canonicalHeaders.append("x-amz-date:").append(result.amzDate).push_back('\n');

    std::string signedHeaders = "host;x-amz-content-sha256;x-amz-date";
    if (!sessionToken.empty()) {
        canonicalHeaders.append("x-amz-security-token:").append(sessionToken).push_back('\n');
        signedHeaders.append(";x-amz-security-token");
    }

    std::string canonicalRequest;
    canonicalRequest.reserve(canonicalUri.size() + canonicalQuery.size() + canonicalHeaders.size() + 128);
    canonicalRequest.append(method).push_back('\n');
    canonicalRequest.append(canonicalUri).push_back('\n');
    canonicalRequest.append(canonicalQuery).push_back('\n');
    canonicalRequest.append(canonicalHeaders).push_back('\n');
    canonicalRequest.append(signedHeaders).push_back('\n');
    canonicalRequest.append(result.payloadHash);

    const std::string credentialScope = dateStamp + "/" + regionStr + "/s3/aws4_request";

    std::string stringToSign;
    stringToSign.reserve(128 + credentialScope.size());
    stringToSign.append("AWS4-HMAC-SHA256\n");
    stringToSign.append(result.amzDate).push_back('\n');
    stringToSign.append(credentialScope).push_back('\n');
    stringToSign.append(Sha256::hashHex(canonicalRequest));

    auto toView = [](const std::array<uint8_t, Sha256::kDigestSize>& arr) {
        return std::string_view(reinterpret_cast<const char*>(arr.data()), arr.size());
    };

    std::string kSecret = "AWS4" + std::string(secretAccessKey);
    auto kDate = hmacSha256(kSecret, dateStamp);
    auto kRegion = hmacSha256(toView(kDate), regionStr);
    auto kService = hmacSha256(toView(kRegion), "s3");
    auto kSigning = hmacSha256(toView(kService), "aws4_request");
    auto signature = hmacSha256(toView(kSigning), stringToSign);

    result.authorization = "AWS4-HMAC-SHA256 Credential=" + std::string(accessKeyId) + "/" + credentialScope +
                           ", SignedHeaders=" + signedHeaders +
                           ", Signature=" + Sha256::hexEncode(signature.data(), signature.size());
    return result;
}

}  // namespace timestar::backup
