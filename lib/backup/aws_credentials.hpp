#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/net/tls.hh>
#include <string>
#include <string_view>

namespace timestar::backup {

struct AwsCredentials {
    std::string accessKeyId;
    std::string secretAccessKey;
    std::string sessionToken;
    std::optional<std::chrono::system_clock::time_point> expiresAt;
    uint64_t generation = 0;

    bool empty() const noexcept { return accessKeyId.empty() && secretAccessKey.empty(); }
};

struct AwsCredentialsOptions {
    // "auto" (default), "static", "ecs", "imds", "anonymous"
    std::string provider = "auto";
    std::string staticAccessKeyId;
    std::string staticSecretAccessKey;
    std::string staticSessionToken;

    // Optional overrides primarily used by unit tests (empty = standard AWS defaults).
    std::string ecsBaseUrl;   // default: "http://169.254.170.2"
    std::string imdsBaseUrl;  // default: "http://169.254.169.254"
    // Optional overrides for container/IMDS env vars (if unset, reads process environment).
    std::optional<std::string> ecsRelativeUriOverride;
    std::optional<std::string> ecsFullUriOverride;
    std::optional<std::string> ecsAuthTokenOverride;
    std::optional<std::string> ecsAuthTokenFileOverride;
    std::optional<bool> imdsDisabledOverride;

    bool verifyTls = true;
    uint32_t ecsTimeoutMs = 5000;
    uint32_t imdsTimeoutMs = 1500;
    uint32_t metadataMaxRetries = 2;      // Up to 3 total attempts on transient 5xx/429/network errors
    uint32_t refreshBufferSec = 300;      // Proactive refresh 5 minutes before expiration
    uint32_t staleRetryCooldownSec = 15;  // Backoff before retrying a failed proactive refresh while creds are valid
};

// Validate credential_provider config value ("", "auto", "static", "ecs", "imds", "anonymous").
bool isValidCredentialProviderName(std::string_view name) noexcept;

// Parse an AWS ISO-8601 UTC timestamp (e.g. "2026-12-14T22:00:00Z" or with fractional seconds).
std::optional<std::chrono::system_clock::time_point> parseIso8601Utc(std::string_view ts) noexcept;

// AWS SDK SSRF guard for AWS_CONTAINER_CREDENTIALS_FULL_URI:
// Permits https:// URLs or http:// strictly to loopback (127.0.0.1, localhost, [::1])
// or AWS link-local credential agents (169.254.170.2, 169.254.170.23, [fd00:ec2::23]).
bool isAllowedContainerCredentialsUri(std::string_view uri);

// Async Seastar AWS credential provider supporting:
//   1. Static credentials (TOML / per-request / env)
//   2. ECS Task Role & EKS Pod Identity (AWS_CONTAINER_CREDENTIALS_RELATIVE_URI / FULL_URI)
//   3. EC2 Instance Profile (IMDSv2)
//   4. Anonymous (unsigned requests)
//
// Single-shard object (used on shard 0): caches credentials, coalesces concurrent
// refreshes via a semaphore, proactively refreshes before expiration, and supports
// reactive refresh on ExpiredToken.
class AwsCredentialsProvider {
public:
    explicit AwsCredentialsProvider(AwsCredentialsOptions opts, seastar::abort_source* externalAbort = nullptr);
    ~AwsCredentialsProvider() = default;

    AwsCredentialsProvider(const AwsCredentialsProvider&) = delete;
    AwsCredentialsProvider& operator=(const AwsCredentialsProvider&) = delete;

    // Resolve credentials (from cache if valid, or via async fetch/refresh).
    // If proactive refresh fails while cached credentials are still unexpired,
    // falls back to the unexpired cached credentials rather than failing the caller.
    seastar::future<AwsCredentials> getCredentials(bool forceRefresh = false);

    // Coalesced reactive refresh after S3 rejects credentials with ExpiredToken/InvalidToken:
    // if another concurrent fiber has already refreshed past failedGeneration, returns the
    // newly cached credentials without issuing a duplicate metadata request.
    seastar::future<AwsCredentials> refreshIfStale(uint64_t failedGeneration);

    // True if this provider fetches refreshable temporary credentials (ECS/IMDS).
    bool supportsRefresh() const noexcept;

    // Number of remote metadata fetches performed (exposed for diagnostics and testing).
    uint64_t fetchCount() const noexcept { return fetchCount_; }

private:
    struct FetchOutcome {
        AwsCredentials creds;
        bool isDynamic = false;
        std::optional<std::chrono::steady_clock::time_point> negativeCacheUntil;
    };

    bool needsRefreshLocked() const noexcept;
    bool hasUnexpiredCachedLocked() const noexcept;
    seastar::future<seastar::semaphore_units<>> acquireRefreshLock();
    seastar::future<FetchOutcome> fetchFreshCredentials();
    seastar::future<AwsCredentials> fetchEcsCredentials();
    seastar::future<AwsCredentials> fetchImdsV2Credentials();
    std::string resolveImdsBaseUrl() const;

    std::optional<std::string> getEnvOrOverride(const std::optional<std::string>& ov, const char* envName) const;
    bool isImdsDisabled() const noexcept;

    seastar::future<seastar::shared_ptr<seastar::tls::certificate_credentials>> getOrCreateTlsCreds();

    AwsCredentialsOptions opts_;
    seastar::abort_source* externalAbort_ = nullptr;

    seastar::semaphore refreshSem_{1};
    bool hasCached_ = false;
    bool activeDynamicProvider_ = false;
    AwsCredentials cached_;
    uint64_t currentGeneration_ = 0;
    std::optional<std::chrono::steady_clock::time_point> negativeCacheUntil_;
    std::optional<std::chrono::steady_clock::time_point> nextProactiveRefreshAt_;
    seastar::shared_ptr<seastar::tls::certificate_credentials> cachedTlsCreds_;
    uint64_t fetchCount_ = 0;
};

}  // namespace timestar::backup
