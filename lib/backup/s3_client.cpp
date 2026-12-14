#include "s3_client.hpp"

#include "logger.hpp"
#include "s3_sigv4.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/timer.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/http/connection_factory.hh>
#include <seastar/http/request.hh>
#include <seastar/net/api.hh>
#include <seastar/net/dns.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/net/tls.hh>
#include <stdexcept>

namespace timestar::backup {

namespace {

constexpr size_t kStreamChunkBytes = 256 * 1024;

// RAII per-request abort source combining a wall-clock timeout with an optional
// external abort_source (e.g. SnapshotManager shutdown). Cancels the timer and
// unsubscribes cleanly when the request finishes.
class ScopedRequestAbort {
public:
    ScopedRequestAbort(seastar::abort_source* external, std::chrono::seconds timeout)
        : timer_([this]() noexcept {
              timedOut_ = true;
              if (!local_.abort_requested()) {
                  local_.request_abort();
              }
          }) {
        if (external) {
            if (external->abort_requested()) {
                local_.request_abort();
            } else {
                sub_ = external->subscribe([this]() noexcept {
                    if (!local_.abort_requested()) {
                        local_.request_abort();
                    }
                });
            }
        }
        if (timeout.count() > 0 && !local_.abort_requested()) {
            timer_.arm(timeout);
        }
    }

    ~ScopedRequestAbort() { timer_.cancel(); }

    ScopedRequestAbort(const ScopedRequestAbort&) = delete;
    ScopedRequestAbort& operator=(const ScopedRequestAbort&) = delete;

    seastar::abort_source& source() noexcept { return local_; }
    bool timedOut() const noexcept { return timedOut_; }

private:
    seastar::abort_source local_;
    seastar::optimized_optional<seastar::abort_source::subscription> sub_;
    seastar::timer<seastar::lowres_clock> timer_;
    bool timedOut_ = false;
};

std::string xmlEscape(std::string_view in) {
    std::string out;
    out.reserve(in.size());
    for (char c : in) {
        switch (c) {
            case '&':
                out += "&amp;";
                break;
            case '<':
                out += "&lt;";
                break;
            case '>':
                out += "&gt;";
                break;
            default:
                out.push_back(c);
                break;
        }
    }
    return out;
}

seastar::future<std::vector<seastar::net::inet_address>> resolveS3HostAbortable(std::string host,
                                                                                seastar::abort_source* as) {
    if (as && as->abort_requested()) {
        throw seastar::abort_requested_exception();
    }
    auto parsed = seastar::net::inet_address::parse_numerical(host);
    if (parsed.has_value()) {
        co_return std::vector<seastar::net::inet_address>{*parsed};
    }

    struct DnsState {
        seastar::promise<std::vector<seastar::net::inet_address>> pr;
        bool done = false;
    };
    auto state = seastar::make_shared<DnsState>();
    auto fut = state->pr.get_future();

    // Keep subscription on the coroutine frame (not inside DnsState) so no shared_ptr cycle
    // can ever form; unwinding co_await automatically unlinks and drops the closure's ref.
    seastar::optimized_optional<seastar::abort_source::subscription> sub;
    if (as) {
        sub = as->subscribe([state]() noexcept {
            if (!state->done) {
                state->done = true;
                state->pr.set_exception(seastar::abort_requested_exception());
            }
        });
    }

    (void)seastar::net::dns::get_host_by_name(seastar::sstring(host))
        .then_wrapped([state, host = std::move(host)](seastar::future<seastar::net::hostent> f) mutable {
            if (state->done) {
                if (f.failed()) {
                    (void)f.get_exception();
                }
                return;
            }
            state->done = true;
            if (f.failed()) {
                state->pr.set_exception(f.get_exception());
                return;
            }
            auto ent = f.get();
            std::vector<seastar::net::inet_address> addrs;
            addrs.reserve(ent.addr_entries.size());
            for (const auto& entry : ent.addr_entries) {
                addrs.push_back(entry.addr);
            }
            if (addrs.empty()) {
                state->pr.set_exception(
                    std::make_exception_ptr(std::runtime_error("DNS returned no addresses for host: " + host)));
                return;
            }
            // Prefer IPv4 addresses first to avoid stalls on IPv4-only hosts with AAAA records.
            std::stable_partition(addrs.begin(), addrs.end(),
                                  [](const seastar::net::inet_address& a) { return a.is_ipv4(); });
            state->pr.set_value(std::move(addrs));
        });

    auto addrs = co_await std::move(fut);
    if (as && as->abort_requested()) {
        throw seastar::abort_requested_exception();
    }
    co_return addrs;
}

seastar::future<seastar::connected_socket> connectS3SocketAbortable(seastar::socket sock, seastar::socket_address addr,
                                                                    seastar::abort_source* as) {
    if (as && as->abort_requested()) {
        throw seastar::abort_requested_exception();
    }

    struct ConnectState {
        explicit ConnectState(seastar::socket s) : sock(std::move(s)) {}
        seastar::socket sock;
        seastar::promise<seastar::connected_socket> pr;
        bool done = false;
    };
    auto state = seastar::make_shared<ConnectState>(std::move(sock));
    auto fut = state->pr.get_future();

    // Keep subscription on the coroutine frame (never inside ConnectState) so no shared_ptr
    // cycle can leak ConnectState / socket FDs on abort or timeout.
    seastar::optimized_optional<seastar::abort_source::subscription> sub;
    if (as) {
        sub = as->subscribe([state]() noexcept {
            if (!state->done) {
                state->done = true;
                try {
                    state->sock.shutdown();
                } catch (...) {}
                state->pr.set_exception(seastar::abort_requested_exception());
            }
        });
    }

    (void)state->sock.connect(addr, {}, seastar::transport::TCP)
        .then_wrapped([state](seastar::future<seastar::connected_socket> f) mutable {
            if (state->done) {
                if (f.failed()) {
                    (void)f.get_exception();
                } else {
                    auto cs = f.get();
                    cs.shutdown_input();
                    cs.shutdown_output();
                }
                return;
            }
            state->done = true;
            if (f.failed()) {
                state->pr.set_exception(f.get_exception());
                return;
            }
            state->pr.set_value(f.get());
        });

    auto cs = co_await std::move(fut);
    if (as && as->abort_requested()) {
        cs.shutdown_input();
        cs.shutdown_output();
        throw seastar::abort_requested_exception();
    }
    co_return cs;
}

// Custom connection factory that resolves all DNS records asynchronously via Seastar DNS
// (bypassing DNS for literal IPs), prefers IPv4 addresses ahead of IPv6, dials addresses
// in order until one succeeds, and wraps sockets in GnuTLS when TLS is enabled.
class S3ConnectionFactory final : public seastar::http::connection_factory {
public:
    S3ConnectionFactory(std::string host, uint16_t port, bool useTls,
                        seastar::shared_ptr<seastar::tls::certificate_credentials> creds)
        : host_(std::move(host)), port_(port), useTls_(useTls), creds_(std::move(creds)) {}

    seastar::future<seastar::connected_socket> make(seastar::abort_source* as) override {
        auto addrs = co_await resolveS3HostAbortable(host_, as);

        std::exception_ptr lastErr;
        for (const auto& ip : addrs) {
            if (as && as->abort_requested()) {
                throw seastar::abort_requested_exception();
            }
            seastar::socket_address addr(ip, port_);
            try {
                seastar::socket sock = [&]() {
                    if (useTls_) {
                        seastar::tls::tls_options opts;
                        opts.server_name = seastar::sstring(host_);
                        // Skip GnuTLS 10s close_notify bye_timeout so abort/shutdown is immediate.
                        opts.bye_timeout = std::chrono::seconds(0);
                        return seastar::tls::socket(creds_, std::move(opts));
                    }
                    return seastar::make_socket();
                }();
                co_return co_await connectS3SocketAbortable(std::move(sock), addr, as);
            } catch (...) {
                lastErr = std::current_exception();
            }
        }
        if (lastErr) {
            std::rethrow_exception(lastErr);
        }
        throw std::runtime_error("Failed to connect to S3 host: " + host_);
    }

private:
    std::string host_;
    uint16_t port_;
    bool useTls_;
    seastar::shared_ptr<seastar::tls::certificate_credentials> creds_;
};

seastar::future<std::string> drainStreamToString(seastar::input_stream<char> in) {
    std::string out;
    while (true) {
        auto buf = co_await in.read();
        if (buf.empty()) {
            break;
        }
        out.append(buf.get(), buf.size());
    }
    co_return out;
}

seastar::future<> receiveRawResponse(seastar::http::reply::status_type& outStatus, std::string& outEtag,
                                     std::string& outBody, const seastar::http::reply& rep,
                                     seastar::input_stream<char> in) {
    outStatus = rep._status;
    outEtag = std::string(rep.get_header("ETag"));
    outBody = co_await drainStreamToString(std::move(in));
}

seastar::future<> receiveFileResponse(seastar::http::reply::status_type& outStatus, std::string& outErrBody,
                                      std::string& outDigest, std::string destPath, const seastar::http::reply& rep,
                                      seastar::input_stream<char> in) {
    outStatus = rep._status;
    if (outStatus != seastar::http::reply::status_type::ok) {
        outErrBody = co_await drainStreamToString(std::move(in));
        co_return;
    }
    auto file = co_await seastar::open_file_dma(
        destPath, seastar::open_flags::wo | seastar::open_flags::create | seastar::open_flags::truncate);
    auto out = co_await seastar::make_file_output_stream(std::move(file));
    Sha256 hasher;
    uint64_t bytesWritten = 0;
    std::exception_ptr writeEx;
    try {
        while (true) {
            auto buf = co_await in.read();
            if (buf.empty()) {
                break;
            }
            hasher.update(buf.get(), buf.size());
            co_await out.write(buf.get(), buf.size());
            bytesWritten += buf.size();
            co_await seastar::coroutine::maybe_yield();
        }
        co_await out.flush();
    } catch (...) {
        writeEx = std::current_exception();
    }
    co_await out.close();
    if (writeEx) {
        std::rethrow_exception(writeEx);
    }
    if (rep.content_length > 0 && bytesWritten != rep.content_length) {
        throw std::runtime_error("Truncated S3 GET response for '" + destPath + "': received " +
                                 std::to_string(bytesWritten) + " bytes, expected " +
                                 std::to_string(rep.content_length));
    }
    outDigest = hasher.finalHex();
}

seastar::future<std::string> hashFileDma(const std::string& path, uint64_t offset, uint64_t length) {
    auto f = co_await seastar::open_file_dma(path, seastar::open_flags::ro);
    std::exception_ptr ex;
    Sha256 hasher;
    try {
        uint64_t pos = offset;
        uint64_t end = offset + length;
        while (pos < end) {
            size_t toRead = static_cast<size_t>(std::min<uint64_t>(kStreamChunkBytes, end - pos));
            auto buf = co_await f.dma_read_exactly<char>(pos, toRead);
            if (buf.empty()) {
                break;
            }
            hasher.update(buf.get(), buf.size());
            pos += buf.size();
            co_await seastar::coroutine::maybe_yield();
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await f.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    co_return hasher.finalHex();
}

seastar::future<> streamFileRangeToOutput(std::string path, uint64_t offset, uint64_t length,
                                          seastar::output_stream<char>& out) {
    auto f = co_await seastar::open_file_dma(path, seastar::open_flags::ro);
    std::exception_ptr ex;
    try {
        uint64_t pos = offset;
        uint64_t end = offset + length;
        while (pos < end) {
            size_t toRead = static_cast<size_t>(std::min<uint64_t>(kStreamChunkBytes, end - pos));
            auto buf = co_await f.dma_read_exactly<char>(pos, toRead);
            if (buf.empty()) {
                throw std::runtime_error("Unexpected EOF while streaming file " + path);
            }
            co_await out.write(buf.get(), buf.size());
            pos += buf.size();
            co_await seastar::coroutine::maybe_yield();
        }
        co_await out.flush();
    } catch (...) {
        ex = std::current_exception();
    }
    co_await f.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
}

std::string trimSlashes(std::string_view s) {
    while (!s.empty() && s.front() == '/') {
        s.remove_prefix(1);
    }
    while (!s.empty() && s.back() == '/') {
        s.remove_suffix(1);
    }
    return std::string(s);
}

std::string extractErrorSummary(const std::string& body) {
    if (body.empty()) {
        return {};
    }
    auto code = S3Client::extractXmlTag(body, "Code");
    auto msg = S3Client::extractXmlTag(body, "Message");
    if (!code.empty() || !msg.empty()) {
        return code + (msg.empty() ? "" : ": " + msg);
    }
    constexpr size_t kMaxBody = 256;
    if (body.size() > kMaxBody) {
        return body.substr(0, kMaxBody) + "...";
    }
    return body;
}

}  // namespace

S3EndpointInfo resolveS3Endpoint(const BackupS3Config& cfg) {
    if (cfg.bucket.empty()) {
        throw std::invalid_argument("S3 bucket must not be empty");
    }

    S3EndpointInfo info;
    if (cfg.endpoint.empty()) {
        info.useTls = true;
        info.port = 443;
        const std::string region = cfg.region.empty() ? "us-east-1" : cfg.region;
        // Virtual-hosted TLS fails wildcard cert validation when bucket names contain dots.
        if (cfg.path_style || cfg.bucket.find('.') != std::string::npos) {
            info.usePathStyle = true;
            info.host = "s3." + region + ".amazonaws.com";
        } else {
            info.usePathStyle = false;
            info.host = cfg.bucket + ".s3." + region + ".amazonaws.com";
        }
        info.hostHeader = info.host;
        return info;
    }

    std::string_view rest = cfg.endpoint;
    if (rest.starts_with("https://")) {
        info.useTls = true;
        info.port = 443;
        rest.remove_prefix(8);
    } else if (rest.starts_with("http://")) {
        info.useTls = false;
        info.port = 80;
        rest.remove_prefix(7);
    } else {
        info.useTls = true;
        info.port = 443;
    }

    // Split authority and optional base path
    auto slashPos = rest.find('/');
    std::string_view authority = (slashPos == std::string_view::npos) ? rest : rest.substr(0, slashPos);
    if (slashPos != std::string_view::npos) {
        std::string_view pathPart = rest.substr(slashPos);
        while (pathPart.size() > 1 && pathPart.back() == '/') {
            pathPart.remove_suffix(1);
        }
        if (pathPart != "/") {
            info.basePath = std::string(pathPart);
        }
    }

    if (authority.empty()) {
        throw std::invalid_argument("Malformed S3 endpoint URL: " + cfg.endpoint);
    }

    // Parse IPv6 literal [::1]:port or host:port
    if (authority.front() == '[') {
        auto closeBracket = authority.find(']');
        if (closeBracket == std::string_view::npos) {
            throw std::invalid_argument("Malformed IPv6 S3 endpoint: " + cfg.endpoint);
        }
        info.host = std::string(authority.substr(1, closeBracket - 1));
        auto afterBracket = authority.substr(closeBracket + 1);
        if (!afterBracket.empty()) {
            if (afterBracket.front() != ':') {
                throw std::invalid_argument("Malformed port in S3 endpoint: " + cfg.endpoint);
            }
            uint16_t parsedPort = 0;
            auto portSv = afterBracket.substr(1);
            auto [ptr, ec] = std::from_chars(portSv.data(), portSv.data() + portSv.size(), parsedPort);
            if (ec != std::errc{} || ptr != portSv.data() + portSv.size() || parsedPort == 0) {
                throw std::invalid_argument("Invalid port in S3 endpoint: " + cfg.endpoint);
            }
            info.port = parsedPort;
        }
        bool defaultPort = (info.useTls && info.port == 443) || (!info.useTls && info.port == 80);
        info.hostHeader = defaultPort ? ("[" + info.host + "]") : ("[" + info.host + "]:" + std::to_string(info.port));
    } else {
        auto colonPos = authority.rfind(':');
        if (colonPos != std::string_view::npos) {
            info.host = std::string(authority.substr(0, colonPos));
            auto portSv = authority.substr(colonPos + 1);
            uint16_t parsedPort = 0;
            auto [ptr, ec] = std::from_chars(portSv.data(), portSv.data() + portSv.size(), parsedPort);
            if (ec != std::errc{} || ptr != portSv.data() + portSv.size() || parsedPort == 0) {
                throw std::invalid_argument("Invalid port in S3 endpoint: " + cfg.endpoint);
            }
            info.port = parsedPort;
        } else {
            info.host = std::string(authority);
        }
        bool defaultPort = (info.useTls && info.port == 443) || (!info.useTls && info.port == 80);
        info.hostHeader = defaultPort ? info.host : (info.host + ":" + std::to_string(info.port));
    }

    if (info.host.empty()) {
        throw std::invalid_argument("Empty host in S3 endpoint: " + cfg.endpoint);
    }

    // Custom S3-compatible endpoints (MinIO, LocalStack, s3mock, R2) use path-style by default.
    info.usePathStyle = true;
    return info;
}

S3Client::S3Client(BackupS3Config cfg, seastar::abort_source* externalAbort, uint32_t requestTimeoutSec,
                   uint32_t streamTimeoutSec, std::shared_ptr<AwsCredentialsProvider> credsProvider)
    : cfg_(std::move(cfg)),
      endpoint_(resolveS3Endpoint(cfg_)),
      externalAbort_(externalAbort),
      requestTimeoutSec_(requestTimeoutSec),
      streamTimeoutSec_(streamTimeoutSec),
      credsProvider_(std::move(credsProvider)) {
    if (!credsProvider_) {
        AwsCredentialsOptions opts;
        opts.provider = cfg_.credential_provider;
        opts.staticAccessKeyId = cfg_.access_key_id;
        opts.staticSecretAccessKey = cfg_.secret_access_key;
        opts.staticSessionToken = cfg_.session_token;
        // Keep TLS verification enabled for HTTPS credential endpoints even if the target
        // S3 endpoint uses a self-signed certificate (cfg_.verify_tls == false).
        opts.verifyTls = true;
        credsProvider_ = std::make_shared<AwsCredentialsProvider>(std::move(opts), externalAbort_);
    }
}

S3Client::~S3Client() {
    if (httpClient_ && !closed_) {
        timestar::backup_log.warn("S3Client destroyed without calling close()");
    }
}

seastar::future<> S3Client::init() {
    seastar::shared_ptr<seastar::tls::certificate_credentials> creds;
    if (endpoint_.useTls) {
        creds = seastar::make_shared<seastar::tls::certificate_credentials>();
        if (cfg_.verify_tls) {
            co_await creds->set_system_trust();
        } else {
            creds->set_enable_certificate_verification(false);
        }
    }

    auto factory =
        std::make_unique<S3ConnectionFactory>(endpoint_.host, endpoint_.port, endpoint_.useTls, std::move(creds));
    unsigned maxConns = std::max<unsigned>(2U, cfg_.max_concurrency * 2U);
    httpClient_ = std::make_unique<seastar::http::client>(std::move(factory), maxConns,
                                                          seastar::http::client::retry_requests::no);
}

seastar::future<> S3Client::close() {
    if (closed_) {
        co_return;
    }
    closed_ = true;
    if (httpClient_) {
        co_await httpClient_->close();
        httpClient_.reset();
    }
}

std::string S3Client::prefixedKey(std::string_view relKey) const {
    std::string cleanPrefix = trimSlashes(cfg_.prefix);
    std::string cleanRel = trimSlashes(relKey);
    if (cleanPrefix.empty()) {
        return cleanRel;
    }
    if (cleanRel.empty()) {
        return cleanPrefix;
    }
    return cleanPrefix + "/" + cleanRel;
}

std::string S3Client::buildCanonicalUri(std::string_view key) const {
    std::string uri = endpoint_.basePath;
    if (endpoint_.usePathStyle) {
        uri.push_back('/');
        uri.append(uriEncode(cfg_.bucket, true));
    }
    std::string cleanKey = trimSlashes(key);
    if (!cleanKey.empty()) {
        uri.push_back('/');
        uri.append(uriEncode(cleanKey, false));
    } else if (uri.empty()) {
        uri = "/";
    }
    return uri;
}

seastar::http::request S3Client::buildSignedRequest(std::string_view method, std::string_view key,
                                                    const std::vector<std::pair<std::string, std::string>>& queryParams,
                                                    std::string_view payloadSha256Hex,
                                                    const AwsCredentials& creds) const {
    const std::string canonicalUri = buildCanonicalUri(key);
    const std::string canonicalQuery = canonicalQueryString(queryParams);
    std::string fullPath = canonicalUri;
    if (!canonicalQuery.empty()) {
        fullPath.push_back('?');
        fullPath.append(canonicalQuery);
    }

    auto req = seastar::http::request::make(seastar::sstring(method), seastar::sstring(endpoint_.hostHeader),
                                            seastar::sstring(fullPath));

    auto sig = signS3Request(method, canonicalUri, canonicalQuery, endpoint_.hostHeader, payloadSha256Hex, cfg_.region,
                             creds.accessKeyId, creds.secretAccessKey, creds.sessionToken);
    req._headers["x-amz-date"] = seastar::sstring(sig.amzDate);
    req._headers["x-amz-content-sha256"] = seastar::sstring(sig.payloadHash);
    if (!sig.securityToken.empty()) {
        req._headers["x-amz-security-token"] = seastar::sstring(sig.securityToken);
    }
    if (!sig.authorization.empty()) {
        req._headers["Authorization"] = seastar::sstring(sig.authorization);
    }
    return req;
}

bool S3Client::isRetryableStatus(seastar::http::reply::status_type status) noexcept {
    int code = static_cast<int>(status);
    return code == 408 || code == 429 || code == 500 || code == 502 || code == 503 || code == 504;
}

bool S3Client::isExpiredTokenResponse(std::string_view method, seastar::http::reply::status_type status,
                                      std::string_view body) noexcept {
    int code = static_cast<int>(status);
    if (code != 400 && code != 403) {
        return false;
    }
    // RFC 9110: HEAD replies carry no XML error body; AWS S3 returns HTTP 400 (not 403
    // AccessDenied) for ExpiredToken/InvalidToken on HEAD. Allow one reactive refresh on HEAD 400.
    if (method == "HEAD" && body.empty()) {
        return code == 400;
    }
    // Allocation-free tag extraction so this helper is strictly noexcept.
    constexpr std::string_view kOpen = "<Code>";
    constexpr std::string_view kClose = "</Code>";
    auto start = body.find(kOpen);
    if (start == std::string_view::npos) {
        return false;
    }
    start += kOpen.size();
    auto end = body.find(kClose, start);
    if (end == std::string_view::npos) {
        return false;
    }
    std::string_view errCode = body.substr(start, end - start);
    return errCode == "ExpiredToken" || errCode == "InvalidToken" || errCode == "TokenRefreshRequired";
}

bool S3Client::isAborted() const noexcept {
    return externalAbort_ != nullptr && externalAbort_->abort_requested();
}

seastar::future<> S3Client::retryBackoff(uint32_t attempt) const {
    uint32_t delayMs = std::min<uint32_t>(100U << std::min<uint32_t>(attempt, 6U), 5000U);
    if (externalAbort_) {
        co_await seastar::sleep_abortable(std::chrono::milliseconds(delayMs), *externalAbort_);
    } else {
        co_await seastar::sleep(std::chrono::milliseconds(delayMs));
    }
}

seastar::future<S3Client::RawResponse> S3Client::executeWithRetry(
    std::string_view opName, std::string_view method, std::string_view key,
    const std::vector<std::pair<std::string, std::string>>& queryParams, std::string_view payloadSha256Hex,
    std::string_view bodyBytes, const std::string& contentType) {
    if (!httpClient_) {
        throw std::runtime_error("S3Client::init() must be called before making requests");
    }

    const uint32_t maxAttempts = cfg_.max_retries + 1;
    bool refreshedExpiredToken = false;
    std::exception_ptr lastEx;

    uint32_t attempt = 0;
    while (attempt < maxAttempts) {
        if (isAborted()) {
            throw seastar::abort_requested_exception();
        }
        // Resolve credentials outside the S3 transport retry catch block so credential
        // provider errors (already retried internally) are not multiplied by S3 max_retries.
        AwsCredentials creds = co_await credsProvider_->getCredentials();
        const uint64_t usedCredsGen = creds.generation;

        RawResponse resp;
        bool gotResponse = false;
        std::string errMsg;
        lastEx = nullptr;
        try {
            auto req = buildSignedRequest(method, key, queryParams, payloadSha256Hex, creds);
            if (!bodyBytes.empty() || method == "PUT" || method == "POST") {
                req.write_body(seastar::sstring(contentType), seastar::sstring(bodyBytes.data(), bodyBytes.size()));
            }

            ScopedRequestAbort reqAbort(externalAbort_, std::chrono::seconds(requestTimeoutSec_));
            co_await httpClient_->make_request(
                std::move(req),
                [&resp](const seastar::http::reply& rep, seastar::input_stream<char>&& in) {
                    return receiveRawResponse(resp.status, resp.etag, resp.body, rep, std::move(in));
                },
                std::nullopt, &reqAbort.source());
            gotResponse = true;
        } catch (const std::exception& e) {
            lastEx = std::current_exception();
            errMsg = e.what();
        }

        if (!gotResponse) {
            if (isAborted()) {
                std::rethrow_exception(lastEx);
            }
            if (attempt + 1 < maxAttempts) {
                timestar::backup_log.warn("S3 {} '{}' failed ({}), retrying ({}/{})", opName, key, errMsg, attempt + 1,
                                          cfg_.max_retries);
                co_await retryBackoff(attempt);
                ++attempt;
                continue;
            }
            std::rethrow_exception(lastEx);
        }

        if (!refreshedExpiredToken && credsProvider_->supportsRefresh() &&
            isExpiredTokenResponse(method, resp.status, resp.body)) {
            refreshedExpiredToken = true;
            timestar::backup_log.warn("S3 {} '{}' returned expired/invalid token; refreshing credentials and retrying",
                                      opName, key);
            (void)co_await credsProvider_->refreshIfStale(usedCredsGen);
            continue;
        }

        if (isRetryableStatus(resp.status) && attempt + 1 < maxAttempts) {
            timestar::backup_log.warn("S3 {} '{}' returned HTTP {}, retrying ({}/{})", opName, key,
                                      static_cast<int>(resp.status), attempt + 1, cfg_.max_retries);
            co_await retryBackoff(attempt);
            ++attempt;
            continue;
        }
        co_return resp;
    }

    if (lastEx) {
        std::rethrow_exception(lastEx);
    }
    throw std::runtime_error("S3 " + std::string(opName) + " '" + std::string(key) + "' exhausted retries");
}

seastar::future<bool> S3Client::headObject(const std::string& key) {
    auto resp = co_await executeWithRetry("HEAD", "HEAD", key, {}, Sha256::kEmptyHex, {}, "application/octet-stream");
    if (resp.status == seastar::http::reply::status_type::ok) {
        co_return true;
    }
    if (resp.status == seastar::http::reply::status_type::not_found) {
        co_return false;
    }
    throw std::runtime_error("S3 HEAD '" + key + "' failed with HTTP " + std::to_string(static_cast<int>(resp.status)) +
                             ": " + extractErrorSummary(resp.body));
}

seastar::future<> S3Client::putBytes(const std::string& key, std::string_view data, const std::string& contentType) {
    const std::string hash = data.empty() ? std::string(Sha256::kEmptyHex) : Sha256::hashHex(data);
    auto resp = co_await executeWithRetry("PUT", "PUT", key, {}, hash, data, contentType);
    int code = static_cast<int>(resp.status);
    if (code < 200 || code >= 300) {
        throw std::runtime_error("S3 PUT '" + key + "' failed with HTTP " + std::to_string(code) + ": " +
                                 extractErrorSummary(resp.body));
    }
}

seastar::future<> S3Client::putFile(const std::string& key, const std::string& localPath, uint64_t fileSize,
                                    const std::string& fileSha256Hex, const std::string& contentType) {
    if (fileSize == 0) {
        co_await putBytes(key, {}, contentType);
        co_return;
    }
    if (fileSize > cfg_.multipart_threshold_bytes) {
        co_await putFileMultipart(key, localPath, fileSize, contentType);
    } else {
        co_await putFileSingle(key, localPath, fileSize, fileSha256Hex, contentType);
    }
}

seastar::future<> S3Client::putFileSingle(const std::string& key, const std::string& localPath, uint64_t fileSize,
                                          const std::string& fileSha256Hex, const std::string& contentType) {
    if (!httpClient_) {
        throw std::runtime_error("S3Client::init() must be called before making requests");
    }

    std::string digest = fileSha256Hex.empty() ? co_await hashFileDma(localPath, 0, fileSize) : fileSha256Hex;
    const uint32_t maxAttempts = cfg_.max_retries + 1;
    bool refreshedExpiredToken = false;

    uint32_t attempt = 0;
    while (attempt < maxAttempts) {
        if (isAborted()) {
            throw seastar::abort_requested_exception();
        }
        AwsCredentials creds = co_await credsProvider_->getCredentials();
        const uint64_t usedCredsGen = creds.generation;

        RawResponse resp;
        bool gotResponse = false;
        std::exception_ptr callEx;
        std::string errMsg;
        try {
            auto req = buildSignedRequest("PUT", key, {}, digest, creds);
            req.write_body(seastar::sstring(contentType), fileSize,
                           [localPath, fileSize](seastar::output_stream<char>& out) {
                               return streamFileRangeToOutput(localPath, 0, fileSize, out);
                           });

            ScopedRequestAbort reqAbort(externalAbort_, std::chrono::seconds(streamTimeoutSec_));
            co_await httpClient_->make_request(
                std::move(req),
                [&resp](const seastar::http::reply& rep, seastar::input_stream<char>&& in) {
                    return receiveRawResponse(resp.status, resp.etag, resp.body, rep, std::move(in));
                },
                std::nullopt, &reqAbort.source());
            gotResponse = true;
        } catch (const std::exception& e) {
            callEx = std::current_exception();
            errMsg = e.what();
        }

        if (!gotResponse) {
            if (isAborted()) {
                std::rethrow_exception(callEx);
            }
            if (attempt + 1 < maxAttempts) {
                timestar::backup_log.warn("S3 PUT '{}' failed ({}), retrying ({}/{})", key, errMsg, attempt + 1,
                                          cfg_.max_retries);
                co_await retryBackoff(attempt);
                ++attempt;
                continue;
            }
            std::rethrow_exception(callEx);
        }

        int code = static_cast<int>(resp.status);
        if (code >= 200 && code < 300) {
            co_return;
        }
        if (!refreshedExpiredToken && credsProvider_->supportsRefresh() &&
            isExpiredTokenResponse("PUT", resp.status, resp.body)) {
            refreshedExpiredToken = true;
            timestar::backup_log.warn("S3 PUT '{}' returned expired/invalid token; refreshing credentials and retrying",
                                      key);
            (void)co_await credsProvider_->refreshIfStale(usedCredsGen);
            continue;
        }
        if (isRetryableStatus(resp.status) && attempt + 1 < maxAttempts) {
            timestar::backup_log.warn("S3 PUT '{}' returned HTTP {}, retrying ({}/{})", key, code, attempt + 1,
                                      cfg_.max_retries);
            co_await retryBackoff(attempt);
            ++attempt;
            continue;
        }
        throw std::runtime_error("S3 PUT '" + key + "' failed with HTTP " + std::to_string(code) + ": " +
                                 extractErrorSummary(resp.body));
    }
}

seastar::future<> S3Client::putFileMultipart(const std::string& key, const std::string& localPath, uint64_t fileSize,
                                             const std::string& contentType) {
    if (!httpClient_) {
        throw std::runtime_error("S3Client::init() must be called before making requests");
    }

    // 1. Initiate multipart upload: POST /<key>?uploads
    auto initResp = co_await executeWithRetry("CreateMultipartUpload", "POST", key, {{"uploads", ""}},
                                              Sha256::kEmptyHex, {}, contentType);
    int initCode = static_cast<int>(initResp.status);
    if (initCode < 200 || initCode >= 300) {
        throw std::runtime_error("S3 CreateMultipartUpload '" + key + "' failed with HTTP " + std::to_string(initCode) +
                                 ": " + extractErrorSummary(initResp.body));
    }

    std::string uploadId = extractXmlTag(initResp.body, "UploadId");
    if (uploadId.empty()) {
        throw std::runtime_error("S3 CreateMultipartUpload '" + key + "' response missing <UploadId>");
    }

    std::vector<std::pair<uint32_t, std::string>> completedParts;
    std::exception_ptr uploadErr;

    try {
        // S3 limits multipart uploads to 10,000 parts; scale part size up if needed for huge files.
        uint64_t partSize = cfg_.multipart_part_bytes;
        constexpr uint64_t kMaxParts = 10000;
        if ((fileSize + partSize - 1) / partSize > kMaxParts) {
            partSize = (fileSize + kMaxParts - 1) / kMaxParts;
        }

        uint64_t offset = 0;
        uint32_t partNumber = 1;
        while (offset < fileSize) {
            uint64_t thisLen = std::min<uint64_t>(partSize, fileSize - offset);
            std::string partHash = co_await hashFileDma(localPath, offset, thisLen);
            std::vector<std::pair<std::string, std::string>> qParams = {
                {"partNumber", std::to_string(partNumber)},
                {"uploadId", uploadId},
            };

            const uint32_t maxAttempts = cfg_.max_retries + 1;
            bool refreshedExpiredToken = false;
            std::string partEtag;
            uint32_t attempt = 0;
            while (attempt < maxAttempts) {
                if (isAborted()) {
                    throw seastar::abort_requested_exception();
                }
                AwsCredentials creds = co_await credsProvider_->getCredentials();
                const uint64_t usedCredsGen = creds.generation;

                RawResponse resp;
                bool gotResponse = false;
                std::exception_ptr callEx;
                try {
                    auto req = buildSignedRequest("PUT", key, qParams, partHash, creds);
                    req.write_body(seastar::sstring("application/octet-stream"), thisLen,
                                   [localPath, offset, thisLen](seastar::output_stream<char>& out) {
                                       return streamFileRangeToOutput(localPath, offset, thisLen, out);
                                   });

                    ScopedRequestAbort reqAbort(externalAbort_, std::chrono::seconds(streamTimeoutSec_));
                    co_await httpClient_->make_request(
                        std::move(req),
                        [&resp](const seastar::http::reply& rep, seastar::input_stream<char>&& in) {
                            return receiveRawResponse(resp.status, resp.etag, resp.body, rep, std::move(in));
                        },
                        std::nullopt, &reqAbort.source());
                    gotResponse = true;
                } catch (...) {
                    callEx = std::current_exception();
                }

                if (!gotResponse) {
                    if (isAborted()) {
                        std::rethrow_exception(callEx);
                    }
                    if (attempt + 1 < maxAttempts) {
                        co_await retryBackoff(attempt);
                        ++attempt;
                        continue;
                    }
                    std::rethrow_exception(callEx);
                }

                int code = static_cast<int>(resp.status);
                if (code >= 200 && code < 300) {
                    partEtag = resp.etag;
                    break;
                }
                if (!refreshedExpiredToken && credsProvider_->supportsRefresh() &&
                    isExpiredTokenResponse("PUT", resp.status, resp.body)) {
                    refreshedExpiredToken = true;
                    timestar::backup_log.warn(
                        "S3 UploadPart {} of '{}' returned expired/invalid token; refreshing credentials and retrying",
                        partNumber, key);
                    (void)co_await credsProvider_->refreshIfStale(usedCredsGen);
                    continue;
                }
                if (isRetryableStatus(resp.status) && attempt + 1 < maxAttempts) {
                    co_await retryBackoff(attempt);
                    ++attempt;
                    continue;
                }
                throw std::runtime_error("S3 UploadPart " + std::to_string(partNumber) + " of '" + key +
                                         "' failed with HTTP " + std::to_string(code) + ": " +
                                         extractErrorSummary(resp.body));
            }

            if (partEtag.empty()) {
                throw std::runtime_error("S3 UploadPart " + std::to_string(partNumber) + " of '" + key +
                                         "' returned empty ETag");
            }
            completedParts.emplace_back(partNumber, std::move(partEtag));
            offset += thisLen;
            ++partNumber;
        }

        // 3. Complete multipart upload: POST /<key>?uploadId=...
        std::string xml = "<CompleteMultipartUpload>";
        for (const auto& [num, etag] : completedParts) {
            xml +=
                "<Part><PartNumber>" + std::to_string(num) + "</PartNumber><ETag>" + xmlEscape(etag) + "</ETag></Part>";
        }
        xml += "</CompleteMultipartUpload>";

        std::string xmlHash = Sha256::hashHex(xml);
        auto compResp = co_await executeWithRetry("CompleteMultipartUpload", "POST", key, {{"uploadId", uploadId}},
                                                  xmlHash, xml, "application/xml");
        int compCode = static_cast<int>(compResp.status);
        if (compCode < 200 || compCode >= 300) {
            throw std::runtime_error("S3 CompleteMultipartUpload '" + key + "' failed with HTTP " +
                                     std::to_string(compCode) + ": " + extractErrorSummary(compResp.body));
        }
        // S3 can return HTTP 200 with an <Error> XML body on CompleteMultipartUpload!
        if (compResp.body.find("<Error>") != std::string::npos) {
            throw std::runtime_error("S3 CompleteMultipartUpload '" + key +
                                     "' returned error: " + extractErrorSummary(compResp.body));
        }
    } catch (...) {
        uploadErr = std::current_exception();
    }

    if (uploadErr) {
        // Best-effort AbortMultipartUpload to avoid leaking storage in S3 (skip if shutting down).
        if (!isAborted()) {
            try {
                (void)co_await executeWithRetry("AbortMultipartUpload", "DELETE", key, {{"uploadId", uploadId}},
                                                Sha256::kEmptyHex, {}, "application/octet-stream");
            } catch (const std::exception& abortEx) {
                timestar::backup_log.warn("Failed to abort multipart upload '{}' for '{}': {}", uploadId, key,
                                          abortEx.what());
            }
        }
        std::rethrow_exception(uploadErr);
    }
}

seastar::future<std::string> S3Client::getBytes(const std::string& key) {
    auto resp = co_await executeWithRetry("GET", "GET", key, {}, Sha256::kEmptyHex, {}, "application/octet-stream");
    if (resp.status == seastar::http::reply::status_type::ok) {
        co_return std::move(resp.body);
    }
    throw std::runtime_error("S3 GET '" + key + "' failed with HTTP " + std::to_string(static_cast<int>(resp.status)) +
                             ": " + extractErrorSummary(resp.body));
}

seastar::future<std::string> S3Client::getFile(const std::string& key, const std::string& destPath,
                                               const std::string& expectedSha256Hex) {
    if (!httpClient_) {
        throw std::runtime_error("S3Client::init() must be called before making requests");
    }

    const uint32_t maxAttempts = cfg_.max_retries + 1;
    bool refreshedExpiredToken = false;
    uint32_t attempt = 0;
    while (attempt < maxAttempts) {
        if (isAborted()) {
            throw seastar::abort_requested_exception();
        }
        AwsCredentials creds = co_await credsProvider_->getCredentials();
        const uint64_t usedCredsGen = creds.generation;

        std::string actualDigest;
        seastar::http::reply::status_type status = seastar::http::reply::status_type::internal_server_error;
        std::string errBody;

        bool gotResponse = false;
        std::exception_ptr callEx;
        std::string errMsg;
        try {
            auto parent = std::filesystem::path(destPath).parent_path().string();
            if (!parent.empty()) {
                co_await seastar::recursive_touch_directory(parent);
            }

            auto req = buildSignedRequest("GET", key, {}, Sha256::kEmptyHex, creds);
            ScopedRequestAbort reqAbort(externalAbort_, std::chrono::seconds(streamTimeoutSec_));
            co_await httpClient_->make_request(
                std::move(req),
                [&status, &errBody, &actualDigest, destPath](const seastar::http::reply& rep,
                                                             seastar::input_stream<char>&& in) {
                    return receiveFileResponse(status, errBody, actualDigest, destPath, rep, std::move(in));
                },
                std::nullopt, &reqAbort.source());
            gotResponse = true;
        } catch (const std::exception& e) {
            callEx = std::current_exception();
            errMsg = e.what();
        }

        if (!gotResponse) {
            if (co_await seastar::file_exists(destPath)) {
                try {
                    co_await seastar::remove_file(destPath);
                } catch (...) {}
            }
            if (isAborted()) {
                std::rethrow_exception(callEx);
            }
            if (attempt + 1 < maxAttempts) {
                timestar::backup_log.warn("S3 GET '{}' failed ({}), retrying ({}/{})", key, errMsg, attempt + 1,
                                          cfg_.max_retries);
                co_await retryBackoff(attempt);
                ++attempt;
                continue;
            }
            std::rethrow_exception(callEx);
        }

        if (gotResponse) {
            if (status == seastar::http::reply::status_type::ok) {
                if (!expectedSha256Hex.empty() && actualDigest != expectedSha256Hex) {
                    if (co_await seastar::file_exists(destPath)) {
                        co_await seastar::remove_file(destPath);
                    }
                    throw std::runtime_error("SHA-256 mismatch for S3 object '" + key + "': expected " +
                                             expectedSha256Hex + ", got " + actualDigest);
                }
                co_return actualDigest;
            }

            if (!refreshedExpiredToken && credsProvider_->supportsRefresh() &&
                isExpiredTokenResponse("GET", status, errBody)) {
                refreshedExpiredToken = true;
                timestar::backup_log.warn(
                    "S3 GET '{}' returned expired/invalid token; refreshing credentials and retrying", key);
                (void)co_await credsProvider_->refreshIfStale(usedCredsGen);
                continue;
            }

            if (isRetryableStatus(status) && attempt + 1 < maxAttempts) {
                timestar::backup_log.warn("S3 GET '{}' returned HTTP {}, retrying ({}/{})", key,
                                          static_cast<int>(status), attempt + 1, cfg_.max_retries);
                co_await retryBackoff(attempt);
                ++attempt;
                continue;
            }
            throw std::runtime_error("S3 GET '" + key + "' failed with HTTP " +
                                     std::to_string(static_cast<int>(status)) + ": " + extractErrorSummary(errBody));
        }
    }
    throw std::runtime_error("S3 GET '" + key + "' exhausted retries");
}

seastar::future<std::vector<std::string>> S3Client::listKeys(const std::string& prefix) {
    std::vector<std::string> allKeys;
    std::string continuationToken;

    while (true) {
        std::vector<std::pair<std::string, std::string>> qParams = {
            {"list-type", "2"},
            {"prefix", prefix},
        };
        if (!continuationToken.empty()) {
            qParams.emplace_back("continuation-token", continuationToken);
        }

        auto resp = co_await executeWithRetry("ListObjectsV2", "GET", "", qParams, Sha256::kEmptyHex, {},
                                              "application/octet-stream");
        if (resp.status != seastar::http::reply::status_type::ok) {
            throw std::runtime_error("S3 ListObjectsV2 prefix='" + prefix + "' failed with HTTP " +
                                     std::to_string(static_cast<int>(resp.status)) + ": " +
                                     extractErrorSummary(resp.body));
        }

        auto keys = extractAllXmlTags(resp.body, "Key");
        for (auto& k : keys) {
            allKeys.push_back(std::move(k));
        }

        auto truncated = extractXmlTag(resp.body, "IsTruncated");
        if (truncated != "true") {
            break;
        }
        continuationToken = extractXmlTag(resp.body, "NextContinuationToken");
        if (continuationToken.empty()) {
            break;
        }
    }

    co_return allKeys;
}

seastar::future<> S3Client::deleteObject(const std::string& key) {
    auto resp =
        co_await executeWithRetry("DELETE", "DELETE", key, {}, Sha256::kEmptyHex, {}, "application/octet-stream");
    int code = static_cast<int>(resp.status);
    if ((code >= 200 && code < 300) || code == 404) {
        co_return;
    }
    throw std::runtime_error("S3 DELETE '" + key + "' failed with HTTP " + std::to_string(code) + ": " +
                             extractErrorSummary(resp.body));
}

std::string S3Client::xmlUnescape(std::string_view in) {
    std::string out;
    out.reserve(in.size());
    for (size_t i = 0; i < in.size(); ++i) {
        if (in[i] == '&') {
            auto semi = in.find(';', i + 1);
            if (semi != std::string_view::npos && semi - i <= 8) {
                auto entity = in.substr(i + 1, semi - i - 1);
                if (entity == "amp") {
                    out.push_back('&');
                    i = semi;
                    continue;
                }
                if (entity == "lt") {
                    out.push_back('<');
                    i = semi;
                    continue;
                }
                if (entity == "gt") {
                    out.push_back('>');
                    i = semi;
                    continue;
                }
                if (entity == "quot") {
                    out.push_back('"');
                    i = semi;
                    continue;
                }
                if (entity == "apos") {
                    out.push_back('\'');
                    i = semi;
                    continue;
                }
            }
        }
        out.push_back(in[i]);
    }
    return out;
}

std::string S3Client::extractXmlTag(std::string_view xml, std::string_view tag) {
    std::string open = "<" + std::string(tag) + ">";
    std::string close = "</" + std::string(tag) + ">";
    auto start = xml.find(open);
    if (start == std::string_view::npos) {
        return {};
    }
    start += open.size();
    auto end = xml.find(close, start);
    if (end == std::string_view::npos) {
        return {};
    }
    return xmlUnescape(xml.substr(start, end - start));
}

std::vector<std::string> S3Client::extractAllXmlTags(std::string_view xml, std::string_view tag) {
    std::vector<std::string> results;
    std::string open = "<" + std::string(tag) + ">";
    std::string close = "</" + std::string(tag) + ">";
    size_t pos = 0;
    while (pos < xml.size()) {
        auto start = xml.find(open, pos);
        if (start == std::string_view::npos) {
            break;
        }
        start += open.size();
        auto end = xml.find(close, start);
        if (end == std::string_view::npos) {
            break;
        }
        results.push_back(xmlUnescape(xml.substr(start, end - start)));
        pos = end + close.size();
    }
    return results;
}

}  // namespace timestar::backup
