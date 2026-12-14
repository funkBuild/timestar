#include "aws_credentials.hpp"

#include "logger.hpp"
#include "s3_sigv4.hpp"

#include <glaze/json.hpp>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cstdlib>
#include <ctime>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/timer.hh>
#include <seastar/http/client.hh>
#include <seastar/http/connection_factory.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>
#include <seastar/net/api.hh>
#include <seastar/net/dns.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/net/ipv4_address.hh>
#include <seastar/net/ipv6_address.hh>
#include <seastar/net/tls.hh>
#include <stdexcept>
#include <utility>
#include <vector>

namespace timestar::backup {

namespace {

struct ParsedUrl {
    bool useTls = false;
    std::string host;
    uint16_t port = 80;
    std::string hostHeader;
    std::string pathAndQuery;
};

bool containsControlOrWhitespace(std::string_view s) noexcept {
    for (unsigned char c : s) {
        if (c <= 0x20 || c == 0x7F) {
            return true;
        }
    }
    return false;
}

bool containsHeaderInjectionChars(std::string_view s) noexcept {
    for (unsigned char c : s) {
        if (c == '\r' || c == '\n' || c == '\0') {
            return true;
        }
    }
    return false;
}

bool isRetryableMetaStatus(seastar::http::reply::status_type status) noexcept {
    int code = static_cast<int>(status);
    return code == 408 || code == 429 || code == 500 || code == 502 || code == 503 || code == 504;
}

std::optional<ParsedUrl> parseHttpUrl(std::string_view url) {
    if (url.empty() || containsControlOrWhitespace(url)) {
        return std::nullopt;
    }

    ParsedUrl out;
    std::string_view rest = url;
    if (rest.starts_with("https://")) {
        out.useTls = true;
        out.port = 443;
        rest.remove_prefix(8);
    } else if (rest.starts_with("http://")) {
        out.useTls = false;
        out.port = 80;
        rest.remove_prefix(7);
    } else {
        return std::nullopt;
    }

    // Strip any #fragment per RFC 3986 before splitting authority and path/query.
    if (auto hashPos = rest.find('#'); hashPos != std::string_view::npos) {
        rest = rest.substr(0, hashPos);
    }

    // Authority ends at the first '/' or '?' (RFC 3986 Section 3.2).
    auto delimPos = rest.find_first_of("/?");
    std::string_view authority = (delimPos == std::string_view::npos) ? rest : rest.substr(0, delimPos);
    if (delimPos == std::string_view::npos) {
        out.pathAndQuery = "/";
    } else if (rest[delimPos] == '?') {
        out.pathAndQuery = "/" + std::string(rest.substr(delimPos));
    } else {
        out.pathAndQuery = std::string(rest.substr(delimPos));
    }
    if (authority.empty()) {
        return std::nullopt;
    }

    // Reject userinfo@host and IPv6 zone-id (%) forms to avoid URL parsing ambiguity
    // and prevent Seastar's inet_address::parse_numerical from querying reactor net interfaces.
    if (authority.find('@') != std::string_view::npos || authority.find('%') != std::string_view::npos) {
        return std::nullopt;
    }

    if (authority.front() == '[') {
        auto closeBracket = authority.find(']');
        if (closeBracket == std::string_view::npos) {
            return std::nullopt;
        }
        out.host = std::string(authority.substr(1, closeBracket - 1));
        auto afterBracket = authority.substr(closeBracket + 1);
        if (!afterBracket.empty()) {
            if (afterBracket.front() != ':') {
                return std::nullopt;
            }
            uint16_t parsedPort = 0;
            auto portSv = afterBracket.substr(1);
            auto [ptr, ec] = std::from_chars(portSv.data(), portSv.data() + portSv.size(), parsedPort);
            if (ec != std::errc{} || ptr != portSv.data() + portSv.size() || parsedPort == 0) {
                return std::nullopt;
            }
            out.port = parsedPort;
        }
        bool defaultPort = (out.useTls && out.port == 443) || (!out.useTls && out.port == 80);
        out.hostHeader = defaultPort ? ("[" + out.host + "]") : ("[" + out.host + "]:" + std::to_string(out.port));
    } else {
        auto colonPos = authority.rfind(':');
        if (colonPos != std::string_view::npos) {
            out.host = std::string(authority.substr(0, colonPos));
            auto portSv = authority.substr(colonPos + 1);
            uint16_t parsedPort = 0;
            auto [ptr, ec] = std::from_chars(portSv.data(), portSv.data() + portSv.size(), parsedPort);
            if (ec != std::errc{} || ptr != portSv.data() + portSv.size() || parsedPort == 0) {
                return std::nullopt;
            }
            out.port = parsedPort;
        } else {
            out.host = std::string(authority);
        }
        // Reject unbracketed IPv6 literals (e.g. "http://::1:8080/...")
        if (out.host.find(':') != std::string::npos) {
            return std::nullopt;
        }
        bool defaultPort = (out.useTls && out.port == 443) || (!out.useTls && out.port == 80);
        out.hostHeader = defaultPort ? out.host : (out.host + ":" + std::to_string(out.port));
    }

    if (out.host.empty()) {
        return std::nullopt;
    }
    return out;
}

class ScopedMetaAbort {
public:
    ScopedMetaAbort(seastar::abort_source* external, std::chrono::milliseconds timeout)
        : timer_([this]() noexcept {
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

    ~ScopedMetaAbort() { timer_.cancel(); }

    ScopedMetaAbort(const ScopedMetaAbort&) = delete;
    ScopedMetaAbort& operator=(const ScopedMetaAbort&) = delete;

    seastar::abort_source& source() noexcept { return local_; }

private:
    seastar::abort_source local_;
    seastar::optimized_optional<seastar::abort_source::subscription> sub_;
    seastar::timer<seastar::lowres_clock> timer_;
};

seastar::future<std::vector<seastar::net::inet_address>> resolveHostAbortable(std::string host,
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

    // Race DNS lookup against abort_source so slow/broken DNS never bypasses timeouts or shutdown.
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
                state->pr.set_exception(std::make_exception_ptr(
                    std::runtime_error("DNS returned no addresses for metadata host: " + host)));
                return;
            }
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

seastar::future<seastar::connected_socket> connectSocketAbortable(seastar::socket sock, seastar::socket_address addr,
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
                // Cancels in-flight connect immediately on epoll/linux-aio; resolving the promise
                // immediately also prevents 127s tcp_syn_retries stalls on io_uring (seastar#2303).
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

class MetadataConnectionFactory final : public seastar::http::connection_factory {
public:
    MetadataConnectionFactory(std::string host, uint16_t port, bool useTls,
                              seastar::shared_ptr<seastar::tls::certificate_credentials> creds)
        : host_(std::move(host)), port_(port), useTls_(useTls), creds_(std::move(creds)) {}

    seastar::future<seastar::connected_socket> make(seastar::abort_source* as) override {
        auto addrs = co_await resolveHostAbortable(host_, as);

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
                        // Avoid GnuTLS's default 10s close_notify bye_timeout delaying abort/shutdown.
                        opts.bye_timeout = std::chrono::seconds(0);
                        return seastar::tls::socket(creds_, std::move(opts));
                    }
                    return seastar::make_socket();
                }();
                co_return co_await connectSocketAbortable(std::move(sock), addr, as);
            } catch (...) {
                lastErr = std::current_exception();
            }
        }
        if (lastErr) {
            std::rethrow_exception(lastErr);
        }
        throw std::runtime_error("Failed to connect to metadata host: " + host_);
    }

private:
    std::string host_;
    uint16_t port_;
    bool useTls_;
    seastar::shared_ptr<seastar::tls::certificate_credentials> creds_;
};

struct MetaHttpResponse {
    seastar::http::reply::status_type status = seastar::http::reply::status_type::internal_server_error;
    std::string body;
};

seastar::future<> receiveMetaResponse(MetaHttpResponse& out, const seastar::http::reply& rep,
                                      seastar::input_stream<char> in) {
    out.status = rep._status;
    out.body.clear();
    constexpr size_t kMaxMetaBodyBytes = 1024 * 1024;
    while (true) {
        auto buf = co_await in.read();
        if (buf.empty()) {
            break;
        }
        if (out.body.size() + buf.size() > kMaxMetaBodyBytes) {
            throw std::runtime_error("Metadata response exceeded maximum size");
        }
        out.body.append(buf.get(), buf.size());
    }
}

seastar::future<MetaHttpResponse> fetchMetadataHttp(std::string method, std::string url,
                                                    std::vector<std::pair<std::string, std::string>> headers,
                                                    seastar::shared_ptr<seastar::tls::certificate_credentials> tlsCreds,
                                                    uint32_t timeoutMs, seastar::abort_source* externalAbort) {
    auto parsedOpt = parseHttpUrl(url);
    if (!parsedOpt.has_value()) {
        throw std::runtime_error("Malformed AWS metadata URL");
    }
    const auto& parsed = *parsedOpt;

    auto factory = std::make_unique<MetadataConnectionFactory>(parsed.host, parsed.port, parsed.useTls,
                                                               parsed.useTls ? std::move(tlsCreds) : nullptr);
    seastar::http::client client(std::move(factory), 1U, seastar::http::client::retry_requests::no);

    MetaHttpResponse resp;
    std::exception_ptr err;
    try {
        auto req = seastar::http::request::make(seastar::sstring(method), seastar::sstring(parsed.hostHeader),
                                                seastar::sstring(parsed.pathAndQuery));
        req._headers["Connection"] = "close";
        for (const auto& [k, v] : headers) {
            req._headers[seastar::sstring(k)] = seastar::sstring(v);
        }
        if (method == "PUT" || method == "POST") {
            req.write_body("text/plain", seastar::sstring{});
        }

        ScopedMetaAbort reqAbort(externalAbort, std::chrono::milliseconds(timeoutMs));
        co_await client.make_request(
            std::move(req),
            [&resp](const seastar::http::reply& rep, seastar::input_stream<char>&& in) {
                return receiveMetaResponse(resp, rep, std::move(in));
            },
            std::nullopt, &reqAbort.source());
    } catch (...) {
        err = std::current_exception();
    }

    co_await client.close();
    if (err) {
        std::rethrow_exception(err);
    }
    co_return resp;
}

seastar::future<MetaHttpResponse> fetchMetadataHttpWithRetry(
    std::string method, std::string url, std::vector<std::pair<std::string, std::string>> headers,
    seastar::shared_ptr<seastar::tls::certificate_credentials> tlsCreds, uint32_t timeoutMs, uint32_t maxRetries,
    seastar::abort_source* externalAbort) {
    const uint32_t maxAttempts = maxRetries + 1;
    std::exception_ptr lastEx;
    MetaHttpResponse lastResp;

    for (uint32_t attempt = 0; attempt < maxAttempts; ++attempt) {
        if (externalAbort && externalAbort->abort_requested()) {
            throw seastar::abort_requested_exception();
        }
        bool gotResponse = false;
        lastEx = nullptr;
        try {
            lastResp = co_await fetchMetadataHttp(method, url, headers, tlsCreds, timeoutMs, externalAbort);
            gotResponse = true;
        } catch (...) {
            lastEx = std::current_exception();
        }

        if (!gotResponse) {
            if (externalAbort && externalAbort->abort_requested()) {
                std::rethrow_exception(lastEx);
            }
            if (attempt + 1 < maxAttempts) {
                uint32_t delayMs = 100U << std::min<uint32_t>(attempt, 4U);
                if (externalAbort) {
                    co_await seastar::sleep_abortable(std::chrono::milliseconds(delayMs), *externalAbort);
                } else {
                    co_await seastar::sleep(std::chrono::milliseconds(delayMs));
                }
                continue;
            }
            std::rethrow_exception(lastEx);
        }

        if (isRetryableMetaStatus(lastResp.status) && attempt + 1 < maxAttempts) {
            uint32_t delayMs = 100U << std::min<uint32_t>(attempt, 4U);
            if (externalAbort) {
                co_await seastar::sleep_abortable(std::chrono::milliseconds(delayMs), *externalAbort);
            } else {
                co_await seastar::sleep(std::chrono::milliseconds(delayMs));
            }
            continue;
        }
        co_return lastResp;
    }

    if (lastEx) {
        std::rethrow_exception(lastEx);
    }
    co_return lastResp;
}

// Read a small credential token file asynchronously on Seastar's real OS syscall thread pool.
// Vendored Seastar's reactor::open_file_dma runs ::open() off the reactor thread and automatically
// handles tmpfs / hugetlbfs (e.g. Kubernetes projected EKS Pod Identity token volumes).
seastar::future<std::string> readTextFileAsync(std::string path) {
    auto f = co_await seastar::open_file_dma(path, seastar::open_flags::ro);
    std::string out;
    std::exception_ptr ex;
    try {
        uint64_t sz = co_await f.size();
        constexpr uint64_t kMaxTokenBytes = 64 * 1024;
        if (sz > kMaxTokenBytes) {
            throw std::runtime_error("AWS container authorization token file exceeds 64 KiB");
        }
        if (sz > 0) {
            auto buf = co_await f.dma_read_bulk<char>(0, sz);
            out.assign(buf.get(), buf.size());
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await f.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    while (!out.empty() && (out.back() == '\n' || out.back() == '\r' || out.back() == ' ' || out.back() == '\t')) {
        out.pop_back();
    }
    co_return out;
}

std::string trimWhitespace(std::string_view sv) {
    while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t' || sv.front() == '\r' || sv.front() == '\n')) {
        sv.remove_prefix(1);
    }
    while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t' || sv.back() == '\r' || sv.back() == '\n')) {
        sv.remove_suffix(1);
    }
    return std::string(sv);
}

// JSON payload returned by both ECS Container Credentials and EC2 IMDSv2.
// Optional fields use std::optional so JSON null values (e.g. "Token": null) parse cleanly.
struct AwsMetadataCredsJson {
    std::string AccessKeyId;
    std::string SecretAccessKey;
    std::optional<std::string> Token;
    std::optional<std::string> Expiration;
    std::optional<std::string> Code;
    std::optional<std::string> Message;
};

AwsCredentials parseMetadataCredentialsJson(const std::string& body, std::string_view sourceName) {
    AwsMetadataCredsJson parsed;
    auto ec = glz::read<glz::opts{.error_on_unknown_keys = false}>(parsed, body);
    if (ec) {
        // Never pass raw `body` into glz::format_error: it embeds surrounding JSON text
        // which could leak SecretAccessKey or Token into logs and HTTP error responses.
        throw std::runtime_error("Failed to parse " + std::string(sourceName) + " credentials JSON (error code " +
                                 std::to_string(static_cast<int>(ec.ec)) + ")");
    }
    if (parsed.Code.has_value() && !parsed.Code->empty() && *parsed.Code != "Success") {
        throw std::runtime_error(
            std::string(sourceName) + " credentials returned error " + *parsed.Code +
            ((parsed.Message.has_value() && !parsed.Message->empty()) ? (": " + *parsed.Message) : ""));
    }
    if (parsed.AccessKeyId.empty() || parsed.SecretAccessKey.empty()) {
        throw std::runtime_error(std::string(sourceName) + " credentials JSON missing AccessKeyId or SecretAccessKey");
    }

    AwsCredentials creds;
    creds.accessKeyId = std::move(parsed.AccessKeyId);
    creds.secretAccessKey = std::move(parsed.SecretAccessKey);
    if (parsed.Token.has_value()) {
        creds.sessionToken = std::move(*parsed.Token);
    }
    if (parsed.Expiration.has_value() && !parsed.Expiration->empty()) {
        creds.expiresAt = parseIso8601Utc(*parsed.Expiration);
        if (!creds.expiresAt.has_value()) {
            timestar::backup_log.warn(
                "{} credentials response had unparseable Expiration '{}'; proactive refresh disabled", sourceName,
                *parsed.Expiration);
        }
    }
    return creds;
}

bool parseTwoDigits(std::string_view s, size_t offset, int& out) noexcept {
    if (offset + 2 > s.size()) {
        return false;
    }
    char c0 = s[offset];
    char c1 = s[offset + 1];
    if (c0 < '0' || c0 > '9' || c1 < '0' || c1 > '9') {
        return false;
    }
    out = (c0 - '0') * 10 + (c1 - '0');
    return true;
}

bool parseFourDigits(std::string_view s, size_t offset, int& out) noexcept {
    if (offset + 4 > s.size()) {
        return false;
    }
    int hi = 0;
    int lo = 0;
    if (!parseTwoDigits(s, offset, hi) || !parseTwoDigits(s, offset + 2, lo)) {
        return false;
    }
    out = hi * 100 + lo;
    return true;
}

std::string stripTrailingSlashes(std::string s) {
    while (s.size() > 1 && s.back() == '/') {
        s.pop_back();
    }
    return s;
}

}  // namespace

bool isValidCredentialProviderName(std::string_view name) noexcept {
    return name.empty() || name == "auto" || name == "static" || name == "ecs" || name == "imds" || name == "anonymous";
}

std::optional<std::chrono::system_clock::time_point> parseIso8601Utc(std::string_view ts) noexcept {
    // Expected prefix: YYYY-MM-DDTHH:MM:SS (19 chars), followed by optional .frac and Z or +00:00/-00:00
    if (ts.size() < 20) {
        return std::nullopt;
    }
    if (ts[4] != '-' || ts[7] != '-' || (ts[10] != 'T' && ts[10] != 't') || ts[13] != ':' || ts[16] != ':') {
        return std::nullopt;
    }

    int year = 0, mon = 0, day = 0, hour = 0, min = 0, sec = 0;
    if (!parseFourDigits(ts, 0, year) || !parseTwoDigits(ts, 5, mon) || !parseTwoDigits(ts, 8, day) ||
        !parseTwoDigits(ts, 11, hour) || !parseTwoDigits(ts, 14, min) || !parseTwoDigits(ts, 17, sec)) {
        return std::nullopt;
    }
    if (year < 1970 || year > 2260 || mon < 1 || mon > 12 || day < 1 || day > 31 || hour > 23 || min > 59 || sec > 60) {
        return std::nullopt;
    }

    size_t pos = 19;
    if (pos < ts.size() && ts[pos] == '.') {
        ++pos;
        if (pos >= ts.size() || ts[pos] < '0' || ts[pos] > '9') {
            return std::nullopt;
        }
        while (pos < ts.size() && ts[pos] >= '0' && ts[pos] <= '9') {
            ++pos;
        }
    }

    int tzOffsetSec = 0;
    if (pos >= ts.size()) {
        return std::nullopt;
    }
    if (ts[pos] == 'Z' || ts[pos] == 'z') {
        if (pos + 1 != ts.size()) {
            return std::nullopt;
        }
    } else if (ts[pos] == '+' || ts[pos] == '-') {
        int sign = (ts[pos] == '+') ? 1 : -1;
        ++pos;
        int tzH = 0, tzM = 0;
        if (pos + 5 == ts.size() && ts[pos + 2] == ':') {
            if (!parseTwoDigits(ts, pos, tzH) || !parseTwoDigits(ts, pos + 3, tzM)) {
                return std::nullopt;
            }
        } else if (pos + 4 == ts.size()) {
            if (!parseTwoDigits(ts, pos, tzH) || !parseTwoDigits(ts, pos + 2, tzM)) {
                return std::nullopt;
            }
        } else {
            return std::nullopt;
        }
        if (tzH > 23 || tzM > 59) {
            return std::nullopt;
        }
        tzOffsetSec = sign * (tzH * 3600 + tzM * 60);
    } else {
        return std::nullopt;
    }

    std::tm tmUtc{};
    tmUtc.tm_year = year - 1900;
    tmUtc.tm_mon = mon - 1;
    tmUtc.tm_mday = day;
    tmUtc.tm_hour = hour;
    tmUtc.tm_min = min;
    tmUtc.tm_sec = sec;

    std::time_t epoch = ::timegm(&tmUtc);
    if (epoch == static_cast<std::time_t>(-1) && year != 1969) {
        return std::nullopt;
    }
    epoch -= tzOffsetSec;
    return std::chrono::system_clock::from_time_t(epoch);
}

bool isAllowedContainerCredentialsUri(std::string_view uri) {
    auto parsed = parseHttpUrl(uri);
    if (!parsed.has_value()) {
        return false;
    }
    if (parsed->useTls) {
        return true;
    }

    // Lowercase host for comparison
    std::string host = parsed->host;
    std::transform(host.begin(), host.end(), host.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

    // AWS SDK container credentials specification allows plaintext HTTP only for:
    //   - Loopback: 127.0.0.1, localhost, ::1
    //   - ECS task metadata endpoint: 169.254.170.2
    //   - EKS Pod Identity agent: 169.254.170.23, fd00:ec2::23
    if (host == "localhost" || host == "169.254.170.2" || host == "169.254.170.23" || host == "fd00:ec2::23" ||
        host == "::1") {
        return true;
    }
    auto ip = seastar::net::inet_address::parse_numerical(host);
    if (ip.has_value()) {
        if (ip->is_ipv4()) {
            // Check 127.0.0.0/8 loopback
            auto ipv4 = ip->as_ipv4_address();
            if ((static_cast<uint32_t>(ipv4.ip) & 0xFF000000U) == 0x7F000000U) {
                return true;
            }
        } else if (ip->is_ipv6()) {
            auto v6 = ip->as_ipv6_address();
            // Loopback ::1
            static constexpr std::array<uint8_t, 16> kLoopback6{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};
            // EKS Pod Identity fd00:ec2::23
            static constexpr std::array<uint8_t, 16> kEksPodId6{0xfd, 0x00, 0x0e, 0xc2, 0, 0, 0, 0,
                                                                0,    0,    0,    0,    0, 0, 0, 0x23};
            if (v6.bytes() == kLoopback6 || v6.bytes() == kEksPodId6) {
                return true;
            }
        }
    }
    return false;
}

AwsCredentialsProvider::AwsCredentialsProvider(AwsCredentialsOptions opts, seastar::abort_source* externalAbort)
    : opts_(std::move(opts)), externalAbort_(externalAbort) {
    if (opts_.provider.empty()) {
        opts_.provider = "auto";
    }
    if (!isValidCredentialProviderName(opts_.provider)) {
        throw std::invalid_argument("Invalid S3 credential_provider '" + opts_.provider +
                                    "' (expected 'auto', 'static', 'ecs', 'imds', or 'anonymous')");
    }
    if (opts_.provider == "ecs" || opts_.provider == "imds") {
        activeDynamicProvider_ = true;
    }
}

bool AwsCredentialsProvider::supportsRefresh() const noexcept {
    if (opts_.provider == "static" || opts_.provider == "anonymous") {
        return false;
    }
    if (hasCached_) {
        return activeDynamicProvider_;
    }
    if (activeDynamicProvider_) {
        return true;
    }
    // In "auto" mode before first resolution, refresh is supported unless static credentials are configured.
    return opts_.staticAccessKeyId.empty() && opts_.staticSecretAccessKey.empty();
}

std::optional<std::string> AwsCredentialsProvider::getEnvOrOverride(const std::optional<std::string>& ov,
                                                                    const char* envName) const {
    if (ov.has_value()) {
        if (ov->empty()) {
            return std::nullopt;
        }
        return *ov;
    }
    if (const char* v = std::getenv(envName); v != nullptr && v[0] != '\0') {
        return std::string(v);
    }
    return std::nullopt;
}

bool AwsCredentialsProvider::isImdsDisabled() const noexcept {
    if (opts_.imdsDisabledOverride.has_value()) {
        return *opts_.imdsDisabledOverride;
    }
    if (const char* v = std::getenv("AWS_EC2_METADATA_DISABLED"); v != nullptr) {
        std::string s(v);
        std::transform(s.begin(), s.end(), s.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return s == "true" || s == "1";
    }
    return false;
}

bool AwsCredentialsProvider::needsRefreshLocked() const noexcept {
    if (!hasCached_) {
        return true;
    }
    if (negativeCacheUntil_.has_value()) {
        return std::chrono::steady_clock::now() >= *negativeCacheUntil_;
    }
    if (!cached_.expiresAt.has_value()) {
        return false;
    }
    // If a recent proactive refresh failed while credentials are still unexpired, honor the
    // cooldown window so concurrent/subsequent calls don't storm a degraded metadata endpoint.
    if (nextProactiveRefreshAt_.has_value() && hasUnexpiredCachedLocked() &&
        std::chrono::steady_clock::now() < *nextProactiveRefreshAt_) {
        return false;
    }
    auto now = std::chrono::system_clock::now();
    return now + std::chrono::seconds(opts_.refreshBufferSec) >= *cached_.expiresAt;
}

bool AwsCredentialsProvider::hasUnexpiredCachedLocked() const noexcept {
    if (!hasCached_ || cached_.empty() || !cached_.expiresAt.has_value()) {
        return false;
    }
    return std::chrono::system_clock::now() < *cached_.expiresAt;
}

seastar::future<seastar::semaphore_units<>> AwsCredentialsProvider::acquireRefreshLock() {
    if (externalAbort_) {
        co_return co_await seastar::get_units(refreshSem_, 1, *externalAbort_);
    }
    co_return co_await seastar::get_units(refreshSem_, 1);
}

seastar::future<AwsCredentials> AwsCredentialsProvider::getCredentials(bool forceRefresh) {
    if (!forceRefresh && hasCached_ && !needsRefreshLocked()) {
        co_return cached_;
    }

    auto units = co_await acquireRefreshLock();
    if (!forceRefresh && hasCached_ && !needsRefreshLocked()) {
        co_return cached_;
    }

    try {
        FetchOutcome outcome = co_await fetchFreshCredentials();
        const bool sameAsPrevious =
            hasCached_ && !cached_.empty() && outcome.creds.accessKeyId == cached_.accessKeyId &&
            outcome.creds.secretAccessKey == cached_.secretAccessKey &&
            outcome.creds.sessionToken == cached_.sessionToken && outcome.creds.expiresAt == cached_.expiresAt;

        outcome.creds.generation = ++currentGeneration_;
        cached_ = outcome.creds;
        activeDynamicProvider_ = outcome.isDynamic;
        negativeCacheUntil_ = outcome.negativeCacheUntil;
        hasCached_ = true;

        // If ECS/IMDS returned identical still-unexpired credentials inside the refresh buffer
        // (e.g. clock skew or short-lived token not yet rotated), apply a cooldown so we don't
        // hammer the metadata endpoint on every S3 request.
        if (!forceRefresh && sameAsPrevious && hasUnexpiredCachedLocked() &&
            std::chrono::system_clock::now() + std::chrono::seconds(opts_.refreshBufferSec) >= *cached_.expiresAt) {
            nextProactiveRefreshAt_ =
                std::chrono::steady_clock::now() + std::chrono::seconds(opts_.staleRetryCooldownSec);
        } else {
            nextProactiveRefreshAt_.reset();
        }
        co_return cached_;
    } catch (const std::exception& e) {
        if (externalAbort_ && externalAbort_->abort_requested()) {
            throw;
        }
        // Stale-while-valid resilience: if a proactive refresh fails during a transient
        // metadata outage while our cached credentials are still unexpired, continue using them
        // and apply a cooldown so we don't hammer the degraded metadata service on every S3 call.
        if (!forceRefresh && hasUnexpiredCachedLocked()) {
            nextProactiveRefreshAt_ =
                std::chrono::steady_clock::now() + std::chrono::seconds(opts_.staleRetryCooldownSec);
            timestar::backup_log.warn(
                "Proactive AWS credential refresh failed ({}); continuing with unexpired cached credentials for {}s",
                e.what(), opts_.staleRetryCooldownSec);
            co_return cached_;
        }
        throw;
    }
}

seastar::future<AwsCredentials> AwsCredentialsProvider::refreshIfStale(uint64_t failedGeneration) {
    auto units = co_await acquireRefreshLock();
    if (hasCached_ && currentGeneration_ != failedGeneration) {
        co_return cached_;
    }
    FetchOutcome outcome = co_await fetchFreshCredentials();
    outcome.creds.generation = ++currentGeneration_;
    cached_ = outcome.creds;
    activeDynamicProvider_ = outcome.isDynamic;
    negativeCacheUntil_ = outcome.negativeCacheUntil;
    nextProactiveRefreshAt_.reset();
    hasCached_ = true;
    co_return cached_;
}

seastar::future<AwsCredentialsProvider::FetchOutcome> AwsCredentialsProvider::fetchFreshCredentials() {
    if (opts_.provider == "anonymous") {
        co_return FetchOutcome{.creds = AwsCredentials{}, .isDynamic = false, .negativeCacheUntil = std::nullopt};
    }

    const bool hasStatic = !opts_.staticAccessKeyId.empty() || !opts_.staticSecretAccessKey.empty();
    if (opts_.provider == "static") {
        if (opts_.staticAccessKeyId.empty() || opts_.staticSecretAccessKey.empty()) {
            throw std::runtime_error(
                "S3 credential_provider='static' requires both access_key_id and secret_access_key");
        }
        co_return FetchOutcome{
            .creds =
                AwsCredentials{
                    .accessKeyId = opts_.staticAccessKeyId,
                    .secretAccessKey = opts_.staticSecretAccessKey,
                    .sessionToken = opts_.staticSessionToken,
                    .expiresAt = std::nullopt,
                },
            .isDynamic = false,
            .negativeCacheUntil = std::nullopt,
        };
    }

    if (opts_.provider == "ecs") {
        auto creds = co_await fetchEcsCredentials();
        co_return FetchOutcome{.creds = std::move(creds), .isDynamic = true, .negativeCacheUntil = std::nullopt};
    }

    if (opts_.provider == "imds") {
        if (isImdsDisabled()) {
            throw std::runtime_error("S3 credential_provider='imds' but AWS_EC2_METADATA_DISABLED is true");
        }
        auto creds = co_await fetchImdsV2Credentials();
        co_return FetchOutcome{.creds = std::move(creds), .isDynamic = true, .negativeCacheUntil = std::nullopt};
    }

    // "auto" credential provider chain:
    // 1. Explicit/static credentials (TOML, per-request, TIMESTAR_BACKUP_S3_*, AWS_ACCESS_KEY_ID)
    if (hasStatic) {
        if (opts_.staticAccessKeyId.empty() || opts_.staticSecretAccessKey.empty()) {
            throw std::runtime_error("Both access_key_id and secret_access_key must be set for static S3 credentials");
        }
        co_return FetchOutcome{
            .creds =
                AwsCredentials{
                    .accessKeyId = opts_.staticAccessKeyId,
                    .secretAccessKey = opts_.staticSecretAccessKey,
                    .sessionToken = opts_.staticSessionToken,
                    .expiresAt = std::nullopt,
                },
            .isDynamic = false,
            .negativeCacheUntil = std::nullopt,
        };
    }

    // 2. ECS Task Role / EKS Pod Identity container credentials
    auto relUri = getEnvOrOverride(opts_.ecsRelativeUriOverride, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
    auto fullUri = getEnvOrOverride(opts_.ecsFullUriOverride, "AWS_CONTAINER_CREDENTIALS_FULL_URI");
    if (relUri.has_value() || fullUri.has_value()) {
        auto creds = co_await fetchEcsCredentials();
        co_return FetchOutcome{.creds = std::move(creds), .isDynamic = true, .negativeCacheUntil = std::nullopt};
    }

    // 3. EC2 IMDSv2 fallback (if not disabled)
    if (!isImdsDisabled()) {
        try {
            AwsCredentials imdsCreds = co_await fetchImdsV2Credentials();
            co_return FetchOutcome{
                .creds = std::move(imdsCreds), .isDynamic = true, .negativeCacheUntil = std::nullopt};
        } catch (const std::exception& e) {
            // Never swallow shutdown abort, and never downgrade an already-working EC2 IMDS
            // role to anonymous on a transient refresh blip (let stale-while-valid handle it!).
            if ((externalAbort_ && externalAbort_->abort_requested()) || activeDynamicProvider_) {
                throw;
            }
            timestar::backup_log.debug("AWS IMDSv2 credentials unavailable ({}); falling back to unsigned S3 requests",
                                       e.what());
        }
    }

    // 4. Fallback to anonymous (unsigned requests); negative-cache for 60s to avoid re-probing IMDS.
    co_return FetchOutcome{
        .creds = AwsCredentials{},
        .isDynamic = false,
        .negativeCacheUntil = std::chrono::steady_clock::now() + std::chrono::seconds(60),
    };
}

seastar::future<seastar::shared_ptr<seastar::tls::certificate_credentials>>
AwsCredentialsProvider::getOrCreateTlsCreds() {
    if (!cachedTlsCreds_) {
        auto creds = seastar::make_shared<seastar::tls::certificate_credentials>();
        if (opts_.verifyTls) {
            co_await creds->set_system_trust();
        } else {
            creds->set_enable_certificate_verification(false);
        }
        cachedTlsCreds_ = std::move(creds);
    }
    co_return cachedTlsCreds_;
}

seastar::future<AwsCredentials> AwsCredentialsProvider::fetchEcsCredentials() {
    auto relUri = getEnvOrOverride(opts_.ecsRelativeUriOverride, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
    auto fullUri = getEnvOrOverride(opts_.ecsFullUriOverride, "AWS_CONTAINER_CREDENTIALS_FULL_URI");

    std::string targetUrl;
    std::vector<std::pair<std::string, std::string>> headers;

    if (relUri.has_value()) {
        if (containsControlOrWhitespace(*relUri) || relUri->starts_with("//") ||
            relUri->find('@') != std::string::npos) {
            throw std::runtime_error("Refusing malformed AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
        }
        std::string base = opts_.ecsBaseUrl.empty() ? "http://169.254.170.2" : stripTrailingSlashes(opts_.ecsBaseUrl);
        if (!relUri->starts_with("/")) {
            targetUrl = base + "/" + *relUri;
        } else {
            targetUrl = base + *relUri;
        }
    } else if (fullUri.has_value()) {
        if (!isAllowedContainerCredentialsUri(*fullUri)) {
            throw std::runtime_error(
                "Refusing AWS_CONTAINER_CREDENTIALS_FULL_URI: must be https:// or loopback/ECS link-local");
        }
        targetUrl = *fullUri;

        // AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE takes precedence over AWS_CONTAINER_AUTHORIZATION_TOKEN
        // and is re-read on every refresh because EKS Pod Identity rotates the token file.
        auto tokenFile = getEnvOrOverride(opts_.ecsAuthTokenFileOverride, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE");
        if (tokenFile.has_value()) {
            std::string rawToken = co_await readTextFileAsync(*tokenFile);
            std::string authToken = trimWhitespace(rawToken);
            if (authToken.empty()) {
                throw std::runtime_error("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE is empty");
            }
            if (containsHeaderInjectionChars(authToken)) {
                throw std::runtime_error("AWS container authorization token file contains invalid control characters");
            }
            headers.emplace_back("Authorization", std::move(authToken));
        } else {
            auto authToken = getEnvOrOverride(opts_.ecsAuthTokenOverride, "AWS_CONTAINER_AUTHORIZATION_TOKEN");
            if (authToken.has_value()) {
                if (containsHeaderInjectionChars(*authToken)) {
                    throw std::runtime_error("AWS_CONTAINER_AUTHORIZATION_TOKEN contains invalid control characters");
                }
                headers.emplace_back("Authorization", *authToken);
            }
        }
    } else {
        throw std::runtime_error(
            "ECS credentials requested but neither AWS_CONTAINER_CREDENTIALS_RELATIVE_URI nor "
            "AWS_CONTAINER_CREDENTIALS_FULL_URI is set");
    }

    seastar::shared_ptr<seastar::tls::certificate_credentials> tlsCreds;
    if (targetUrl.starts_with("https://")) {
        tlsCreds = co_await getOrCreateTlsCreds();
    }

    auto resp = co_await fetchMetadataHttpWithRetry("GET", targetUrl, std::move(headers), std::move(tlsCreds),
                                                    opts_.ecsTimeoutMs, opts_.metadataMaxRetries, externalAbort_);
    if (resp.status != seastar::http::reply::status_type::ok) {
        throw std::runtime_error("ECS container credentials endpoint returned HTTP " +
                                 std::to_string(static_cast<int>(resp.status)));
    }
    ++fetchCount_;
    AwsCredentials creds = parseMetadataCredentialsJson(resp.body, "ECS");
    timestar::backup_log.info("Loaded temporary AWS credentials from ECS/container provider (key={}...)",
                              creds.accessKeyId.substr(0, std::min<size_t>(4, creds.accessKeyId.size())));
    co_return creds;
}

std::string AwsCredentialsProvider::resolveImdsBaseUrl() const {
    if (!opts_.imdsBaseUrl.empty()) {
        return stripTrailingSlashes(opts_.imdsBaseUrl);
    }
    if (const char* ep = std::getenv("AWS_EC2_METADATA_SERVICE_ENDPOINT"); ep != nullptr && ep[0] != '\0') {
        return stripTrailingSlashes(std::string(ep));
    }
    if (const char* mode = std::getenv("AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE"); mode != nullptr && mode[0] != '\0') {
        std::string m(mode);
        std::transform(m.begin(), m.end(), m.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (m == "ipv6") {
            return "http://[fd00:ec2::254]";
        }
    }
    return "http://169.254.169.254";
}

seastar::future<AwsCredentials> AwsCredentialsProvider::fetchImdsV2Credentials() {
    const std::string base = resolveImdsBaseUrl();
    seastar::shared_ptr<seastar::tls::certificate_credentials> tlsCreds;
    if (base.starts_with("https://")) {
        tlsCreds = co_await getOrCreateTlsCreds();
    }

    // Step 1: Acquire IMDSv2 session token
    auto tokenResp = co_await fetchMetadataHttpWithRetry("PUT", base + "/latest/api/token",
                                                         {{"X-aws-ec2-metadata-token-ttl-seconds", "21600"}}, tlsCreds,
                                                         opts_.imdsTimeoutMs, opts_.metadataMaxRetries, externalAbort_);
    if (tokenResp.status != seastar::http::reply::status_type::ok || tokenResp.body.empty()) {
        throw std::runtime_error("EC2 IMDSv2 token request failed with HTTP " +
                                 std::to_string(static_cast<int>(tokenResp.status)));
    }
    const std::string imdsToken = trimWhitespace(tokenResp.body);
    if (imdsToken.empty() || containsHeaderInjectionChars(imdsToken)) {
        throw std::runtime_error("EC2 IMDSv2 returned empty or malformed session token");
    }

    // Step 2: Query attached IAM instance profile role name (first non-empty line)
    auto roleResp = co_await fetchMetadataHttpWithRetry("GET", base + "/latest/meta-data/iam/security-credentials/",
                                                        {{"X-aws-ec2-metadata-token", imdsToken}}, tlsCreds,
                                                        opts_.imdsTimeoutMs, opts_.metadataMaxRetries, externalAbort_);
    if (roleResp.status != seastar::http::reply::status_type::ok) {
        throw std::runtime_error("EC2 IMDSv2 role lookup failed with HTTP " +
                                 std::to_string(static_cast<int>(roleResp.status)));
    }
    std::string roleName;
    std::string_view roleBody(roleResp.body);
    while (!roleBody.empty()) {
        auto nl = roleBody.find_first_of("\r\n");
        std::string_view line = (nl == std::string_view::npos) ? roleBody : roleBody.substr(0, nl);
        std::string trimmed = trimWhitespace(line);
        if (!trimmed.empty()) {
            roleName = std::move(trimmed);
            break;
        }
        if (nl == std::string_view::npos) {
            break;
        }
        roleBody.remove_prefix(nl + 1);
    }
    if (roleName.empty() || roleName == "." || roleName == ".." || roleName.find('/') != std::string::npos ||
        containsHeaderInjectionChars(roleName)) {
        throw std::runtime_error("EC2 IMDSv2 returned empty or invalid IAM role name");
    }

    // Step 3: Fetch temporary credentials for the IAM role
    auto credsResp = co_await fetchMetadataHttpWithRetry(
        "GET", base + "/latest/meta-data/iam/security-credentials/" + uriEncode(roleName, true),
        {{"X-aws-ec2-metadata-token", imdsToken}}, std::move(tlsCreds), opts_.imdsTimeoutMs, opts_.metadataMaxRetries,
        externalAbort_);
    if (credsResp.status != seastar::http::reply::status_type::ok) {
        throw std::runtime_error("EC2 IMDSv2 credentials fetch for role '" + roleName + "' failed with HTTP " +
                                 std::to_string(static_cast<int>(credsResp.status)));
    }
    ++fetchCount_;
    AwsCredentials creds = parseMetadataCredentialsJson(credsResp.body, "IMDSv2");
    timestar::backup_log.info("Loaded temporary AWS credentials from EC2 IMDSv2 role '{}' (key={}...)", roleName,
                              creds.accessKeyId.substr(0, std::min<size_t>(4, creds.accessKeyId.size())));
    co_return creds;
}

}  // namespace timestar::backup
