#include "backup/aws_credentials.hpp"
#include "backup/s3_client.hpp"
#include "backup/s3_sigv4.hpp"
#include "backup/snapshot_io.hpp"
#include "backup/snapshot_manager.hpp"
#include "config/timestar_config.hpp"
#include "core/engine.hpp"
#include "core/placement_table.hpp"
#include "docstore/doc_store.hpp"
#include "http/http_backup_handler.hpp"
#include "http/request_body.hpp"
#include "shard_count.hpp"

#include <glaze/json.hpp>

#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sleep.hh>
#include <seastar/http/function_handlers.hh>
#include <seastar/http/httpd.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/defer.hh>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using namespace timestar;
using namespace timestar::backup;

namespace {

uint16_t pickFreeLoopbackPort() {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        throw std::runtime_error("socket() failed");
    }
    int opt = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        throw std::runtime_error("bind() failed");
    }
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) {
        ::close(fd);
        throw std::runtime_error("getsockname() failed");
    }
    uint16_t port = ntohs(addr.sin_port);
    ::close(fd);
    return port;
}

std::string makeUniqueTempDir(const std::string& tag) {
    static std::atomic<uint64_t> counter{0};
    auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    std::string dir =
        "/tmp/timestar_backup_test_" + tag + "_" + std::to_string(now) + "_" + std::to_string(counter.fetch_add(1));
    fs::create_directories(dir);
    return dir;
}

// Scoped helper that overrides global TimestarConfig and restores it on exit.
struct ScopedGlobalConfig {
    TimestarConfig saved;
    explicit ScopedGlobalConfig(const TimestarConfig& next) : saved(timestar::config()) {
        timestar::setGlobalConfig(next);
    }
    ~ScopedGlobalConfig() { timestar::setGlobalConfig(saved); }
};

// Minimal in-process Seastar S3 mock server supporting:
//   - Path-style URLs: /<bucket>/<key> and /<bucket>?list-type=2&prefix=...
//   - SigV4 header verification (Authorization, x-amz-date, x-amz-content-sha256)
//   - HEAD, GET, PUT, DELETE
//   - S3 Multipart Upload (POST ?uploads, PUT ?partNumber=N&uploadId=ID, POST ?uploadId=ID, DELETE ?uploadId=ID)
//   - Paginated ListObjectsV2 (configurable listPageSize)
//   - Fault injection (failNextRequestsWith503)
class MockS3Server {
public:
    std::map<std::string, std::string> objects;  // key -> body (within single bucket)
    std::map<std::string, std::map<int, std::string>> multipartUploads;
    uint64_t nextUploadSeq = 1;

    std::string expectedBucket = "test-bucket";
    std::string expectedAccessKey = "AKIAIOSFODNN7EXAMPLE";
    std::string expectedSessionToken;
    std::string expiredAccessKey;  // If non-empty, requests signed with this key get 400 ExpiredToken
    size_t listPageSize = 1000;
    int failNextRequestsWith503 = 0;
    bool permanent500 = false;
    uint32_t artificialPutDelayMs = 0;

    uint64_t headCount = 0;
    uint64_t putCount = 0;
    uint64_t getCount = 0;
    uint64_t deleteCount = 0;
    uint64_t listCount = 0;
    uint64_t multipartInitCount = 0;
    uint64_t multipartPartCount = 0;
    uint64_t multipartCompleteCount = 0;
    uint64_t multipartAbortCount = 0;
    uint64_t authErrors = 0;

    seastar::future<> start() {
        port_ = pickFreeLoopbackPort();
        server_ = std::make_unique<seastar::httpd::http_server>("mock_s3");
        server_->set_content_length_limit(64ULL * 1024 * 1024);
        server_->set_content_streaming(true);
        installRoutes(server_->_routes);
        seastar::listen_options lo;
        lo.reuse_address = true;
        lo.lba = seastar::server_socket::load_balancing_algorithm::fixed;
        lo.fixed_cpu = seastar::this_shard_id();
        co_await server_->listen(seastar::socket_address(seastar::net::inet_address("127.0.0.1"), port_), lo);
    }

    seastar::future<> stop() {
        if (!stopAbort_.abort_requested()) {
            stopAbort_.request_abort();
        }
        if (server_) {
            co_await server_->stop();
            server_.reset();
        }
    }

    std::string endpointUrl() const { return "http://127.0.0.1:" + std::to_string(port_); }

    BackupS3Config makeS3Config(const std::string& prefix = "timestar-backups") const {
        BackupS3Config cfg;
        cfg.bucket = expectedBucket;
        cfg.prefix = prefix;
        cfg.region = "us-east-1";
        cfg.endpoint = endpointUrl();
        cfg.access_key_id = expectedAccessKey;
        cfg.secret_access_key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        cfg.session_token = expectedSessionToken;
        cfg.path_style = true;
        cfg.verify_tls = false;
        cfg.max_concurrency = 4;
        cfg.max_retries = 3;
        return cfg;
    }

private:
    bool verifySigV4Headers(const seastar::http::request& req) {
        auto auth = req.get_header("Authorization");
        auto date = req.get_header("x-amz-date");
        auto hash = req.get_header("x-amz-content-sha256");
        if (date.empty() || hash.empty()) {
            ++authErrors;
            return false;
        }
        if (!expectedAccessKey.empty()) {
            std::string prefix = "AWS4-HMAC-SHA256 Credential=" + expectedAccessKey + "/";
            if (!std::string_view(auth.data(), auth.size()).starts_with(prefix)) {
                ++authErrors;
                return false;
            }
        }
        if (!expectedSessionToken.empty()) {
            if (req.get_header("x-amz-security-token") != expectedSessionToken) {
                ++authErrors;
                return false;
            }
        }
        return true;
    }

    std::string extractKey(const seastar::http::request& req) const {
        auto raw = req.get_path_param("key");
        if (raw.empty()) {
            return {};
        }
        std::string k(raw.data(), raw.size());
        while (!k.empty() && k.front() == '/') {
            k.erase(k.begin());
        }
        return k;
    }

    static std::string xmlEscape(std::string_view in) {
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
                case '"':
                    out += "&quot;";
                    break;
                default:
                    out.push_back(c);
                    break;
            }
        }
        return out;
    }

    seastar::future<std::unique_ptr<seastar::http::reply>> handleRequest(std::unique_ptr<seastar::http::request> req,
                                                                         std::unique_ptr<seastar::http::reply> rep) {
        // Always consume request body so HTTP/1.1 keep-alive stays synchronized.
        seastar::sstring body;
        if (req->content_stream) {
            (void)co_await timestar::http::readRequestBody(*req, 64ULL * 1024 * 1024, body);
        }

        if (permanent500) {
            rep->set_status(seastar::http::reply::status_type::internal_server_error);
            rep->_content = "<Error><Code>InternalError</Code><Message>Injected permanent 500</Message></Error>";
            rep->set_content_type("application/xml");
            co_return rep;
        }

        if (failNextRequestsWith503 > 0) {
            --failNextRequestsWith503;
            rep->set_status(seastar::http::reply::status_type::service_unavailable);
            rep->_content = "<Error><Code>SlowDown</Code><Message>Injected 503</Message></Error>";
            rep->set_content_type("application/xml");
            co_return rep;
        }

        if (artificialPutDelayMs > 0 && req->_method == "PUT") {
            try {
                co_await seastar::sleep_abortable(std::chrono::milliseconds(artificialPutDelayMs), stopAbort_);
            } catch (const seastar::sleep_aborted&) {
                rep->set_status(seastar::http::reply::status_type::service_unavailable);
                co_return rep;
            }
        }

        if (!expiredAccessKey.empty()) {
            auto auth = req->get_header("Authorization");
            std::string expiredPrefix = "AWS4-HMAC-SHA256 Credential=" + expiredAccessKey + "/";
            if (std::string_view(auth.data(), auth.size()).starts_with(expiredPrefix)) {
                rep->set_status(seastar::http::reply::status_type::bad_request);
                rep->_content =
                    "<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>";
                rep->set_content_type("application/xml");
                co_return rep;
            }
        }

        if (!verifySigV4Headers(*req)) {
            rep->set_status(seastar::http::reply::status_type::forbidden);
            rep->_content = "<Error><Code>SignatureDoesNotMatch</Code></Error>";
            rep->set_content_type("application/xml");
            co_return rep;
        }

        const std::string method(req->_method.data(), req->_method.size());
        const std::string key = extractKey(*req);

        // ListObjectsV2: GET /<bucket>?list-type=2
        if (method == "GET" && req->has_query_param("list-type")) {
            ++listCount;
            std::string prefix = std::string(req->get_query_param("prefix"));
            std::string token = std::string(req->get_query_param("continuation-token"));
            size_t startIdx = token.empty() ? 0 : static_cast<size_t>(std::stoull(token));

            std::vector<std::string> matched;
            for (const auto& [k, v] : objects) {
                if (k.starts_with(prefix)) {
                    matched.push_back(k);
                }
            }

            size_t endIdx = std::min(matched.size(), startIdx + listPageSize);
            bool truncated = endIdx < matched.size();

            std::string xml = "<ListBucketResult>";
            xml += std::string("<IsTruncated>") + (truncated ? "true" : "false") + "</IsTruncated>";
            if (truncated) {
                xml += "<NextContinuationToken>" + std::to_string(endIdx) + "</NextContinuationToken>";
            }
            for (size_t i = startIdx; i < endIdx; ++i) {
                xml += "<Contents><Key>" + xmlEscape(matched[i]) + "</Key></Contents>";
            }
            xml += "</ListBucketResult>";

            rep->set_status(seastar::http::reply::status_type::ok);
            rep->_content = seastar::sstring(xml);
            rep->set_content_type("application/xml");
            co_return rep;
        }

        if (method == "HEAD") {
            ++headCount;
            auto it = objects.find(key);
            if (it == objects.end()) {
                rep->set_status(seastar::http::reply::status_type::not_found);
            } else {
                rep->set_status(seastar::http::reply::status_type::ok);
                rep->_headers["Content-Length"] = std::to_string(it->second.size());
            }
            co_return rep;
        }

        if (method == "GET") {
            ++getCount;
            auto it = objects.find(key);
            if (it == objects.end()) {
                rep->set_status(seastar::http::reply::status_type::not_found);
                rep->_content = "<Error><Code>NoSuchKey</Code></Error>";
                rep->set_content_type("application/xml");
            } else {
                rep->set_status(seastar::http::reply::status_type::ok);
                rep->_content = seastar::sstring(it->second.data(), it->second.size());
                rep->set_content_type("application/octet-stream");
            }
            co_return rep;
        }

        if (method == "POST") {
            if (req->has_query_param("uploads")) {
                ++multipartInitCount;
                std::string uploadId = "upload-" + std::to_string(nextUploadSeq++);
                multipartUploads[uploadId] = {};
                rep->set_status(seastar::http::reply::status_type::ok);
                rep->_content = seastar::sstring("<InitiateMultipartUploadResult><UploadId>" + uploadId +
                                                 "</UploadId></InitiateMultipartUploadResult>");
                rep->set_content_type("application/xml");
                co_return rep;
            }
            if (req->has_query_param("uploadId")) {
                ++multipartCompleteCount;
                std::string uploadId = std::string(req->get_query_param("uploadId"));
                auto it = multipartUploads.find(uploadId);
                if (it == multipartUploads.end()) {
                    rep->set_status(seastar::http::reply::status_type::not_found);
                    rep->_content = "<Error><Code>NoSuchUpload</Code></Error>";
                    co_return rep;
                }
                std::string assembled;
                for (const auto& [partNum, partBytes] : it->second) {
                    (void)partNum;
                    assembled.append(partBytes);
                }
                objects[key] = std::move(assembled);
                multipartUploads.erase(it);
                rep->set_status(seastar::http::reply::status_type::ok);
                rep->_content =
                    "<CompleteMultipartUploadResult><ETag>\"multipart\"</ETag></CompleteMultipartUploadResult>";
                rep->set_content_type("application/xml");
                co_return rep;
            }
        }

        if (method == "PUT") {
            // Verify x-amz-content-sha256 matches actual body bytes!
            std::string bodyStr(body.data(), body.size());
            std::string computedHash = Sha256::hashHex(bodyStr);
            if (req->get_header("x-amz-content-sha256") != computedHash) {
                rep->set_status(seastar::http::reply::status_type::bad_request);
                rep->_content = "<Error><Code>XAmzContentSHA256Mismatch</Code></Error>";
                rep->set_content_type("application/xml");
                co_return rep;
            }

            if (req->has_query_param("uploadId") && req->has_query_param("partNumber")) {
                ++multipartPartCount;
                std::string uploadId = std::string(req->get_query_param("uploadId"));
                int partNum = std::stoi(std::string(req->get_query_param("partNumber")));
                multipartUploads[uploadId][partNum] = std::move(bodyStr);
                rep->set_status(seastar::http::reply::status_type::ok);
                rep->_headers["ETag"] = seastar::sstring("\"" + computedHash.substr(0, 32) + "\"");
                co_return rep;
            }

            ++putCount;
            objects[key] = std::move(bodyStr);
            rep->set_status(seastar::http::reply::status_type::ok);
            rep->_headers["ETag"] = seastar::sstring("\"" + computedHash.substr(0, 32) + "\"");
            co_return rep;
        }

        if (method == "DELETE") {
            if (req->has_query_param("uploadId")) {
                ++multipartAbortCount;
                multipartUploads.erase(std::string(req->get_query_param("uploadId")));
                rep->set_status(seastar::http::reply::status_type::no_content);
                co_return rep;
            }
            ++deleteCount;
            objects.erase(key);
            rep->set_status(seastar::http::reply::status_type::no_content);
            co_return rep;
        }

        rep->set_status(seastar::http::reply::status_type::bad_request);
        co_return rep;
    }

    class RouteHandler final : public seastar::httpd::handler_base {
    public:
        explicit RouteHandler(MockS3Server* owner) : owner_(owner) {}
        seastar::future<std::unique_ptr<seastar::http::reply>> handle(
            const seastar::sstring& /*path*/, std::unique_ptr<seastar::http::request> req,
            std::unique_ptr<seastar::http::reply> rep) override {
            return owner_->handleRequest(std::move(req), std::move(rep));
        }

    private:
        MockS3Server* owner_;
    };

    void installRoutes(seastar::httpd::routes& r) {
        using op = seastar::httpd::operation_type;
        const std::string bucketPath = "/" + expectedBucket;
        for (op m : {op::GET, op::HEAD, op::PUT, op::POST, op::DELETE}) {
            r.add(m, seastar::httpd::url(bucketPath), new RouteHandler(this));
            r.add(m, seastar::httpd::url(bucketPath).remainder("key"), new RouteHandler(this));
        }
    }

    uint16_t port_ = 0;
    std::unique_ptr<seastar::httpd::http_server> server_;
    seastar::abort_source stopAbort_;
};

}  // namespace

// =============================================================================
// 1. Cryptographic & AWS SigV4 Unit Tests
// =============================================================================

TEST(BackupS3SigV4Test, Sha256StandardVectorsAndStreaming) {
    EXPECT_EQ(Sha256::hashHex(""), Sha256::kEmptyHex);
    EXPECT_EQ(Sha256::hashHex("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    EXPECT_EQ(Sha256::hashHex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
              "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");

    // Streaming chunked update must match one-shot digest across block boundaries.
    std::string payload(5000, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 31 + 17) & 0xFF);
    }
    Sha256 streamHasher;
    for (size_t pos = 0; pos < payload.size(); pos += 137) {
        size_t len = std::min<size_t>(137, payload.size() - pos);
        streamHasher.update(payload.data() + pos, len);
    }
    EXPECT_EQ(streamHasher.finalHex(), Sha256::hashHex(payload));
}

TEST(BackupS3SigV4Test, HmacSha256Rfc4231Vector) {
    // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
    auto mac = hmacSha256("Jefe", "what do ya want for nothing?");
    EXPECT_EQ(Sha256::hexEncode(mac.data(), mac.size()),
              "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
}

TEST(BackupS3SigV4Test, AwsSigV4OfficialS3Vector) {
    // Official AWS SigV4 S3 Example: GET /test.txt on examplebucket.s3.amazonaws.com
    // Using empty payload hash and fixed date 20130524T000000Z.
    auto sig =
        signS3Request("GET", "/test.txt", "", "examplebucket.s3.amazonaws.com", Sha256::kEmptyHex, "us-east-1",
                      "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "", "20130524T000000Z");

    EXPECT_EQ(sig.amzDate, "20130524T000000Z");
    EXPECT_EQ(sig.payloadHash, Sha256::kEmptyHex);
    // Verify exact Authorization header structure and deterministic SigV4 signature
    // (cross-checked against Python hashlib/hmac AWS SigV4 reference calculation).
    EXPECT_EQ(sig.authorization,
              "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, "
              "SignedHeaders=host;x-amz-content-sha256;x-amz-date, "
              "Signature=df548e2ce037944d03f3e68682813b093763996d597cf890ca3d9037fd231eb4");
}

TEST(BackupS3SigV4Test, UriEncodeAndCanonicalQuery) {
    EXPECT_EQ(uriEncode("a/b c~1-_.2", true), "a%2Fb%20c~1-_.2");
    EXPECT_EQ(uriEncode("a/b c~1-_.2", false), "a/b%20c~1-_.2");

    std::vector<std::pair<std::string, std::string>> params = {
        {"prefix", "timestar/snapshots/"},
        {"list-type", "2"},
        {"uploads", ""},
    };
    EXPECT_EQ(canonicalQueryString(params), "list-type=2&prefix=timestar%2Fsnapshots%2F&uploads=");
}

TEST(BackupS3SigV4Test, EndpointResolutionAndPathValidation) {
    {
        BackupS3Config cfg;
        cfg.bucket = "my-backups";
        cfg.region = "ap-southeast-2";
        auto ep = resolveS3Endpoint(cfg);
        EXPECT_TRUE(ep.useTls);
        EXPECT_EQ(ep.port, 443);
        EXPECT_FALSE(ep.usePathStyle);
        EXPECT_EQ(ep.host, "my-backups.s3.ap-southeast-2.amazonaws.com");
        EXPECT_EQ(ep.hostHeader, "my-backups.s3.ap-southeast-2.amazonaws.com");
    }
    {
        BackupS3Config cfg;
        cfg.bucket = "my.dotted.bucket";
        cfg.region = "us-east-1";
        auto ep = resolveS3Endpoint(cfg);
        EXPECT_TRUE(ep.usePathStyle);
        EXPECT_EQ(ep.host, "s3.us-east-1.amazonaws.com");
    }
    {
        BackupS3Config cfg;
        cfg.bucket = "local";
        cfg.endpoint = "http://127.0.0.1:9000/";
        auto ep = resolveS3Endpoint(cfg);
        EXPECT_FALSE(ep.useTls);
        EXPECT_EQ(ep.port, 9000);
        EXPECT_EQ(ep.host, "127.0.0.1");
        EXPECT_EQ(ep.hostHeader, "127.0.0.1:9000");
        EXPECT_TRUE(ep.usePathStyle);
    }

    EXPECT_TRUE(SnapshotManager::isValidSnapshotId("20261214T120000Z-a1b2c3d4"));
    EXPECT_FALSE(SnapshotManager::isValidSnapshotId(""));
    EXPECT_FALSE(SnapshotManager::isValidSnapshotId(".."));
    EXPECT_FALSE(SnapshotManager::isValidSnapshotId("foo/../bar"));
    EXPECT_FALSE(SnapshotManager::isValidSnapshotId("foo/bar"));

    EXPECT_TRUE(SnapshotManager::isSafeRelativePath("shard_0/tsm/0_1.tsm"));
    EXPECT_FALSE(SnapshotManager::isSafeRelativePath("/etc/passwd"));
    EXPECT_FALSE(SnapshotManager::isSafeRelativePath("shard_0/../secret"));
    EXPECT_FALSE(SnapshotManager::isSafeRelativePath(""));
}

TEST(BackupS3SigV4Test, TomlConfigRoundTripAndDumpDefault) {
    std::string dumped = timestar::dumpDefaultConfig();
    EXPECT_NE(dumped.find("[backup]"), std::string::npos);
    EXPECT_NE(dumped.find("[backup.s3]"), std::string::npos);

    const std::string tmpDir = makeUniqueTempDir("toml_cfg");
    auto clean = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(tmpDir, ec);
    });
    const std::string cfgPath = tmpDir + "/timestar.toml";
    const std::string toml = R"(
[backup]
snapshot_dir = "/var/tmp/snaps"
delete_local_after_upload = false
scheduled_interval_seconds = 1800
scheduled_retain_local = 3

[backup.s3]
bucket = "my-toml-bucket"
prefix = "prod/ts"
region = "eu-west-1"
endpoint = "http://minio:9000"
access_key_id = "AKIA_TOML"
secret_access_key = "SECRET_TOML"
path_style = true
verify_tls = false
max_concurrency = 6
max_retries = 5
multipart_threshold_bytes = 16777216
multipart_part_bytes = 5242880
)";
    writeFileAtomicDma(cfgPath, toml).get();

    TimestarConfig loaded = timestar::loadConfigFile(cfgPath);
    EXPECT_EQ(loaded.backup.snapshot_dir, "/var/tmp/snaps");
    EXPECT_FALSE(loaded.backup.delete_local_after_upload);
    EXPECT_EQ(loaded.backup.scheduled_interval_seconds, 1800u);
    EXPECT_EQ(loaded.backup.scheduled_retain_local, 3u);
    EXPECT_EQ(loaded.backup.s3.bucket, "my-toml-bucket");
    EXPECT_EQ(loaded.backup.s3.prefix, "prod/ts");
    EXPECT_EQ(loaded.backup.s3.region, "eu-west-1");
    EXPECT_EQ(loaded.backup.s3.endpoint, "http://minio:9000");
    EXPECT_EQ(loaded.backup.s3.access_key_id, "AKIA_TOML");
    EXPECT_EQ(loaded.backup.s3.secret_access_key, "SECRET_TOML");
    EXPECT_TRUE(loaded.backup.s3.path_style);
    EXPECT_FALSE(loaded.backup.s3.verify_tls);
    EXPECT_EQ(loaded.backup.s3.max_concurrency, 6u);
    EXPECT_EQ(loaded.backup.s3.max_retries, 5u);
    EXPECT_EQ(loaded.backup.s3.multipart_threshold_bytes, 16777216u);
    EXPECT_EQ(loaded.backup.s3.multipart_part_bytes, 5242880u);
}

// =============================================================================
// 2. S3Client Protocol Tests (Single PUT, Multipart Upload, Pagination, Retries)
// =============================================================================

TEST(BackupS3ClientTest, PutHeadGetListDeleteMultipartAndRetries) {
    MockS3Server mock;
    mock.listPageSize = 2;  // Force multi-page ListObjectsV2 pagination!
    mock.expectedSessionToken = "test-sts-token-123";
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    std::string tmpDir = makeUniqueTempDir("client");
    auto cleanTmp = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(tmpDir, ec);
    });

    BackupS3Config cfg = mock.makeS3Config("unit-prefix");
    cfg.multipart_threshold_bytes = 64 * 1024;  // 64 KiB threshold to trigger multipart in test
    cfg.multipart_part_bytes = 64 * 1024;

    S3Client client(cfg);
    client.init().get();
    auto closeClient = seastar::defer([&]() noexcept {
        try {
            client.close().get();
        } catch (...) {}
    });

    // Single PUT / HEAD / GET
    EXPECT_FALSE(client.headObject("unit-prefix/a.txt").get());
    client.putBytes("unit-prefix/a.txt", "hello-timestar", "text/plain").get();
    EXPECT_TRUE(client.headObject("unit-prefix/a.txt").get());
    EXPECT_EQ(client.getBytes("unit-prefix/a.txt").get(), "hello-timestar");

    // Transient 503 retry recovery
    mock.failNextRequestsWith503 = 2;
    client.putBytes("unit-prefix/b.txt", "after-retries").get();
    EXPECT_EQ(client.getBytes("unit-prefix/b.txt").get(), "after-retries");

    // Multipart upload (>64 KiB file -> 4 parts of 64 KiB + tail)
    std::string bigPayload(210 * 1024, '\0');
    for (size_t i = 0; i < bigPayload.size(); ++i) {
        bigPayload[i] = static_cast<char>((i * 73 + 11) & 0xFF);
    }
    const std::string bigFile = tmpDir + "/big.bin";
    const std::string bigSha = Sha256::hashHex(bigPayload);
    writeFileAtomicDma(bigFile, bigPayload).get();

    client.putFile("unit-prefix/big.bin", bigFile, bigPayload.size(), bigSha).get();
    EXPECT_EQ(mock.multipartInitCount, 1u);
    EXPECT_EQ(mock.multipartPartCount, 4u);
    EXPECT_EQ(mock.multipartCompleteCount, 1u);

    // Streaming GET with SHA-256 verification
    const std::string downloaded = tmpDir + "/downloaded.bin";
    std::string gotSha = client.getFile("unit-prefix/big.bin", downloaded, bigSha).get();
    EXPECT_EQ(gotSha, bigSha);

    // Tampered expected SHA-256 must fail and remove partial output file
    const std::string badDownload = tmpDir + "/bad.bin";
    EXPECT_THROW(client.getFile("unit-prefix/big.bin", badDownload, std::string(64, '0')).get(), std::runtime_error);
    EXPECT_FALSE(fs::exists(badDownload));

    // Paginated ListObjectsV2 across 3 keys with page size 2
    auto keys = client.listKeys("unit-prefix/").get();
    ASSERT_EQ(keys.size(), 3u);
    EXPECT_GE(mock.listCount, 2u);

    // DELETE object
    client.deleteObject("unit-prefix/a.txt").get();
    EXPECT_FALSE(client.headObject("unit-prefix/a.txt").get());
    EXPECT_EQ(mock.authErrors, 0u);
}

// =============================================================================
// 3. Full End-to-End Online Snapshot -> S3 Upload -> Incremental Dedup -> Restore
// =============================================================================

TEST(BackupS3EndToEndTest, LiveEngineAndDocStoreSnapshotUploadDedupAndRestore) {
    MockS3Server mock;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    const std::string srcDataDir = makeUniqueTempDir("src_data");
    const std::string restoreDataDir = makeUniqueTempDir("restored_data");
    auto cleanDirs = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(srcDataDir, ec);
        fs::remove_all(restoreDataDir, ec);
    });

    TimestarConfig cfg = timestar::config();
    cfg.server.data_dir = srcDataDir;
    cfg.docstore.enabled = true;
    cfg.backup.s3 = mock.makeS3Config("prod-cluster");
    cfg.backup.delete_local_after_upload = true;

    std::string snap1Id;
    std::string snap2Id;

    // --- Phase A: Live Engine + DocStore writes + 2 incremental S3 snapshots ---
    {
        ScopedGlobalConfig guard(cfg);

        seastar::sharded<Engine> engine;
        seastar::sharded<docstore::DocStore> docstore;
        engine.start().get();
        engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
        engine
            .invoke_on_all([&engine](Engine& e) {
                e.setShardedRef(&engine);
                return seastar::make_ready_future<>();
            })
            .get();

        docstore.start().get();
        docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.start(); }).get();

        auto stopStores = seastar::defer([&]() noexcept {
            try {
                docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.stop(); }).get();
                docstore.stop().get();
                engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
                engine.stop().get();
            } catch (...) {}
        });

        // Write time-series points across shards
        const std::string measurement = "cpu_usage";
        const std::map<std::string, std::string> tags = {{"host", "node-a"}};
        const std::string field = "pct";
        TimeStarInsert<double> batch1(measurement, field);
        batch1.tags = tags;
        batch1.timestamps = {1000, 2000, 3000};
        batch1.values = {12.5, 25.0, 37.5};
        const std::string seriesKey = batch1.seriesKey();
        const unsigned tsShard = timestar::routeToCore(SeriesId128::fromSeriesKey(seriesKey));
        engine.invoke_on(tsShard, [b = std::move(batch1)](Engine& e) mutable { return e.insert(std::move(b)); }).get();

        // Rollover so batch1 lands in an immutable TSM file on disk!
        engine.invoke_on(tsShard, [](Engine& e) { return e.rolloverMemoryStore(); }).get();
        // Give background WAL->TSM conversion a moment to complete so we have an immutable .tsm file
        seastar::sleep(std::chrono::milliseconds(100)).get();

        // Also write a second batch that stays in live WAL (tests WAL capture!)
        TimeStarInsert<double> walBatch(measurement, field);
        walBatch.tags = tags;
        walBatch.timestamps = {4000, 5000};
        walBatch.values = {50.0, 62.5};
        engine.invoke_on(tsShard, [b = std::move(walBatch)](Engine& e) mutable { return e.insert(std::move(b)); })
            .get();

        // Write DocStore KV item + JSON document
        const unsigned docShard = docstore::ownerShard("app", "users");
        auto kvRes =
            docstore
                .invoke_on(docShard,
                           [](docstore::DocStore& ds) {
                               return ds.put(docstore::ItemAddr{"app", "users", "profile", "u1"},
                                             docstore::ValueFormat::JsonDoc, R"({"name":"Alice","role":"admin"})");
                           })
                .get();
        EXPECT_EQ(kvRes.status, docstore::Status::Ok);

        const unsigned orderShard = docstore::ownerShard("app", "orders");
        auto docRes =
            docstore
                .invoke_on(orderShard,
                           [](docstore::DocStore& ds) {
                               return ds.insertDocuments("app", "orders",
                                                         R"({"document":{"id":"ord-1","total":99,"status":"paid"}})");
                           })
                .get();
        EXPECT_EQ(docRes.status, docstore::Status::Ok);

        // Snapshot #1 -> S3
        SnapshotManager mgr(&engine, &docstore);
        CreateSnapshotRequest req1;
        req1.id = "20261214T100000Z-snap1";
        req1.flush = true;
        req1.upload = true;
        req1.wait = true;
        req1.delete_local = true;

        auto st1 = mgr.createSnapshot(req1).get();
        snap1Id = st1.snapshot_id;
        EXPECT_EQ(st1.state, "completed");
        EXPECT_TRUE(st1.uploaded);
        EXPECT_FALSE(st1.local_present);
        EXPECT_GT(st1.files_uploaded, 0u);
        EXPECT_GT(st1.bytes_uploaded, 0u);
        EXPECT_TRUE(mock.objects.contains("prod-cluster/snapshots/" + snap1Id + "/snapshot.json"));

        // Verify at least one immutable blob (.sst / .tsm) was stored under blobs/<sha256>
        bool foundBlob = false;
        for (const auto& [k, v] : mock.objects) {
            if (k.starts_with("prod-cluster/blobs/")) {
                foundBlob = true;
                break;
            }
        }
        EXPECT_TRUE(foundBlob);

        // Write one more incremental point + one more document
        TimeStarInsert<double> batch2(measurement, field);
        batch2.tags = tags;
        batch2.timestamps = {6000};
        batch2.values = {75.0};
        engine.invoke_on(tsShard, [b = std::move(batch2)](Engine& e) mutable { return e.insert(std::move(b)); }).get();

        auto docRes2 =
            docstore
                .invoke_on(orderShard,
                           [](docstore::DocStore& ds) {
                               return ds.insertDocuments("app", "orders",
                                                         R"({"document":{"id":"ord-2","total":42,"status":"new"}})");
                           })
                .get();
        EXPECT_EQ(docRes2.status, docstore::Status::Ok);

        // Snapshot #2 -> S3: unchanged immutable blobs MUST be deduplicated!
        CreateSnapshotRequest req2;
        req2.id = "20261214T110000Z-snap2";
        req2.flush = true;
        req2.upload = true;
        req2.wait = true;
        req2.delete_local = true;

        auto st2 = mgr.createSnapshot(req2).get();
        snap2Id = st2.snapshot_id;
        EXPECT_EQ(st2.state, "completed");
        EXPECT_TRUE(st2.uploaded);
        EXPECT_GT(st2.files_deduplicated, 0u);
        EXPECT_GT(st2.bytes_deduplicated, 0u);

        // Remote listing sees both snapshots
        auto listed = mgr.listSnapshots(true).get();
        EXPECT_GE(listed.size(), 2u);

        mgr.stop().get();
    }

    // --- Phase B: Restore "latest" from S3 into a clean directory and verify data! ---
    // Put an incomplete snapshot (missing snapshot.json) with a newer lexicographical ID
    // and verify "latest" ignores it and resolves strictly to snap2Id.
    mock.objects["prod-cluster/snapshots/99991231T235959Z-incomplete/shard_0/0000000000.wal"] = "partial";

    auto restoreRes = SnapshotManager::restoreFromS3(cfg.backup.s3, "latest", restoreDataDir, /*force=*/false).get();
    EXPECT_EQ(restoreRes.snapshot_id, snap2Id);
    EXPECT_GT(restoreRes.files_restored, 0u);
    EXPECT_GT(restoreRes.bytes_restored, 0u);

    // Refuses overwriting non-empty directory without force=true
    EXPECT_THROW(SnapshotManager::restoreFromS3(cfg.backup.s3, "latest", restoreDataDir, /*force=*/false).get(),
                 std::runtime_error);

    // Reopen fresh Engine + DocStore on restored directory and verify ALL data!
    {
        TimestarConfig restoredCfg = cfg;
        restoredCfg.server.data_dir = restoreDataDir;
        ScopedGlobalConfig guard(restoredCfg);

        seastar::sharded<Engine> engine;
        seastar::sharded<docstore::DocStore> docstore;
        engine.start().get();
        engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
        engine
            .invoke_on_all([&engine](Engine& e) {
                e.setShardedRef(&engine);
                return seastar::make_ready_future<>();
            })
            .get();

        docstore.start().get();
        docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.start(); }).get();

        auto stopStores = seastar::defer([&]() noexcept {
            try {
                docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.stop(); }).get();
                docstore.stop().get();
                engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
                engine.stop().get();
            } catch (...) {}
        });

        // Verify all 6 TSDB points (1000..6000) survived snapshot + S3 upload + restore!
        TimeStarInsert<double> probe("cpu_usage", "pct");
        probe.tags = {{"host", "node-a"}};
        const std::string seriesKey = probe.seriesKey();
        const unsigned tsShard = timestar::routeToCore(SeriesId128::fromSeriesKey(seriesKey));
        auto optRes = engine.invoke_on(tsShard, [seriesKey](Engine& e) { return e.query(seriesKey, 0, 10000); }).get();
        ASSERT_TRUE(optRes.has_value());
        const auto& queryRes = std::get<QueryResult<double>>(*optRes);
        ASSERT_EQ(queryRes.timestamps.size(), 6u);
        EXPECT_EQ(queryRes.timestamps[0], 1000u);
        EXPECT_DOUBLE_EQ(queryRes.values[0], 12.5);
        EXPECT_EQ(queryRes.timestamps[3], 4000u);
        EXPECT_DOUBLE_EQ(queryRes.values[3], 50.0);
        EXPECT_EQ(queryRes.timestamps[5], 6000u);
        EXPECT_DOUBLE_EQ(queryRes.values[5], 75.0);

        // Verify DocStore KV item + both JSON documents survived!
        const unsigned docShard = docstore::ownerShard("app", "users");
        auto item = docstore
                        .invoke_on(docShard,
                                   [](docstore::DocStore& ds) {
                                       return ds.get(docstore::ItemAddr{"app", "users", "profile", "u1"});
                                   })
                        .get();
        ASSERT_TRUE(item.has_value());
        EXPECT_NE(item->payload.find("Alice"), std::string::npos);

        const unsigned orderShard = docstore::ownerShard("app", "orders");
        // queryDocuments() keeps references to both across its suspensions.
        const docstore::Matcher allDocs;
        const docstore::QueryOptions allOptions;
        auto page = docstore
                        .invoke_on(orderShard,
                                   [&allDocs, &allOptions](docstore::DocStore& ds) {
                                       return ds.queryDocuments("app", "orders", allDocs, allOptions);
                                   })
                        .get();
        EXPECT_EQ(page.status, docstore::Status::Ok);
        EXPECT_EQ(page.count, 2u);
        EXPECT_NE(page.documents.find("ord-1"), std::string::npos);
        EXPECT_NE(page.documents.find("paid"), std::string::npos);
        EXPECT_NE(page.documents.find("ord-2"), std::string::npos);
        EXPECT_NE(page.documents.find("42"), std::string::npos);
    }

    // --- Phase C: Point-in-time restore of earlier snapshot (snap1Id) with force=true ---
    // Overwrites existing restoreDataDir (which currently holds snap2Id's 6 points + 2 orders)
    // and verifies it rolls back cleanly to snap1Id's exact state (5 points + 1 order).
    auto forceRes = SnapshotManager::restoreFromS3(cfg.backup.s3, snap1Id, restoreDataDir, /*force=*/true).get();
    EXPECT_EQ(forceRes.snapshot_id, snap1Id);
    EXPECT_GT(forceRes.files_restored, 0u);
    {
        TimestarConfig restoredCfg = cfg;
        restoredCfg.server.data_dir = restoreDataDir;
        ScopedGlobalConfig guard(restoredCfg);

        seastar::sharded<Engine> engine;
        seastar::sharded<docstore::DocStore> docstore;
        engine.start().get();
        engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
        engine
            .invoke_on_all([&engine](Engine& e) {
                e.setShardedRef(&engine);
                return seastar::make_ready_future<>();
            })
            .get();

        docstore.start().get();
        docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.start(); }).get();

        auto stopStores = seastar::defer([&]() noexcept {
            try {
                docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.stop(); }).get();
                docstore.stop().get();
                engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
                engine.stop().get();
            } catch (...) {}
        });

        TimeStarInsert<double> probe("cpu_usage", "pct");
        probe.tags = {{"host", "node-a"}};
        const std::string seriesKey = probe.seriesKey();
        const unsigned tsShard = timestar::routeToCore(SeriesId128::fromSeriesKey(seriesKey));
        auto optRes = engine.invoke_on(tsShard, [seriesKey](Engine& e) { return e.query(seriesKey, 0, 10000); }).get();
        ASSERT_TRUE(optRes.has_value());
        const auto& queryRes = std::get<QueryResult<double>>(*optRes);
        ASSERT_EQ(queryRes.timestamps.size(), 5u);  // Point 6000 from snap2 must NOT exist!
        EXPECT_EQ(queryRes.timestamps.back(), 5000u);

        const unsigned orderShard = docstore::ownerShard("app", "orders");
        // queryDocuments() keeps references to both across its suspensions.
        const docstore::Matcher allDocs;
        const docstore::QueryOptions allOptions;
        auto page = docstore
                        .invoke_on(orderShard,
                                   [&allDocs, &allOptions](docstore::DocStore& ds) {
                                       return ds.queryDocuments("app", "orders", allDocs, allOptions);
                                   })
                        .get();
        EXPECT_EQ(page.status, docstore::Status::Ok);
        EXPECT_EQ(page.count, 1u);
        EXPECT_NE(page.documents.find("ord-1"), std::string::npos);
        EXPECT_EQ(page.documents.find("ord-2"), std::string::npos);
    }

    // --- Phase D: Tamper detection on S3 blob fails restore cleanly ---
    for (auto& [k, v] : mock.objects) {
        if (k.starts_with("prod-cluster/blobs/") && !v.empty()) {
            v[0] ^= 0xFF;
            break;
        }
    }
    const std::string corruptRestoreDir = makeUniqueTempDir("corrupt_restore");
    auto cleanCorrupt = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(corruptRestoreDir, ec);
    });
    EXPECT_THROW(SnapshotManager::restoreFromS3(cfg.backup.s3, snap2Id, corruptRestoreDir, false).get(),
                 std::runtime_error);
    EXPECT_FALSE(fs::exists(corruptRestoreDir + "/shard_0"));
    EXPECT_EQ(mock.authErrors, 0u);
}

// =============================================================================
// 4. HTTP Backup Handler Tests (Per-request S3 credentials + CRUD)
// =============================================================================

TEST(BackupHttpHandlerTest, CreateListGetDeleteWithPerRequestS3Credentials) {
    MockS3Server mock;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    const std::string dataDir = makeUniqueTempDir("http_data");
    auto cleanDir = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(dataDir, ec);
    });

    // Leave global S3 config EMPTY so we verify per-request credentials work!
    TimestarConfig cfg = timestar::config();
    cfg.server.data_dir = dataDir;
    cfg.backup.s3 = BackupS3Config{};
    ScopedGlobalConfig guard(cfg);

    seastar::sharded<Engine> engine;
    engine.start().get();
    engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
    auto stopEngine = seastar::defer([&]() noexcept {
        try {
            engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
            engine.stop().get();
        } catch (...) {}
    });

    auto mgr = std::make_unique<SnapshotManager>(&engine, nullptr);
    auto stopMgr = seastar::defer([&]() noexcept {
        try {
            if (mgr) {
                mgr->stop().get();
            }
        } catch (...) {}
    });

    timestar::http::HttpBackupHandler handler(&mgr);

    // POST /admin/snapshots with per-request S3 credentials
    {
        auto req = std::make_unique<seastar::http::request>();
        std::string body = R"({
            "id": "http-snap-001",
            "upload": true,
            "wait": true,
            "delete_local": false,
            "s3": {
                "bucket": ")" +
                           mock.expectedBucket + R"(",
                "prefix": "http-test",
                "region": "us-east-1",
                "endpoint": ")" +
                           mock.endpointUrl() + R"(",
                "access_key_id": ")" +
                           mock.expectedAccessKey + R"(",
                "secret_access_key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                "path_style": true,
                "verify_tls": false
            }
        })";
        timestar::http::injectedBody(*req) = seastar::sstring(body);
        auto rep = handler.handleCreate(std::move(req)).get();
        EXPECT_EQ(rep->_status, seastar::http::reply::status_type::ok);
        // Secret key MUST NEVER appear in response JSON!
        EXPECT_EQ(rep->_content.find("wJalrXUtnFEMI"), seastar::sstring::npos);

        SnapshotJobStatus st;
        ASSERT_FALSE(glz::read_json(st, std::string(rep->_content.data(), rep->_content.size())));
        EXPECT_EQ(st.snapshot_id, "http-snap-001");
        EXPECT_EQ(st.state, "completed");
        EXPECT_TRUE(st.uploaded);
        EXPECT_TRUE(st.local_present);
    }

    // GET /admin/snapshots/http-snap-001
    {
        auto req = std::make_unique<seastar::http::request>();
        req->param.set("id", "/http-snap-001");
        auto rep = handler.handleGet(std::move(req)).get();
        EXPECT_EQ(rep->_status, seastar::http::reply::status_type::ok);
    }

    // GET /admin/snapshots (list)
    {
        auto req = std::make_unique<seastar::http::request>();
        auto rep = handler.handleList(std::move(req)).get();
        EXPECT_EQ(rep->_status, seastar::http::reply::status_type::ok);
        EXPECT_NE(rep->_content.find("http-snap-001"), seastar::sstring::npos);
    }

    // Invalid ID -> 400
    {
        auto req = std::make_unique<seastar::http::request>();
        req->param.set("id", "/../evil");
        auto rep = handler.handleGet(std::move(req)).get();
        EXPECT_EQ(rep->_status, seastar::http::reply::status_type::bad_request);
    }

    // Missing ID -> 404
    {
        auto req = std::make_unique<seastar::http::request>();
        req->param.set("id", "/does-not-exist");
        auto rep = handler.handleGet(std::move(req)).get();
        EXPECT_EQ(rep->_status, seastar::http::reply::status_type::not_found);
    }

    // DELETE /admin/snapshots/http-snap-001 (local)
    {
        auto req = std::make_unique<seastar::http::request>();
        req->param.set("id", "/http-snap-001");
        auto rep = handler.handleDelete(std::move(req)).get();
        EXPECT_EQ(rep->_status, seastar::http::reply::status_type::ok);
    }
    EXPECT_EQ(mock.authErrors, 0u);
}

// =============================================================================
// 5. Scheduled Automatic Backup Tests
// =============================================================================

TEST(BackupScheduledTest, PeriodicTimerAutomaticallyUploadsToS3) {
    MockS3Server mock;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    const std::string dataDir = makeUniqueTempDir("sched_data");
    auto cleanDir = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(dataDir, ec);
    });

    TimestarConfig cfg = timestar::config();
    cfg.server.data_dir = dataDir;
    cfg.backup.scheduled_interval_seconds = 1;
    cfg.backup.delete_local_after_upload = true;
    cfg.backup.s3 = mock.makeS3Config("sched-prefix");
    ScopedGlobalConfig guard(cfg);

    seastar::sharded<Engine> engine;
    engine.start().get();
    engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
    auto stopEngine = seastar::defer([&]() noexcept {
        try {
            engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
            engine.stop().get();
        } catch (...) {}
    });

    SnapshotManager mgr(&engine, nullptr);
    mgr.startScheduledBackups();
    auto stopMgr = seastar::defer([&]() noexcept {
        try {
            mgr.stop().get();
        } catch (...) {}
    });

    // Wait up to 4 seconds for at least one scheduled backup to complete and upload snapshot.json
    bool uploaded = false;
    for (int i = 0; i < 40; ++i) {
        seastar::sleep(std::chrono::milliseconds(100)).get();
        for (const auto& [k, v] : mock.objects) {
            if (k.starts_with("sched-prefix/snapshots/") && k.ends_with("/snapshot.json")) {
                uploaded = true;
                break;
            }
        }
        if (uploaded) {
            break;
        }
    }
    EXPECT_TRUE(uploaded);
    EXPECT_EQ(mock.authErrors, 0u);
}

// =============================================================================
// 6. Adversarial Hardening & Low-Pause Concurrency Tests
// =============================================================================

namespace {

struct WriterStats {
    uint64_t docWrites = 0;
    uint64_t tsWrites = 0;
    uint64_t errors = 0;
    double maxWriteMs = 0.0;
    std::vector<double> latenciesMs;
};

seastar::future<> runConcurrentWriterLoop(seastar::sharded<Engine>& engine,
                                          seastar::sharded<docstore::DocStore>& docstore, std::atomic<bool>& stopFlag,
                                          WriterStats& stats) {
    uint64_t seq = 0;
    const unsigned docShard = docstore::ownerShard("adv", "stream");
    const std::string measurement = "adv_metric";
    const std::string field = "val";
    const std::map<std::string, std::string> tags = {{"host", "adv-1"}};

    TimeStarInsert<double> probe(measurement, field);
    probe.tags = tags;
    const unsigned tsShard = timestar::routeToCore(SeriesId128::fromSeriesKey(probe.seriesKey()));

    while (!stopFlag.load(std::memory_order_relaxed)) {
        const uint64_t id = ++seq;
        auto t0 = std::chrono::steady_clock::now();
        try {
            auto kv = co_await docstore.invoke_on(docShard, [id](docstore::DocStore& ds) {
                return ds.put(docstore::ItemAddr{"adv", "stream", "pk", "k-" + std::to_string(id)},
                              docstore::ValueFormat::JsonDoc, R"({"seq":)" + std::to_string(id) + "}");
            });
            if (kv.status != docstore::Status::Ok) {
                ++stats.errors;
            } else {
                ++stats.docWrites;
            }

            TimeStarInsert<double> batch(measurement, field);
            batch.tags = tags;
            batch.timestamps = {10000 + id};
            batch.values = {static_cast<double>(id)};
            co_await engine.invoke_on(tsShard,
                                      [b = std::move(batch)](Engine& e) mutable { return e.insert(std::move(b)); });
            ++stats.tsWrites;
        } catch (...) {
            ++stats.errors;
        }
        auto t1 = std::chrono::steady_clock::now();
        double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
        stats.maxWriteMs = std::max(stats.maxWriteMs, ms);
        stats.latenciesMs.push_back(ms);
        co_await seastar::sleep(std::chrono::milliseconds(1));
    }
}

}  // namespace

TEST(BackupAdversarialTest, ConcurrentWritesAndCompactionDuringBackupLowPause) {
    MockS3Server mock;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    const std::string srcDir = makeUniqueTempDir("adv_src");
    const std::string restoreDir = makeUniqueTempDir("adv_restore");
    auto cleanDirs = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(srcDir, ec);
        fs::remove_all(restoreDir, ec);
    });

    TimestarConfig cfg = timestar::config();
    cfg.server.data_dir = srcDir;
    cfg.docstore.enabled = true;
    cfg.backup.s3 = mock.makeS3Config("adv-cluster");
    cfg.backup.delete_local_after_upload = true;
    ScopedGlobalConfig guard(cfg);

    std::string lastSnapId;
    uint64_t seedCount = 200;

    {
        seastar::sharded<Engine> engine;
        seastar::sharded<docstore::DocStore> docstore;
        engine.start().get();
        engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
        engine
            .invoke_on_all([&engine](Engine& e) {
                e.setShardedRef(&engine);
                return seastar::make_ready_future<>();
            })
            .get();

        docstore.start().get();
        docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.start(); }).get();

        auto stopStores = seastar::defer([&]() noexcept {
            try {
                docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.stop(); }).get();
                docstore.stop().get();
                engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
                engine.stop().get();
            } catch (...) {}
        });

        // Seed immutable SSTables & TSM files so compaction and inode SHA caching exercise real files.
        const unsigned docShard = docstore::ownerShard("adv", "seed");
        for (uint64_t i = 0; i < seedCount; ++i) {
            auto r =
                docstore
                    .invoke_on(docShard,
                               [i](docstore::DocStore& ds) {
                                   return ds.put(
                                       docstore::ItemAddr{"adv", "seed", "p", "item-" + std::to_string(i)},
                                       docstore::ValueFormat::JsonDoc,
                                       R"({"pad":")" + std::string(500, static_cast<char>('a' + (i % 26))) + R"("})");
                               })
                    .get();
            ASSERT_EQ(r.status, docstore::Status::Ok);
        }
        docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.flush(); }).get();

        // Start continuous concurrent writes (DocStore + TSDB) throughout 2 full S3 backups.
        SnapshotManager mgr(&engine, &docstore);
        auto stopMgr = seastar::defer([&]() noexcept {
            try {
                mgr.stop().get();
            } catch (...) {}
        });

        std::atomic<bool> stopWriters{false};
        WriterStats stats;
        auto writerFut = runConcurrentWriterLoop(engine, docstore, stopWriters, stats);

        // Give writer loop a moment to start producing active WAL traffic.
        seastar::sleep(std::chrono::milliseconds(20)).get();

        CreateSnapshotRequest req1;
        req1.id = "20261214T120000Z-adv1";
        req1.flush = true;
        req1.upload = true;
        req1.wait = true;
        req1.delete_local = true;
        auto st1 = mgr.createSnapshot(req1).get();
        EXPECT_EQ(st1.state, "completed");
        EXPECT_TRUE(st1.uploaded);

        // Second snapshot immediately after: unchanged immutable SSTables/TSMs must hit the inode SHA cache!
        CreateSnapshotRequest req2;
        req2.id = "20261214T120100Z-adv2";
        req2.flush = true;
        req2.upload = true;
        req2.wait = true;
        req2.delete_local = true;
        auto st2 = mgr.createSnapshot(req2).get();
        EXPECT_EQ(st2.state, "completed");
        EXPECT_TRUE(st2.uploaded);
        lastSnapId = st2.snapshot_id;

        stopWriters.store(true, std::memory_order_relaxed);
        writerFut.get();

        EXPECT_EQ(stats.errors, 0u);
        EXPECT_GT(stats.docWrites, 5u);
        EXPECT_GT(stats.tsWrites, 5u);
        // No multi-second pause during live snapshots + S3 uploads!
        EXPECT_LT(stats.maxWriteMs, 500.0);
        // Second snapshot must reuse cached SHA-256 for unchanged immutable files.
        EXPECT_GT(mgr.inodeShaCacheHits(), 0u);
    }

    // Restore the second snapshot (taken under live concurrent writes!) and verify 100% integrity.
    auto restoreRes = SnapshotManager::restoreFromS3(cfg.backup.s3, lastSnapId, restoreDir, false).get();
    EXPECT_EQ(restoreRes.snapshot_id, lastSnapId);

    TimestarConfig restoredCfg = cfg;
    restoredCfg.server.data_dir = restoreDir;
    ScopedGlobalConfig restoredGuard(restoredCfg);

    seastar::sharded<Engine> engine;
    seastar::sharded<docstore::DocStore> docstore;
    engine.start().get();
    engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
    docstore.start().get();
    docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.start(); }).get();
    auto stopRestored = seastar::defer([&]() noexcept {
        try {
            docstore.invoke_on_all([](docstore::DocStore& ds) { return ds.stop(); }).get();
            docstore.stop().get();
            engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
            engine.stop().get();
        } catch (...) {}
    });

    const unsigned docShard = docstore::ownerShard("adv", "seed");
    for (uint64_t i = 0; i < seedCount; ++i) {
        auto item =
            docstore
                .invoke_on(docShard,
                           [i](docstore::DocStore& ds) {
                               return ds.get(docstore::ItemAddr{"adv", "seed", "p", "item-" + std::to_string(i)});
                           })
                .get();
        ASSERT_TRUE(item.has_value()) << "Missing seeded key item-" << i;
        EXPECT_GT(item->payload.size(), 500u);
    }
    EXPECT_EQ(mock.authErrors, 0u);
}

TEST(BackupAdversarialTest, DeleteDuringActiveAsyncUploadReturnsBusy) {
    MockS3Server mock;
    mock.artificialPutDelayMs = 120;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    const std::string dataDir = makeUniqueTempDir("adv_busy");
    auto cleanDir = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(dataDir, ec);
    });

    TimestarConfig cfg = timestar::config();
    cfg.server.data_dir = dataDir;
    cfg.backup.s3 = mock.makeS3Config("busy-test");
    cfg.backup.delete_local_after_upload = true;
    ScopedGlobalConfig guard(cfg);

    seastar::sharded<Engine> engine;
    engine.start().get();
    engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
    auto stopEngine = seastar::defer([&]() noexcept {
        try {
            engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
            engine.stop().get();
        } catch (...) {}
    });

    auto mgr = std::make_unique<SnapshotManager>(&engine, nullptr);
    auto stopMgr = seastar::defer([&]() noexcept {
        try {
            if (mgr) {
                mgr->stop().get();
            }
        } catch (...) {}
    });

    timestar::http::HttpBackupHandler handler(&mgr);

    CreateSnapshotRequest req;
    req.id = "async-in-flight-001";
    req.upload = true;
    req.wait = false;
    req.delete_local = true;

    auto status = mgr->createSnapshot(req).get();
    EXPECT_EQ(status.state, "uploading");

    // Direct delete must throw SnapshotBusyException instead of causing a UAF or deleting files mid-upload.
    EXPECT_THROW(mgr->deleteSnapshot("async-in-flight-001", false).get(), SnapshotBusyException);

    // HTTP DELETE must return 409 Conflict!
    {
        auto delReq = std::make_unique<seastar::http::request>();
        delReq->param.set("id", "/async-in-flight-001");
        auto rep = handler.handleDelete(std::move(delReq)).get();
        EXPECT_EQ(rep->_status, seastar::http::reply::status_type::conflict);
    }

    // Wait for async upload to complete cleanly.
    bool done = false;
    for (int i = 0; i < 60; ++i) {
        seastar::sleep(std::chrono::milliseconds(50)).get();
        auto cur = mgr->getSnapshot("async-in-flight-001").get();
        if (cur && cur->state == "completed") {
            done = true;
            break;
        }
    }
    EXPECT_TRUE(done);
    EXPECT_TRUE(mock.objects.contains("busy-test/snapshots/async-in-flight-001/snapshot.json"));
}

TEST(BackupAdversarialTest, FailedUploadCleansUpLocalHardlinksWhenDeleteLocalTrue) {
    MockS3Server mock;
    mock.permanent500 = true;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    const std::string dataDir = makeUniqueTempDir("adv_cleanup");
    auto cleanDir = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(dataDir, ec);
    });

    TimestarConfig cfg = timestar::config();
    cfg.server.data_dir = dataDir;
    cfg.backup.s3 = mock.makeS3Config("fail-cleanup");
    cfg.backup.s3.max_retries = 0;
    cfg.backup.delete_local_after_upload = true;
    ScopedGlobalConfig guard(cfg);

    seastar::sharded<Engine> engine;
    engine.start().get();
    engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
    auto stopEngine = seastar::defer([&]() noexcept {
        try {
            engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
            engine.stop().get();
        } catch (...) {}
    });

    SnapshotManager mgr(&engine, nullptr);
    auto stopMgr = seastar::defer([&]() noexcept {
        try {
            mgr.stop().get();
        } catch (...) {}
    });

    CreateSnapshotRequest req;
    req.id = "failed-upload-001";
    req.upload = true;
    req.wait = true;
    req.delete_local = true;

    EXPECT_THROW(mgr.createSnapshot(req).get(), std::runtime_error);

    // Local snapshot directory must be cleaned up so failed scheduled backups cannot fill disk!
    EXPECT_FALSE(fs::exists(dataDir + "/.snapshots/failed-upload-001"));
    auto st = mgr.getSnapshot("failed-upload-001").get();
    ASSERT_TRUE(st.has_value());
    EXPECT_EQ(st->state, "failed");
    EXPECT_FALSE(st->local_present);
}

TEST(BackupAdversarialTest, StopCancelsHungS3UploadPromptly) {
    MockS3Server mock;
    mock.artificialPutDelayMs = 15000;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    const std::string dataDir = makeUniqueTempDir("adv_stop");
    auto cleanDir = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove_all(dataDir, ec);
    });

    TimestarConfig cfg = timestar::config();
    cfg.server.data_dir = dataDir;
    cfg.backup.s3 = mock.makeS3Config("hung-stop");
    cfg.backup.s3.max_retries = 0;
    cfg.backup.delete_local_after_upload = true;
    ScopedGlobalConfig guard(cfg);

    seastar::sharded<Engine> engine;
    engine.start().get();
    engine.invoke_on_all([](Engine& e) { return e.init(); }).get();
    auto stopEngine = seastar::defer([&]() noexcept {
        try {
            engine.invoke_on_all([](Engine& e) { return e.stop(); }).get();
            engine.stop().get();
        } catch (...) {}
    });

    SnapshotManager mgr(&engine, nullptr);

    CreateSnapshotRequest req;
    req.id = "hung-upload-001";
    req.upload = true;
    req.wait = false;
    req.delete_local = true;
    auto st = mgr.createSnapshot(req).get();
    EXPECT_EQ(st.state, "uploading");

    seastar::sleep(std::chrono::milliseconds(50)).get();
    auto t0 = std::chrono::steady_clock::now();
    mgr.stop().get();
    auto elapsedMs = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();

    EXPECT_LT(elapsedMs, 2000.0);
}

TEST(BackupAdversarialTest, PerRequestTimeoutAbortsHungS3Client) {
    MockS3Server mock;
    mock.artificialPutDelayMs = 10000;
    mock.start().get();
    auto stopMock = seastar::defer([&]() noexcept {
        try {
            mock.stop().get();
        } catch (...) {}
    });

    BackupS3Config cfg = mock.makeS3Config("timeout-test");
    cfg.max_retries = 0;

    S3Client client(cfg, nullptr, /*requestTimeoutSec=*/1, /*streamTimeoutSec=*/1);
    client.init().get();
    auto closeClient = seastar::defer([&]() noexcept {
        try {
            client.close().get();
        } catch (...) {}
    });

    auto t0 = std::chrono::steady_clock::now();
    EXPECT_THROW(client.putBytes("timeout-test/hung.bin", "hello").get(), std::exception);
    auto elapsedMs = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    EXPECT_GE(elapsedMs, 800.0);
    EXPECT_LT(elapsedMs, 3500.0);
}

// =============================================================================
// 7. AWS Credential Provider Chain Tests (ECS Task Role, Pod Identity, IMDSv2)
// =============================================================================

namespace {

class MockAwsMetadataServer {
public:
    struct CredEntry {
        std::string accessKeyId;
        std::string secretAccessKey;
        std::string token;
        std::string expirationIso;
    };

    std::vector<CredEntry> sequence;
    size_t nextIdx = 0;
    std::string expectedEcsPath = "/v2/credentials/task-role-123";
    std::string expectedAuthHeader;
    std::string imdsRoleName = "timestar-backup-role";
    std::string imdsToken = "AQAEAA-mock-imdsv2-token";
    std::string rawOverrideBody;  // If non-empty, returned verbatim as ECS/IMDS credential JSON
    int failNextMetaWith503 = 0;
    uint64_t ecsRequests = 0;
    uint64_t imdsTokenRequests = 0;
    uint64_t imdsRoleRequests = 0;
    uint64_t imdsCredRequests = 0;

    seastar::future<> start() {
        port_ = pickFreeLoopbackPort();
        server_ = std::make_unique<seastar::httpd::http_server>("mock_aws_meta");
        server_->set_content_streaming(true);
        installRoutes(server_->_routes);
        seastar::listen_options lo;
        lo.reuse_address = true;
        lo.lba = seastar::server_socket::load_balancing_algorithm::fixed;
        lo.fixed_cpu = seastar::this_shard_id();
        co_await server_->listen(seastar::socket_address(seastar::net::inet_address("127.0.0.1"), port_), lo);
    }

    seastar::future<> stop() {
        if (server_) {
            co_await server_->stop();
            server_.reset();
        }
    }

    std::string baseUrl() const { return "http://127.0.0.1:" + std::to_string(port_); }

private:
    const CredEntry& nextCreds() {
        size_t idx = std::min(nextIdx, sequence.size() - 1);
        if (nextIdx + 1 < sequence.size()) {
            ++nextIdx;
        }
        return sequence[idx];
    }

    static std::string credsJson(const CredEntry& c) {
        return R"({"Code":"Success","Type":"AWS-HMAC","AccessKeyId":")" + c.accessKeyId + R"(","SecretAccessKey":")" +
               c.secretAccessKey + R"(","Token":")" + c.token + R"(","Expiration":")" + c.expirationIso + R"("})";
    }

    seastar::future<std::unique_ptr<seastar::http::reply>> handle(std::unique_ptr<seastar::http::request> req,
                                                                  std::unique_ptr<seastar::http::reply> rep) {
        seastar::sstring body;
        if (req->content_stream) {
            (void)co_await timestar::http::readRequestBody(*req, 1024 * 1024, body);
        }

        const std::string method(req->_method.data(), req->_method.size());
        const std::string url(req->_url.data(), req->_url.size());

        if (failNextMetaWith503 > 0) {
            --failNextMetaWith503;
            rep->set_status(seastar::http::reply::status_type::service_unavailable);
            rep->_content = R"({"Code":"ServiceUnavailable","Message":"Injected 503"})";
            rep->set_content_type("application/json");
            co_return rep;
        }

        // IMDSv2 Step 1: PUT /latest/api/token
        if (method == "PUT" && url == "/latest/api/token") {
            ++imdsTokenRequests;
            auto ttl = req->get_header("X-aws-ec2-metadata-token-ttl-seconds");
            if (ttl.empty()) {
                rep->set_status(seastar::http::reply::status_type::bad_request);
                co_return rep;
            }
            rep->set_status(seastar::http::reply::status_type::ok);
            rep->_content = seastar::sstring(imdsToken);
            rep->set_content_type("text/plain");
            co_return rep;
        }

        // IMDSv2 Step 2: GET /latest/meta-data/iam/security-credentials/
        if (method == "GET" && url == "/latest/meta-data/iam/security-credentials/") {
            ++imdsRoleRequests;
            if (req->get_header("X-aws-ec2-metadata-token") != imdsToken) {
                rep->set_status(seastar::http::reply::status_type::unauthorized);
                co_return rep;
            }
            rep->set_status(seastar::http::reply::status_type::ok);
            rep->_content = seastar::sstring(imdsRoleName + "\n");
            rep->set_content_type("text/plain");
            co_return rep;
        }

        // IMDSv2 Step 3: GET /latest/meta-data/iam/security-credentials/<role>
        if (method == "GET" && url == "/latest/meta-data/iam/security-credentials/" + imdsRoleName) {
            ++imdsCredRequests;
            if (req->get_header("X-aws-ec2-metadata-token") != imdsToken) {
                rep->set_status(seastar::http::reply::status_type::unauthorized);
                co_return rep;
            }
            rep->set_status(seastar::http::reply::status_type::ok);
            rep->_content = seastar::sstring(rawOverrideBody.empty() ? credsJson(nextCreds()) : rawOverrideBody);
            rep->set_content_type("application/json");
            co_return rep;
        }

        // ECS / Pod Identity container credentials
        if (method == "GET" && url == expectedEcsPath) {
            ++ecsRequests;
            if (!expectedAuthHeader.empty() && req->get_header("Authorization") != expectedAuthHeader) {
                rep->set_status(seastar::http::reply::status_type::forbidden);
                rep->_content = R"({"Code":"AccessDenied","Message":"Invalid authorization token"})";
                rep->set_content_type("application/json");
                co_return rep;
            }
            rep->set_status(seastar::http::reply::status_type::ok);
            rep->_content = seastar::sstring(rawOverrideBody.empty() ? credsJson(nextCreds()) : rawOverrideBody);
            rep->set_content_type("application/json");
            co_return rep;
        }

        rep->set_status(seastar::http::reply::status_type::not_found);
        co_return rep;
    }

    class RouteHandler final : public seastar::httpd::handler_base {
    public:
        explicit RouteHandler(MockAwsMetadataServer* owner) : owner_(owner) {}
        seastar::future<std::unique_ptr<seastar::http::reply>> handle(
            const seastar::sstring& /*path*/, std::unique_ptr<seastar::http::request> req,
            std::unique_ptr<seastar::http::reply> rep) override {
            return owner_->handle(std::move(req), std::move(rep));
        }

    private:
        MockAwsMetadataServer* owner_;
    };

    void installRoutes(seastar::httpd::routes& r) {
        using op = seastar::httpd::operation_type;
        for (auto m : {op::GET, op::PUT}) {
            r.add(m, seastar::httpd::url("").remainder("any"), new RouteHandler(this));
        }
    }

    uint16_t port_ = 0;
    std::unique_ptr<seastar::httpd::http_server> server_;
};

std::string isoUtcOffsetSeconds(int64_t deltaSec) {
    auto t = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now() + std::chrono::seconds(deltaSec));
    std::tm tmUtc{};
    gmtime_r(&t, &tmUtc);
    char buf[32];
    std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tmUtc);
    return std::string(buf);
}

}  // namespace

TEST(BackupAwsCredentialsTest, Iso8601ParserAndSsrfGuard) {
    auto tp1 = parseIso8601Utc("2026-12-14T22:00:00Z");
    ASSERT_TRUE(tp1.has_value());
    auto tp2 = parseIso8601Utc("2026-12-14T22:00:00.123456Z");
    ASSERT_TRUE(tp2.has_value());
    EXPECT_EQ(tp1.value(), tp2.value());
    auto tp3 = parseIso8601Utc("2026-12-14T22:00:00+00:00");
    ASSERT_TRUE(tp3.has_value());
    EXPECT_EQ(tp1.value(), tp3.value());
    EXPECT_FALSE(parseIso8601Utc("not-a-timestamp").has_value());
    EXPECT_FALSE(parseIso8601Utc("2026-13-01T00:00:00Z").has_value());
    // Years > 2260 must return nullopt instead of overflowing int64 nanoseconds (UB)
    EXPECT_FALSE(parseIso8601Utc("9999-12-31T23:59:59Z").has_value());
    EXPECT_FALSE(parseIso8601Utc("1969-12-31T23:59:59Z").has_value());

    // Allowed URIs (HTTPS, loopback, ECS 169.254.170.2, EKS Pod Identity 169.254.170.23 / [fd00:ec2::23])
    EXPECT_TRUE(isAllowedContainerCredentialsUri("https://creds.internal.example.com/v1/creds"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://169.254.170.2/v2/credentials/abc"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://169.254.170.23/v1/credentials"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://[fd00:ec2::23]/v1/credentials"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://127.0.0.1:8080/v1/credentials"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://127.0.0.2:8080/v1/credentials"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://127.0.0.1?token=1"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://localhost:8080/v1/credentials"));
    EXPECT_TRUE(isAllowedContainerCredentialsUri("http://[::1]:8080/v1/credentials"));

    // Rejected URIs (SSRF, byte-order, query-delimiter, and CRLF header injection protection)
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://169.254.169.254/latest/meta-data/"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://evil.example.com/creds"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://evil.example.com?http://127.0.0.1/"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://1.0.0.127:8080/creds"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://10.0.0.5/creds"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://user@127.0.0.1/creds"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://127.0.0.1%eth0/creds"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://::1:8080/creds"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://fd00:ec2::23:80/creds"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("http://127.0.0.1/v1\r\nX-Injected: 1"));
    EXPECT_FALSE(isAllowedContainerCredentialsUri("file:///etc/passwd"));
}

TEST(BackupAwsCredentialsTest, EcsRelativeAndFullUriWithTokenFileAndProactiveRefresh) {
    MockAwsMetadataServer meta;
    meta.sequence = {
        {"ASIAFIRSTKEY00000001", "secret-first-111", "session-tok-1", isoUtcOffsetSeconds(60)},     // within 5m buffer!
        {"ASIASECONDKEY0000002", "secret-second-222", "session-tok-2", isoUtcOffsetSeconds(3600)},  // fresh 1h lease
    };
    meta.start().get();
    auto stopMeta = seastar::defer([&]() noexcept {
        try {
            meta.stop().get();
        } catch (...) {}
    });

    // 1. ECS relative URI + proactive refresh when Expiration is within refreshBufferSec (300s)
    {
        AwsCredentialsOptions opts;
        opts.provider = "auto";
        opts.ecsBaseUrl = meta.baseUrl();
        opts.ecsRelativeUriOverride = meta.expectedEcsPath;
        opts.imdsDisabledOverride = true;

        AwsCredentialsProvider provider(opts);
        EXPECT_TRUE(provider.supportsRefresh());

        // First fetch returns key #1 (expires in 60s < 300s proactive buffer).
        auto c1 = provider.getCredentials().get();
        EXPECT_EQ(c1.accessKeyId, "ASIAFIRSTKEY00000001");
        EXPECT_EQ(c1.sessionToken, "session-tok-1");
        EXPECT_EQ(provider.fetchCount(), 1u);

        // Next call sees expiration within 5m refresh window -> proactively rotates to key #2!
        auto c2 = provider.getCredentials().get();
        EXPECT_EQ(c2.accessKeyId, "ASIASECONDKEY0000002");
        EXPECT_EQ(c2.sessionToken, "session-tok-2");
        EXPECT_EQ(provider.fetchCount(), 2u);

        // Subsequent calls hit cache (zero additional HTTP requests!)
        auto c3 = provider.getCredentials().get();
        EXPECT_EQ(c3.accessKeyId, "ASIASECONDKEY0000002");
        EXPECT_EQ(provider.fetchCount(), 2u);
    }

    // 2. EKS Pod Identity / ECS Full URI with AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE + single-flight coalescing
    {
        const std::string tmpDir = makeUniqueTempDir("pod_id_tok");
        auto cleanDir = seastar::defer([&]() noexcept {
            std::error_code ec;
            fs::remove_all(tmpDir, ec);
        });
        const std::string tokPath = tmpDir + "/pod-identity.jwt";
        writeFileAtomicDma(tokPath, "Bearer pod-identity-secret-jwt\n").get();

        meta.expectedEcsPath = "/v1/pod-credentials";
        meta.expectedAuthHeader = "Bearer pod-identity-secret-jwt";
        meta.nextIdx = 1;  // Return fresh 1h creds
        uint64_t beforeReqs = meta.ecsRequests;

        AwsCredentialsOptions opts;
        opts.provider = "ecs";
        opts.ecsFullUriOverride = meta.baseUrl() + "/v1/pod-credentials";
        opts.ecsAuthTokenFileOverride = tokPath;
        opts.imdsDisabledOverride = true;

        AwsCredentialsProvider provider(opts);
        // Launch 4 concurrent getCredentials() calls -> must coalesce into ONE metadata HTTP fetch!
        auto f1 = provider.getCredentials();
        auto f2 = provider.getCredentials();
        auto f3 = provider.getCredentials();
        auto f4 = provider.getCredentials();
        auto r1 = f1.get();
        auto r2 = f2.get();
        auto r3 = f3.get();
        auto r4 = f4.get();

        EXPECT_EQ(r1.accessKeyId, "ASIASECONDKEY0000002");
        EXPECT_EQ(r2.accessKeyId, "ASIASECONDKEY0000002");
        EXPECT_EQ(r3.accessKeyId, "ASIASECONDKEY0000002");
        EXPECT_EQ(r4.accessKeyId, "ASIASECONDKEY0000002");
        EXPECT_EQ(meta.ecsRequests - beforeReqs, 1u);
    }
}

TEST(BackupAwsCredentialsTest, ImdsV2TokenRoleAndCredentialsFlow) {
    MockAwsMetadataServer meta;
    meta.sequence = {
        {"ASIAIMDSKEY000000001", "secret-imds-111", "imds-session-tok-1", isoUtcOffsetSeconds(3600)},
    };
    meta.start().get();
    auto stopMeta = seastar::defer([&]() noexcept {
        try {
            meta.stop().get();
        } catch (...) {}
    });

    AwsCredentialsOptions opts;
    opts.provider = "imds";
    opts.imdsBaseUrl = meta.baseUrl();
    opts.imdsDisabledOverride = false;

    AwsCredentialsProvider provider(opts);
    auto creds = provider.getCredentials().get();
    EXPECT_EQ(creds.accessKeyId, "ASIAIMDSKEY000000001");
    EXPECT_EQ(creds.secretAccessKey, "secret-imds-111");
    EXPECT_EQ(creds.sessionToken, "imds-session-tok-1");
    EXPECT_EQ(meta.imdsTokenRequests, 1u);
    EXPECT_EQ(meta.imdsRoleRequests, 1u);
    EXPECT_EQ(meta.imdsCredRequests, 1u);

    // Explicitly disabled IMDS must throw in "imds" mode
    AwsCredentialsOptions disabledOpts = opts;
    disabledOpts.imdsDisabledOverride = true;
    AwsCredentialsProvider disabledProvider(disabledOpts);
    EXPECT_THROW(disabledProvider.getCredentials().get(), std::runtime_error);
}

TEST(BackupAwsCredentialsTest, S3ClientEndToEndWithEcsRotationAndExpiredTokenRetry) {
    MockAwsMetadataServer meta;
    meta.sequence = {
        {"ASIAOLDKEY0000000001", "secret-old-111", "tok-old-1", isoUtcOffsetSeconds(3600)},
        {"ASIANEWKEY0000000002", "secret-new-222", "tok-new-2", isoUtcOffsetSeconds(3600)},
    };
    meta.start().get();
    auto stopMeta = seastar::defer([&]() noexcept {
        try {
            meta.stop().get();
        } catch (...) {}
    });

    MockS3Server s3;
    s3.expectedAccessKey = "ASIAOLDKEY0000000001";
    s3.expectedSessionToken = "tok-old-1";
    s3.start().get();
    auto stopS3 = seastar::defer([&]() noexcept {
        try {
            s3.stop().get();
        } catch (...) {}
    });

    BackupS3Config cfg = s3.makeS3Config("ecs-e2e");
    cfg.access_key_id.clear();
    cfg.secret_access_key.clear();
    cfg.session_token.clear();
    cfg.credential_provider = "ecs";
    cfg.max_retries = 0;  // Proves ExpiredToken recovery works even with max_retries == 0!

    AwsCredentialsOptions credOpts;
    credOpts.provider = "ecs";
    credOpts.ecsBaseUrl = meta.baseUrl();
    credOpts.ecsRelativeUriOverride = meta.expectedEcsPath;
    credOpts.imdsDisabledOverride = true;
    auto provider = std::make_shared<AwsCredentialsProvider>(credOpts);

    S3Client client(cfg, nullptr, S3Client::kDefaultRequestTimeoutSec, S3Client::kDefaultStreamTimeoutSec, provider);
    client.init().get();
    auto closeClient = seastar::defer([&]() noexcept {
        try {
            client.close().get();
        } catch (...) {}
    });

    // 1. Initial upload uses ECS key #1 + session token #1
    client.putBytes("ecs-e2e/first.txt", "hello-ecs-1").get();
    EXPECT_EQ(s3.objects["ecs-e2e/first.txt"], "hello-ecs-1");
    EXPECT_EQ(provider->fetchCount(), 1u);

    // 2. Simulate early token expiration on S3: S3 rejects key #1 with HTTP 400 ExpiredToken
    //    and now expects rotated key #2 + tok-new-2!
    s3.expiredAccessKey = "ASIAOLDKEY0000000001";
    s3.expectedAccessKey = "ASIANEWKEY0000000002";
    s3.expectedSessionToken = "tok-new-2";

    // S3Client must automatically force-refresh ECS credentials and succeed transparently!
    client.putBytes("ecs-e2e/second.txt", "hello-ecs-2").get();
    EXPECT_EQ(s3.objects["ecs-e2e/second.txt"], "hello-ecs-2");
    EXPECT_EQ(provider->fetchCount(), 2u);
    EXPECT_EQ(s3.authErrors, 0u);
}

TEST(BackupAwsCredentialsTest, AdversarialResilienceTmpfsStaleFallbackRetriesCoalescingAndHeadExpiry) {
    MockAwsMetadataServer meta;
    meta.sequence = {
        {"ASIATMPFSKEY00000001", "secret-tmpfs-1", "tok-tmpfs-1", isoUtcOffsetSeconds(60)},    // expires in 60s
        {"ASIATMPFSKEY00000002", "secret-tmpfs-2", "tok-tmpfs-2", isoUtcOffsetSeconds(3600)},  // fresh 1h lease
    };
    meta.expectedEcsPath = "/v1/pod-identity";
    meta.expectedAuthHeader = "Bearer tmpfs-projected-jwt-token";
    meta.start().get();
    auto stopMeta = seastar::defer([&]() noexcept {
        try {
            meta.stop().get();
        } catch (...) {}
    });

    // 1. Token file on real Linux tmpfs (/dev/shm) where O_DIRECT would fail with EINVAL!
    const std::string shmDir = fs::exists("/dev/shm") ? "/dev/shm" : "/tmp";
    const std::string tokPath =
        shmDir + "/timestar_pod_id_tok_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    {
        FILE* fp = ::fopen(tokPath.c_str(), "wb");
        ASSERT_NE(fp, nullptr);
        const char* content = "Bearer tmpfs-projected-jwt-token\n";
        ASSERT_EQ(::fwrite(content, 1, std::strlen(content), fp), std::strlen(content));
        ::fclose(fp);
    }
    auto removeTok = seastar::defer([&]() noexcept {
        std::error_code ec;
        fs::remove(tokPath, ec);
    });

    // 2. Reject header injection & malformed relative URI
    {
        AwsCredentialsOptions badTokOpts;
        badTokOpts.provider = "ecs";
        badTokOpts.ecsFullUriOverride = meta.baseUrl() + "/v1/pod-identity";
        badTokOpts.ecsAuthTokenOverride = "Bearer bad\r\nX-Injected: evil";
        AwsCredentialsProvider badTokProvider(badTokOpts);
        EXPECT_THROW(badTokProvider.getCredentials().get(), std::runtime_error);

        AwsCredentialsOptions badRelOpts;
        badRelOpts.provider = "ecs";
        badRelOpts.ecsBaseUrl = meta.baseUrl();
        badRelOpts.ecsRelativeUriOverride = "//evil.example.com/creds";
        AwsCredentialsProvider badRelProvider(badRelOpts);
        EXPECT_THROW(badRelProvider.getCredentials().get(), std::runtime_error);
    }

    // 3. Transient 503 retries succeed + tmpfs token file read succeeds
    meta.failNextMetaWith503 = 2;
    AwsCredentialsOptions opts;
    opts.provider = "ecs";
    opts.ecsFullUriOverride = meta.baseUrl() + "/v1/pod-identity";
    opts.ecsAuthTokenFileOverride = tokPath;
    opts.imdsDisabledOverride = true;
    opts.metadataMaxRetries = 2;
    auto provider = std::make_shared<AwsCredentialsProvider>(opts);

    auto c1 = provider->getCredentials().get();
    EXPECT_EQ(c1.accessKeyId, "ASIATMPFSKEY00000001");
    EXPECT_EQ(c1.generation, 1u);
    EXPECT_EQ(provider->fetchCount(), 1u);

    // 4. Stale-while-valid resilience: cached key #1 is within the 5m refresh window (60s left),
    //    metadata server suffers an outage (503 x 10) -> must keep returning unexpired key #1!
    meta.failNextMetaWith503 = 10;
    auto cStillValid = provider->getCredentials().get();
    EXPECT_EQ(cStillValid.accessKeyId, "ASIATMPFSKEY00000001");
    EXPECT_EQ(cStillValid.generation, 1u);
    EXPECT_EQ(provider->fetchCount(), 1u);

    // 5. Concurrent ExpiredToken coalescing (refreshIfStale): 4 parallel fibers fail with gen 1 ->
    //    must coalesce into ONE metadata fetch to gen 2!
    meta.failNextMetaWith503 = 0;
    auto f1 = provider->refreshIfStale(c1.generation);
    auto f2 = provider->refreshIfStale(c1.generation);
    auto f3 = provider->refreshIfStale(c1.generation);
    auto f4 = provider->refreshIfStale(c1.generation);
    auto r1 = f1.get();
    auto r2 = f2.get();
    auto r3 = f3.get();
    auto r4 = f4.get();
    EXPECT_EQ(r1.accessKeyId, "ASIATMPFSKEY00000002");
    EXPECT_EQ(r2.accessKeyId, "ASIATMPFSKEY00000002");
    EXPECT_EQ(r3.accessKeyId, "ASIATMPFSKEY00000002");
    EXPECT_EQ(r4.accessKeyId, "ASIATMPFSKEY00000002");
    EXPECT_EQ(r1.generation, 2u);
    EXPECT_EQ(provider->fetchCount(), 2u);

    // 6. HEAD empty-body HTTP 400 ExpiredToken recovery end-to-end!
    meta.sequence = {
        {"ASIAHEADOLD000000001", "secret-head-1", "tok-head-1", isoUtcOffsetSeconds(3600)},
        {"ASIAHEADNEW000000002", "secret-head-2", "tok-head-2", isoUtcOffsetSeconds(3600)},
    };
    meta.nextIdx = 0;

    MockS3Server s3;
    s3.objects["head-e2e/blob.bin"] = "immutable-data";
    s3.expiredAccessKey = "ASIAHEADOLD000000001";
    s3.expectedAccessKey = "ASIAHEADNEW000000002";
    s3.expectedSessionToken = "tok-head-2";
    s3.start().get();
    auto stopS3 = seastar::defer([&]() noexcept {
        try {
            s3.stop().get();
        } catch (...) {}
    });

    BackupS3Config cfg = s3.makeS3Config("head-e2e");
    cfg.access_key_id.clear();
    cfg.secret_access_key.clear();
    cfg.session_token.clear();
    cfg.credential_provider = "ecs";
    cfg.max_retries = 0;

    auto headProvider = std::make_shared<AwsCredentialsProvider>(opts);
    S3Client client(cfg, nullptr, S3Client::kDefaultRequestTimeoutSec, S3Client::kDefaultStreamTimeoutSec,
                    headProvider);
    client.init().get();
    auto closeClient = seastar::defer([&]() noexcept {
        try {
            client.close().get();
        } catch (...) {}
    });

    // HEAD gets HTTP 400 with EMPTY body (RFC 9110) for ASIAHEADOLD000000001 -> must refresh to
    // ASIAHEADNEW000000002 and return true!
    bool exists = client.headObject("head-e2e/blob.bin").get();
    EXPECT_TRUE(exists);
    EXPECT_EQ(headProvider->fetchCount(), 2u);
    EXPECT_EQ(s3.authErrors, 0u);
}

TEST(BackupAwsCredentialsTest, AutoImdsStaleWhileValidCooldownNullJsonAndSecretSafety) {
    MockAwsMetadataServer meta;
    meta.sequence = {
        {"ASIAEC2AUTO000000001", "secret-ec2-1", "tok-ec2-1", isoUtcOffsetSeconds(60)},  // expires in 60s
    };
    meta.start().get();
    auto stopMeta = seastar::defer([&]() noexcept {
        try {
            meta.stop().get();
        } catch (...) {}
    });

    // 1. In "auto" mode on EC2, a transient IMDS outage during proactive refresh MUST NOT
    //    downgrade valid cached credentials to anonymous, AND cooldown must prevent retry storms!
    {
        AwsCredentialsOptions opts;
        opts.provider = "auto";
        opts.imdsBaseUrl = meta.baseUrl();
        opts.ecsRelativeUriOverride = "";
        opts.ecsFullUriOverride = "";
        opts.imdsDisabledOverride = false;
        opts.metadataMaxRetries = 1;
        opts.staleRetryCooldownSec = 30;

        AwsCredentialsProvider provider(opts);
        auto c1 = provider.getCredentials().get();
        EXPECT_EQ(c1.accessKeyId, "ASIAEC2AUTO000000001");
        EXPECT_TRUE(provider.supportsRefresh());
        uint64_t tokenReqsAfterInit = meta.imdsTokenRequests;

        // Simulate IMDSv2 outage while c1 is within 5m refresh window
        meta.failNextMetaWith503 = 20;
        for (int i = 0; i < 5; ++i) {
            auto c = provider.getCredentials().get();
            // Must keep returning unexpired EC2 creds — NEVER empty anonymous!
            EXPECT_EQ(c.accessKeyId, "ASIAEC2AUTO000000001");
        }
        // Only ONE failed refresh burst (2 attempts) should have fired; the remaining 4 calls hit cooldown!
        EXPECT_EQ(20 - meta.failNextMetaWith503, 2);
        EXPECT_EQ(meta.imdsTokenRequests, tokenReqsAfterInit);
    }

    // 2. JSON null fields parse cleanly, and malformed JSON NEVER leaks SecretAccessKey in exception text!
    {
        meta.failNextMetaWith503 = 0;
        meta.rawOverrideBody =
            R"({"AccessKeyId":"AKIANULLTEST00000001","SecretAccessKey":"sec-null-ok","Token":null,"Expiration":null,"Code":null})";

        AwsCredentialsOptions opts;
        opts.provider = "ecs";
        opts.ecsBaseUrl = meta.baseUrl();
        opts.ecsRelativeUriOverride = meta.expectedEcsPath;
        opts.imdsDisabledOverride = true;
        opts.metadataMaxRetries = 0;

        AwsCredentialsProvider nullProvider(opts);
        auto creds = nullProvider.getCredentials().get();
        EXPECT_EQ(creds.accessKeyId, "AKIANULLTEST00000001");
        EXPECT_TRUE(creds.sessionToken.empty());
        EXPECT_FALSE(creds.expiresAt.has_value());

        // Malformed JSON containing a secret must NOT echo that secret in the thrown exception!
        meta.rawOverrideBody =
            R"({"AccessKeyId":"AKIA","SecretAccessKey":"SUPER_SECRET_VALUE_99999","Token": broken_json})";
        AwsCredentialsProvider badJsonProvider(opts);
        try {
            (void)badJsonProvider.getCredentials().get();
            FAIL() << "Expected JSON parse exception";
        } catch (const std::exception& e) {
            EXPECT_EQ(std::string(e.what()).find("SUPER_SECRET_VALUE_99999"), std::string::npos);
        }
        meta.rawOverrideBody.clear();
    }

    // 3. mergeS3Config isolates per-request static keys from global session_token and global ecs/imds provider,
    //    and "auto" mode resolved to anonymous disables supportsRefresh().
    {
        BackupS3Config base;
        base.bucket = "b";
        base.access_key_id = "GLOBAL_KEY";
        base.secret_access_key = "GLOBAL_SECRET";
        base.credential_provider = "ecs";
        base.session_token = "global-sts-token-must-not-leak";

        S3RequestOverrides ov;
        ov.access_key_id = "PER_REQ_KEY";
        ov.secret_access_key = "PER_REQ_SECRET";
        BackupS3Config merged = SnapshotManager::mergeS3Config(base, ov);
        EXPECT_EQ(merged.credential_provider, "static");
        EXPECT_TRUE(merged.session_token.empty());

        // Partial override must clear the omitted half instead of mixing caller + global secrets!
        S3RequestOverrides partialOv;
        partialOv.access_key_id = "ONLY_KEY";
        BackupS3Config partialMerged = SnapshotManager::mergeS3Config(base, partialOv);
        EXPECT_EQ(partialMerged.access_key_id, "ONLY_KEY");
        EXPECT_TRUE(partialMerged.secret_access_key.empty());
        EXPECT_TRUE(partialMerged.session_token.empty());

        // TOML config with credential_provider="static" and keys supplied later via env must pass validate()!
        TimestarConfig staticTomlCfg;
        staticTomlCfg.backup.s3.bucket = "prod-bucket";
        staticTomlCfg.backup.s3.credential_provider = "static";
        EXPECT_TRUE(staticTomlCfg.validate().empty());

        // Unchanged credentials returned inside refresh buffer must arm cooldown (no metadata storm!)
        meta.failNextMetaWith503 = 0;
        meta.sequence = {
            {"ASIASAMEKEY000000001", "secret-same-1", "tok-same-1", isoUtcOffsetSeconds(60)},
        };
        meta.nextIdx = 0;
        AwsCredentialsOptions sameOpts;
        sameOpts.provider = "ecs";
        sameOpts.ecsBaseUrl = meta.baseUrl();
        sameOpts.ecsRelativeUriOverride = meta.expectedEcsPath;
        sameOpts.imdsDisabledOverride = true;
        sameOpts.staleRetryCooldownSec = 30;
        AwsCredentialsProvider sameProvider(sameOpts);
        for (int i = 0; i < 5; ++i) {
            auto c = sameProvider.getCredentials().get();
            EXPECT_EQ(c.accessKeyId, "ASIASAMEKEY000000001");
        }
        // 1 initial fetch + 1 proactive check that saw unchanged creds and armed 30s cooldown (NOT 5!)
        EXPECT_EQ(sameProvider.fetchCount(), 2u);

        // Empty AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE must error instead of sending unauthenticated request
        const std::string emptyTokDir = makeUniqueTempDir("empty_tok");
        auto cleanEmptyTok = seastar::defer([&]() noexcept {
            std::error_code ec;
            fs::remove_all(emptyTokDir, ec);
        });
        const std::string emptyTokPath = emptyTokDir + "/empty.jwt";
        writeFileAtomicDma(emptyTokPath, "   \n").get();
        AwsCredentialsOptions emptyTokOpts;
        emptyTokOpts.provider = "ecs";
        emptyTokOpts.ecsFullUriOverride = meta.baseUrl() + meta.expectedEcsPath;
        emptyTokOpts.ecsAuthTokenFileOverride = emptyTokPath;
        emptyTokOpts.imdsDisabledOverride = true;
        emptyTokOpts.metadataMaxRetries = 0;
        AwsCredentialsProvider emptyTokProvider(emptyTokOpts);
        EXPECT_THROW(emptyTokProvider.getCredentials().get(), std::runtime_error);

        AwsCredentialsOptions anonAuto;
        anonAuto.provider = "auto";
        anonAuto.ecsRelativeUriOverride = "";
        anonAuto.ecsFullUriOverride = "";
        anonAuto.imdsDisabledOverride = true;
        AwsCredentialsProvider anonProvider(anonAuto);
        auto emptyCreds = anonProvider.getCredentials().get();
        EXPECT_TRUE(emptyCreds.empty());
        EXPECT_FALSE(anonProvider.supportsRefresh());
    }

    // 4. Blackholed TCP connect respects timeout / abort_source promptly (never hangs 127s on tcp_syn_retries)
    {
        seastar::abort_source ab;
        AwsCredentialsOptions bhOpts;
        bhOpts.provider = "imds";
        // RFC 5737 TEST-NET-1 blackhole address; timer must cancel in-flight connect within ~300ms
        bhOpts.imdsBaseUrl = "http://192.0.2.1:81";
        bhOpts.imdsDisabledOverride = false;
        bhOpts.imdsTimeoutMs = 250;
        bhOpts.metadataMaxRetries = 0;

        AwsCredentialsProvider bhProvider(bhOpts, &ab);
        auto t0 = std::chrono::steady_clock::now();
        EXPECT_THROW(bhProvider.getCredentials().get(), std::exception);
        auto elapsedMs = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
        EXPECT_LT(elapsedMs, 2000.0);
    }
}
