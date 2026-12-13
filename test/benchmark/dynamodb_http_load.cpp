// Load generator for the DynamoDB protocol endpoint, over real sockets.
//
// table_benchmark measures the server's work from inside the process; this
// measures what a client sees: requests per second through the HTTP server,
// with many keep-alive connections, against a running timestar_http_server
// (document store enabled).
//
//   dynamodb_http_load [--host H] [--port P] [--connections N] [--seconds S]
//                      [--devices N] [--workload get|put|update|mix|query]
//                      [--token T] [--no-load]
//
// It creates a table of 5 KB device shadows (the shape of table_benchmark's),
// loads `--devices` of them, then runs the workload for `--seconds` on every
// connection and prints requests per second and latency percentiles. `mix` is
// 70% GetItem, 20% UpdateItem, 10% PutItem.
//
// Plain POSIX sockets and threads, one blocking connection per thread: no
// Seastar, so it does not compete with the server for a reactor and builds
// anywhere.

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <random>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct Options {
    std::string host = "127.0.0.1";
    int port = 8086;
    int connections = 32;
    int seconds = 10;
    int devices = 2000;
    std::string workload = "mix";
    std::string token;
    bool load = true;
};

std::string shadowItem(int device, int version) {
    char buf[256];
    std::string item;
    item.reserve(5000);
    std::snprintf(buf, sizeof(buf),
                  "{\"deviceId\":{\"S\":\"device-%05d\"},\"shadowName\":{\"S\":\"default\"},\"version\":{\"N\":\"%d\"},"
                  "\"projectId\":{\"S\":\"proj-%d\"},\"updatedAt\":{\"N\":\"%lld\"},\"reportedState\":{\"M\":{",
                  device, version, device % 50, 1765432100000LL + version);
    item += buf;
    for (int s = 0; s < 60; ++s) {
        std::snprintf(buf, sizeof(buf), "%s\"sensor%02d\":{\"N\":\"%.1f\"}", s ? "," : "", s,
                      20.5 + (device + s + version) % 40);
        item += buf;
    }
    item += "}},\"metadata\":{\"M\":{";
    for (int s = 0; s < 60; ++s) {
        std::snprintf(buf, sizeof(buf), "%s\"sensor%02d\":{\"M\":{\"timestamp\":{\"N\":\"%d\"}}}", s ? "," : "", s,
                      1765432100 + (version + s) % 1000);
        item += buf;
    }
    item += "}}}";
    return item;
}

std::string shadowKey(int device) {
    char buf[160];
    std::snprintf(buf, sizeof(buf),
                  "\"TableName\":\"LoadShadow\",\"Key\":{\"deviceId\":{\"S\":\"device-%05d\"},\"shadowName\":{\"S\":"
                  "\"default\"}}",
                  device);
    return buf;
}

class Connection {
public:
    Connection(const Options& opt) : opt_(opt) {
        addrinfo hints{};
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* res = nullptr;
        if (getaddrinfo(opt.host.c_str(), std::to_string(opt.port).c_str(), &hints, &res) != 0 || !res) {
            std::perror("getaddrinfo");
            std::exit(1);
        }
        fd_ = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
        if (fd_ < 0 || connect(fd_, res->ai_addr, res->ai_addrlen) != 0) {
            std::perror("connect");
            std::exit(1);
        }
        freeaddrinfo(res);
        int one = 1;
        setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        in_.resize(1 << 16);
    }
    ~Connection() {
        if (fd_ >= 0) {
            close(fd_);
        }
    }
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    // Sends one request; returns the HTTP status and leaves the body in `body`.
    int call(std::string_view operation, std::string_view payload, std::string& body) {
        out_.clear();
        out_ += "POST /dynamodb HTTP/1.1\r\nHost: ";
        out_ += opt_.host;
        out_ += "\r\nContent-Type: application/x-amz-json-1.0\r\nX-Amz-Target: DynamoDB_20120810.";
        out_ += operation;
        if (!opt_.token.empty()) {
            out_ += "\r\nAuthorization: Bearer ";
            out_ += opt_.token;
        }
        out_ += "\r\nContent-Length: ";
        out_ += std::to_string(payload.size());
        out_ += "\r\n\r\n";
        out_ += payload;
        size_t sent = 0;
        while (sent < out_.size()) {
            const ssize_t n = send(fd_, out_.data() + sent, out_.size() - sent, MSG_NOSIGNAL);
            if (n <= 0) {
                std::perror("send");
                std::exit(1);
            }
            sent += static_cast<size_t>(n);
        }
        // Headers.
        size_t have = 0;
        size_t headerEnd = std::string::npos;
        while (headerEnd == std::string::npos) {
            if (have == in_.size()) {
                in_.resize(in_.size() * 2);
            }
            const ssize_t n = recv(fd_, in_.data() + have, in_.size() - have, 0);
            if (n <= 0) {
                std::fprintf(stderr, "connection closed by the server\n");
                std::exit(1);
            }
            have += static_cast<size_t>(n);
            headerEnd = std::string_view(in_.data(), have).find("\r\n\r\n");
        }
        const std::string_view head(in_.data(), headerEnd);
        const int status = std::atoi(in_.data() + 9);
        size_t length = 0;
        for (size_t at = 0; at < head.size();) {
            const size_t eol = std::min(head.find("\r\n", at), head.size());
            const std::string_view line = head.substr(at, eol - at);
            if (line.size() > 15 && strncasecmp(line.data(), "content-length:", 15) == 0) {
                length = static_cast<size_t>(std::atoll(line.data() + 15));
            }
            at = eol + 2;
        }
        const size_t bodyStart = headerEnd + 4;
        body.assign(in_.data() + bodyStart, std::min(have - bodyStart, length));
        while (body.size() < length) {
            const ssize_t n = recv(fd_, in_.data(), std::min(in_.size(), length - body.size()), 0);
            if (n <= 0) {
                std::fprintf(stderr, "connection closed by the server mid-body\n");
                std::exit(1);
            }
            body.append(in_.data(), static_cast<size_t>(n));
        }
        return status;
    }

private:
    const Options& opt_;
    int fd_ = -1;
    std::string out_;
    std::string in_;
};

struct WorkerResult {
    uint64_t requests = 0;
    uint64_t errors = 0;
    uint64_t bytesIn = 0;
    std::vector<uint32_t> latenciesUs;
};

void worker(const Options& opt, int id, const std::atomic<bool>& go, const std::atomic<bool>& stop,
            WorkerResult& result) {
    Connection connection(opt);
    std::mt19937_64 rng(static_cast<uint64_t>(id) * 7919 + 1);
    std::string body;
    std::string request;
    int version = 1000000 + id * 1000000;
    result.latenciesUs.reserve(1 << 20);
    while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    while (!stop.load(std::memory_order_relaxed)) {
        const int device = static_cast<int>(rng() % static_cast<uint64_t>(opt.devices));
        std::string_view operation;
        const uint64_t roll = rng() % 10;
        const bool get = opt.workload == "get" || (opt.workload == "mix" && roll < 7);
        const bool update = opt.workload == "update" || (opt.workload == "mix" && roll >= 7 && roll < 9);
        if (opt.workload == "query") {
            operation = "Query";
            request = "{\"TableName\":\"LoadShadow\",\"KeyConditionExpression\":\"deviceId = :d\","
                      "\"ExpressionAttributeValues\":{\":d\":{\"S\":\"device-";
            char buf[16];
            std::snprintf(buf, sizeof(buf), "%05d", device);
            request += buf;
            request += "\"}}}";
        } else if (get) {
            operation = "GetItem";
            request = "{" + shadowKey(device) + "}";
        } else if (update) {
            operation = "UpdateItem";
            request = "{" + shadowKey(device) +
                      ",\"UpdateExpression\":\"SET reportedState.sensor07 = :t ADD updates :one\","
                      "\"ExpressionAttributeValues\":{\":t\":{\"N\":\"21.5\"},\":one\":{\"N\":\"1\"}}}";
        } else {
            operation = "PutItem";
            request = "{\"TableName\":\"LoadShadow\",\"Item\":" + shadowItem(device, ++version) + "}";
        }
        const auto t0 = Clock::now();
        const int status = connection.call(operation, request, body);
        const auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count();
        ++result.requests;
        result.bytesIn += body.size();
        if (status != 200) {
            if (result.errors++ == 0) {
                std::fprintf(stderr, "request failed (%d): %.300s\n", status, body.c_str());
            }
        }
        result.latenciesUs.push_back(static_cast<uint32_t>(std::min<long long>(us, UINT32_MAX)));
    }
}

}  // namespace

int main(int argc, char** argv) {
    Options opt;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        const auto next = [&]() -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "%s needs a value\n", argv[i]);
                std::exit(2);
            }
            return argv[++i];
        };
        if (arg == "--host") {
            opt.host = next();
        } else if (arg == "--port") {
            opt.port = std::atoi(next());
        } else if (arg == "--connections") {
            opt.connections = std::atoi(next());
        } else if (arg == "--seconds") {
            opt.seconds = std::atoi(next());
        } else if (arg == "--devices") {
            opt.devices = std::atoi(next());
        } else if (arg == "--workload") {
            opt.workload = next();
        } else if (arg == "--token") {
            opt.token = next();
        } else if (arg == "--no-load") {
            opt.load = false;
        } else {
            std::fprintf(stderr, "unknown option %s\n", argv[i]);
            return 2;
        }
    }

    if (opt.load) {
        Connection setup(opt);
        std::string body;
        const int created = setup.call(
            "CreateTable",
            "{\"TableName\":\"LoadShadow\",\"BillingMode\":\"PAY_PER_REQUEST\",\"KeySchema\":[{\"AttributeName\":"
            "\"deviceId\",\"KeyType\":\"HASH\"},{\"AttributeName\":\"shadowName\",\"KeyType\":\"RANGE\"}],"
            "\"AttributeDefinitions\":[{\"AttributeName\":\"deviceId\",\"AttributeType\":\"S\"},{\"AttributeName\":"
            "\"shadowName\",\"AttributeType\":\"S\"},{\"AttributeName\":\"projectId\",\"AttributeType\":\"S\"}],"
            "\"GlobalSecondaryIndexes\":[{\"IndexName\":\"by-projectId\",\"KeySchema\":[{\"AttributeName\":"
            "\"projectId\",\"KeyType\":\"HASH\"}],\"Projection\":{\"ProjectionType\":\"ALL\"}}]}",
            body);
        if (created != 200 && body.find("ResourceInUseException") == std::string::npos) {
            std::fprintf(stderr, "CreateTable failed (%d): %s\n", created, body.c_str());
            return 1;
        }
        for (int d = 0; d < opt.devices; ++d) {
            const std::string request = "{\"TableName\":\"LoadShadow\",\"Item\":" + shadowItem(d, 1) + "}";
            if (setup.call("PutItem", request, body) != 200) {
                std::fprintf(stderr, "loading failed: %s\n", body.c_str());
                return 1;
            }
        }
    }

    std::vector<WorkerResult> results(static_cast<size_t>(opt.connections));
    std::vector<std::thread> threads;
    std::atomic<bool> go{false};
    std::atomic<bool> stop{false};
    for (int i = 0; i < opt.connections; ++i) {
        threads.emplace_back(worker, std::cref(opt), i, std::cref(go), std::cref(stop),
                             std::ref(results[static_cast<size_t>(i)]));
    }
    const auto t0 = Clock::now();
    go.store(true, std::memory_order_release);
    std::this_thread::sleep_for(std::chrono::seconds(opt.seconds));
    stop.store(true);
    for (auto& t : threads) {
        t.join();
    }
    const double elapsed = std::chrono::duration<double>(Clock::now() - t0).count();

    uint64_t requests = 0;
    uint64_t errors = 0;
    uint64_t bytesIn = 0;
    std::vector<uint32_t> all;
    for (auto& r : results) {
        requests += r.requests;
        errors += r.errors;
        bytesIn += r.bytesIn;
        all.insert(all.end(), r.latenciesUs.begin(), r.latenciesUs.end());
    }
    std::sort(all.begin(), all.end());
    const auto pct = [&](double p) {
        return all.empty() ? 0u : all[std::min(all.size() - 1, static_cast<size_t>(p * static_cast<double>(all.size())))];
    };
    std::printf("workload=%s connections=%d seconds=%.1f requests=%llu errors=%llu\n", opt.workload.c_str(),
                opt.connections, elapsed, static_cast<unsigned long long>(requests),
                static_cast<unsigned long long>(errors));
    std::printf("requests/s=%.0f  latency us: p50=%u p90=%u p99=%u p99.9=%u max=%u  reply MB/s=%.1f\n",
                static_cast<double>(requests) / elapsed, pct(0.50), pct(0.90), pct(0.99), pct(0.999),
                all.empty() ? 0u : all.back(), static_cast<double>(bytesIn) / elapsed / 1048576.0);
    return errors ? 1 : 0;
}
