#include "docstore_http.hpp"

#include <cstring>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/http/url.hh>

namespace timestar::http {

std::optional<std::vector<std::string>> splitRoutePath(std::string_view raw) {
    std::vector<std::string> out;
    if (!raw.empty() && raw.front() == '/') {
        raw.remove_prefix(1);
    }
    size_t start = 0;
    while (true) {
        const size_t slash = raw.find('/', start);
        const std::string_view part =
            slash == std::string_view::npos ? raw.substr(start) : raw.substr(start, slash - start);
        seastar::sstring decoded;
        if (!seastar::http::internal::path_decode(part, decoded)) {
            return std::nullopt;
        }
        out.emplace_back(decoded.data(), decoded.size());
        if (slash == std::string_view::npos) {
            break;
        }
        start = slash + 1;
    }
    return out;
}

void replyJson(seastar::http::reply& rep, seastar::http::reply::status_type status, std::string body) {
    rep.set_status(status);
    rep._headers["Content-Type"] = "application/json";
    rep._content = std::move(body);
}

void replyForStatus(seastar::http::reply& rep, timestar::docstore::Status status, std::string_view message) {
    using S = timestar::docstore::Status;
    using R = seastar::http::reply::status_type;
    switch (status) {
        case S::Ok:
            rep.set_status(R::ok);
            return;
        case S::NotFound:
            replyJson(rep, R::not_found, jsonError(message.empty() ? "Not found" : message, "NOT_FOUND"));
            return;
        case S::ConditionFailed:
            // Seastar's status enum has no 412; an unlisted code is written
            // as "HTTP/1.1 412 " (empty reason phrase), which is valid.
            replyJson(rep, static_cast<R>(412),
                      jsonError(message.empty() ? "The write's condition did not hold" : message, "CONDITION_FAILED"));
            return;
        case S::BadRequest:
            replyJson(rep, R::bad_request, jsonError(message.empty() ? "Bad request" : message, "INVALID_REQUEST"));
            return;
        case S::TooLarge:
            replyJson(rep, R::payload_too_large,
                      jsonError(message.empty() ? "The item is too large" : message, "TOO_LARGE"));
            return;
        case S::Unavailable:
            replyJson(rep, R::service_unavailable,
                      jsonError(message.empty() ? "The document store is unavailable" : message, "UNAVAILABLE"));
            return;
    }
}

std::string base64Encode(std::string_view in) {
    static constexpr char kAlphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve((in.size() + 2) / 3 * 4);
    size_t i = 0;
    for (; i + 2 < in.size(); i += 3) {
        const uint32_t v = (static_cast<uint8_t>(in[i]) << 16) | (static_cast<uint8_t>(in[i + 1]) << 8) |
                           static_cast<uint8_t>(in[i + 2]);
        out.push_back(kAlphabet[(v >> 18) & 63]);
        out.push_back(kAlphabet[(v >> 12) & 63]);
        out.push_back(kAlphabet[(v >> 6) & 63]);
        out.push_back(kAlphabet[v & 63]);
    }
    if (i + 1 == in.size()) {
        const uint32_t v = static_cast<uint8_t>(in[i]) << 16;
        out.push_back(kAlphabet[(v >> 18) & 63]);
        out.push_back(kAlphabet[(v >> 12) & 63]);
        out.append("==");
    } else if (i + 2 == in.size()) {
        const uint32_t v = (static_cast<uint8_t>(in[i]) << 16) | (static_cast<uint8_t>(in[i + 1]) << 8);
        out.push_back(kAlphabet[(v >> 18) & 63]);
        out.push_back(kAlphabet[(v >> 12) & 63]);
        out.push_back(kAlphabet[(v >> 6) & 63]);
        out.push_back('=');
    }
    return out;
}

seastar::output_stream<char>* sseConnectionStream(const seastar::output_stream<char>& bodyStream) noexcept {
    static_assert(sizeof(seastar::data_sink) == sizeof(void*),
                  "seastar::data_sink layout changed; re-verify sseConnectionStream()");
    // First pointer-sized field of the body stream: data_sink::_dsi (the impl).
    void* implPtr = nullptr;
    std::memcpy(&implPtr, static_cast<const void*>(&bodyStream), sizeof(void*));
    if (implPtr == nullptr) {
        return nullptr;
    }
    // http_chunked_data_sink_impl layout: [data_sink_impl][output_stream<char>& _out].
    // The base is only a vptr in Release, but Seastar's Debug build adds a
    // bookkeeping flag to it, so take its size instead of assuming one pointer.
    constexpr size_t kOutOffset = sizeof(seastar::data_sink_impl);
    static_assert(kOutOffset % alignof(void*) == 0);
    seastar::output_stream<char>* connectionStream = nullptr;
    std::memcpy(&connectionStream, static_cast<const char*>(implPtr) + kOutOffset, sizeof(void*));
    return connectionStream;
}

seastar::future<> sseFlushToSocket(seastar::output_stream<char>& body, seastar::output_stream<char>* conn,
                                   bool probeConnection) {
    co_await body.flush();
    if (conn == nullptr) {
        co_return;
    }
    co_await conn->flush();
    if (probeConnection) {
        co_await seastar::sleep(std::chrono::milliseconds(10));
        co_await conn->flush();
    }
}

}  // namespace timestar::http
