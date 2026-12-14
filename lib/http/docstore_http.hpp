#pragma once

// Shared plumbing for the document-store HTTP handlers (/kv and /docdb).

#include "doc_store.hpp"
#include "http_error.hpp"

#include <optional>
#include <seastar/core/future.hh>
#include <seastar/core/iostream.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::http {

// Splits the remainder of a route ("/a/b%2Fc/d") into percent-decoded
// segments. nullopt if Seastar's path decoder rejects a segment.
std::optional<std::vector<std::string>> splitRoutePath(std::string_view rawRemainder);

// Fills `rep` for a store status other than Ok.
void replyForStatus(seastar::http::reply& rep, timestar::docstore::Status status, std::string_view message);

void replyJson(seastar::http::reply& rep, seastar::http::reply::status_type status, std::string body);

std::string base64Encode(std::string_view bytes);

// --- Server-sent events -----------------------------------------------------
//
// Seastar's chunked body stream does not push to the socket on flush(); these
// reach through to the connection stream so each event is delivered when it is
// written. See the long comment on extractConnectionStream() in
// http_stream_handler.cpp, whose implementation these are.
seastar::output_stream<char>* sseConnectionStream(const seastar::output_stream<char>& bodyStream) noexcept;
seastar::future<> sseFlushToSocket(seastar::output_stream<char>& body, seastar::output_stream<char>* conn,
                                   bool probeConnection = false);

}  // namespace timestar::http
