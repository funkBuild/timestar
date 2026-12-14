#pragma once

// "Is this text already in canonical form?"
//
// Every document is stored in the canonical form writeJson() produces. The
// general way to get there is to parse the client's text into a DOM and write
// it back out — two passes that allocate a node per value. But a client that
// serialises with JSON.stringify (iot-core does) sends text that is ALREADY
// canonical: compact, and with JavaScript's own spelling of every number and
// string, which is what the canonical form was defined to be.
//
// isCanonicalJson() checks that in one pass over the bytes, with no
// allocation. When it says yes, the client's bytes are stored as they are.
//
// It is only ever a performance choice, with the usual contract: it answers
// true ONLY when the text is byte-for-byte what writeJson(parseJson(text))
// would produce. Anything it is not sure of — whitespace, another spelling of
// a number, an escape the writer would not emit, a repeated key, text that is
// not JSON at all — is false, and the caller takes the parse-and-rewrite path,
// which remains the definition. CanonicalVerdictAgreesWithParseAndRewrite
// holds it to that over generated and mutated documents.

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace timestar::docstore {

bool isCanonicalJson(std::string_view text);

// Single-pass streaming canonicaliser: strips JSON whitespace and rewrites
// non-canonical numbers (e.g. 1.0 -> 1, 0.50 -> 0.5) into `out` without
// building a DOM. Returns true iff `out` is byte-for-byte identical to
// writeJson(parseJson(text)); returns false on anything unusual (duplicate
// keys, non-canonical string escapes, depth > 64, invalid JSON) so the caller
// falls back to parseJson + writeJson.
bool canonicalizeJson(std::string_view text, std::string& out);

// For an insert body that is itself canonical — {"document":{…}} or
// {"documents":[{…},…]} — the text of each document, in order. Returns false
// (and leaves `documents` unspecified) for any body it does not recognise
// exactly; the caller then parses the body. As in the parsed route,
// "documents" takes precedence over "document" when both are present.
bool splitCanonicalInsertBody(std::string_view body, std::vector<std::string_view>& documents);

// Whitespace-tolerant streaming variant: parses {"document":{…}} or
// {"documents":[{…},…]}, canonicalises each document into `outArena`, and
// records (offset, length) spans in `outSpans`. Falls back (returns false) on
// duplicate keys, unusual escapes, non-object elements, or invalid JSON.
bool splitAndCanonicalizeInsertBody(std::string_view body, std::string& outArena,
                                    std::vector<std::pair<uint32_t, uint32_t>>& outSpans);

// Strict UTF-8 (no overlong forms, no surrogates, nothing above U+10FFFF).
bool isValidUtf8(std::string_view bytes);

}  // namespace timestar::docstore
