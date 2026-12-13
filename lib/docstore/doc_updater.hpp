#pragma once

// The DocumentDb update dialect: a port of iot-core's DocumentUpdater
// (src/documentdb/document_updater.js).
//
//   { "$set": {...}, "$inc": {...}, ..., "<bare key>": <replacement value> }
//
// Thirteen operators: $set $unset $inc $mul $rename $min $max $currentDate
// $addToSet $pop $pull $push $pullAll. A bare (non-$) key replaces that
// top-level field outright and is NOT split on dots.
//
// An update is applied to each matched document independently. (The
// JavaScript stores a $set value in the document by reference, so a later
// command on the same path rewrites the update itself and the NEXT document
// gets a different result; that is not reproduced.)
//
// Held to the JavaScript implementation by golden vectors
// (doc_updater_golden_test.cpp). It reproduces JavaScript's behaviour
// including its oddities (`$mul` of a field holding 0 starts from 1, because
// the original reads the field with `|| 1`; `$unset` and `$rename` create the
// intermediate objects of the paths they walk), with these deliberate
// differences, each of which is an error here where JavaScript coerced or
// silently did nothing:
//
//   - $inc / $mul need numbers on both sides (JavaScript would concatenate a
//     string or coerce a boolean);
//   - an operand that is not an object, $pullAll with a non-array, or a path
//     that walks through a number / string / boolean, is rejected;
//   - $min / $max compare like the matcher: number with number, string with
//     string, never across types.

#include "doc_json.hpp"

#include <cstdint>
#include <expected>
#include <string>
#include <utility>
#include <vector>

namespace timestar::docstore {

class Updater {
public:
    // Validates the update document. The error string is a client error (HTTP 400).
    static std::expected<Updater, std::string> compile(const Json& update);

    // Apply to `doc` in place. `nowMs` is the wall clock for $currentDate.
    // On error the document may be partially modified; callers discard it.
    std::expected<void, std::string> apply(Json& doc, int64_t nowMs) const;

    // Fast route: apply the update directly to a document's canonical JSON text
    // without building a DOM. Returns false (leaving `out` untouched) whenever
    // the update or document is outside the narrow shape it handles — including
    // every error case — so the caller falls back to parse + apply() + writeJson().
    bool textCapable() const { return textCapable_; }
    bool applyToText(std::string_view canonicalJson, int64_t nowMs, std::string& out) const;

private:
    enum class Cmd : uint8_t {
        Set,
        Unset,
        Inc,
        Mul,
        Rename,
        Min,
        Max,
        CurrentDate,
        AddToSet,
        Pop,
        Pull,
        Push,
        PullAll,
        Bare,
    };
    struct Entry {
        std::vector<std::string> path;  // target path (Bare: the single key)
        Json value;
        std::string canonicalValue;  // pre-serialised writeJson(value) for text route ($set / Bare)
    };
    struct Step {
        Cmd cmd;
        std::vector<Entry> entries;
    };
    std::vector<Step> steps_;  // in the update document's own order
    bool textCapable_ = false;
};

// "2026-12-11T10:00:00.000Z" for a millisecond timestamp (Date#toISOString).
std::string isoTimestamp(int64_t epochMs);

}  // namespace timestar::docstore
