#pragma once

// Adaptive secondary indexes for document collections: the pure parts
// (value encoding, range planning, usage statistics, catalogue records).
// The lifecycle that drives them lives in DocStore (doc_store_index.cpp).
//
// An index is only ever a faster route to the same answer. A query that uses
// one collects candidate ids from it and then runs the full matcher on each
// fetched document, so an index entry is a hint: a stale or over-broad entry
// costs one wasted read, never a wrong result. The one invariant an index
// must keep is the other direction — a READY index holds an entry for every
// document whose value at the indexed path is a scalar.
//
// Entry key:  partitionPrefix | 0x03 | indexId | encodedValue | id   -> ""
//
// encodedValue is type-tagged and byte-comparable, so one index serves both
// equality and range conditions:
//
//   null    0x10
//   false   0x20        true 0x21
//   number  0x30 + 8 bytes (IEEE-754, sign-flipped so byte order = numeric order; -0 stored as +0)
//   string  0x40 + bytes (0x00 escaped as 0x00 0xFF) + terminator
//           terminator 0x00 0x01 = whole string, 0x00 0x02 = cut at kIndexStringCap bytes
//
// A string longer than the cap is indexed by its prefix; every lookup that
// touches such a bucket is a superset, which the matcher then narrows.

#include "doc_json.hpp"
#include "doc_matcher.hpp"

#include <tsl/robin_map.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore {

inline constexpr size_t kIndexStringCap = 128;

// Encoded form of a scalar, or nullopt for an object / array / non-finite number.
std::optional<std::string> encodeIndexValue(const Json& value);

// The same encoding, read straight from a document's canonical text: the entry
// value for the field at a path (`quotedSegments` as raw::lookup takes them).
//   outer nullopt  -> undecided (a path through an array): parse and use
//                     encodeIndexValue on the DOM
//   inner nullopt  -> the document has no entry (field missing, or an object /
//                     array)
// Must agree with encodeIndexValue(getPath(parse(json))) wherever it decides —
// RawIndexValueAgreesWithTheDom.
std::optional<std::optional<std::string>> encodeIndexValueAt(std::string_view canonicalJson,
                                                             const std::vector<std::string>& quotedSegments);

// Splits the part of an entry key after `indexPrefix` into (encodedValue, id).
// nullopt if the bytes are not a well-formed entry.
std::optional<std::pair<std::string_view, std::string_view>> splitIndexEntry(std::string_view afterPrefix);

// The half-open range of entry-key suffixes (after indexPrefix) a condition
// can match. `empty` means no document can match at all.
struct IndexRange {
    std::string start;  // inclusive
    std::string end;    // exclusive; empty = to the end of the index
    bool empty = false;
    bool pointLookup = false;  // every entry in the range has the same value, so ids arrive sorted
};

// True when a condition can be answered (as a superset) from an index on its path.
bool isIndexableCondition(const Matcher::Condition& c);
// The range for an indexable condition.
IndexRange indexRangeFor(const Matcher::Condition& c);

enum class IndexState : uint8_t {
    Building = 1,  // maintained by every write; backfill in progress; not usable by queries
    Ready = 2,
    Dropping = 3,  // definition retired; entries being deleted
};

struct IndexDef {
    uint8_t id = 0;
    std::string path;
    std::vector<std::string> segments;
    std::vector<std::string> quotedSegments;  // each segment as a key in canonical text
    IndexState state = IndexState::Building;

    void setPath(std::string newPath);
    bool automatic = true;
    int64_t createdMs = 0;
    int64_t lastUsedMs = 0;
    int64_t persistedLastUsedMs = 0;
    std::string backfillCursor;  // last document id backfilled (Building)
    uint64_t entries = 0;
    uint64_t uses = 0;         // since process start
    bool taskRunning = false;  // a backfill / drop fiber is active (not persisted)
};

// Decayed usage of one path, from scans that had to examine documents.
struct PathStats {
    double examined = 0;  // documents a scan read while this condition was present
    double matched = 0;   // ...of which this condition alone accepted
    double scans = 0;
    int64_t firstSeenMs = 0;
    int64_t lastUpdateMs = 0;

    void decayTo(int64_t nowMs, double halfLifeMs);
    double wasted() const { return examined > matched ? examined - matched : 0.0; }
    double selectivity() const { return examined > 0 ? matched / examined : 1.0; }
};

// Everything the shard remembers about one collection that is large enough to
// matter. Collections that have never had a large scan have no state at all.
struct CollectionState {
    std::string prefix;  // partitionPrefix
    std::string ns;
    std::string collection;
    std::vector<IndexDef> indexes;
    tsl::robin_map<std::string, PathStats> stats;
    uint64_t approxDocs = 0;  // from the last complete scan / backfill
    uint64_t approxBytes = 0;
    int64_t lastScanMs = 0;
    // Running totals of the scan in progress (a large scan arrives in pages).
    uint64_t scanAccDocs = 0;
    uint64_t scanAccBytes = 0;
    bool creationInFlight = false;  // an automatic index creation is queued

    IndexDef* findIndex(uint8_t id);
    IndexDef* findByPath(std::string_view path);
    bool hasMaintainedIndexes() const;  // any Building or Ready
    size_t liveIndexCount() const;      // Building + Ready
    std::optional<uint8_t> allocateIndexId() const;
};

// Catalogue record (the persisted part of a CollectionState).
std::string encodeCatalogue(const CollectionState& state);
// Returns false for an unreadable record. Fills ns / collection / indexes / approx*.
bool decodeCatalogue(std::string_view value, CollectionState& state);

struct IndexDecisionConfig {
    double createWastedDocs = 50000;
    double maxSelectivity = 0.25;
    int64_t minObservationMs = 600 * 1000;
    uint32_t maxPerCollection = 4;
};

// Paths whose statistics justify an index right now (and that have none).
std::vector<std::string> recommendIndexes(const CollectionState& state, const IndexDecisionConfig& cfg, int64_t nowMs);

}  // namespace timestar::docstore
