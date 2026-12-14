#pragma once

// Shared helpers for the document-store tests.

#include "../../../lib/docstore/doc_json.hpp"

#include <gtest/gtest.h>

#include <fstream>
#include <string>
#include <vector>

namespace docstore_test {

using timestar::docstore::Json;
using timestar::docstore::JsonArray;
using timestar::docstore::JsonObject;

inline Json parse(std::string_view text) {
    Json out;
    auto err = timestar::docstore::parseJson(text, out);
    EXPECT_FALSE(err.has_value()) << "bad test JSON: " << text << " — " << (err ? *err : "");
    return out;
}

// Deep equality that ignores object key order (JavaScript reorders
// integer-like keys; the store keeps insertion order).
inline bool deepEqual(const Json& a, const Json& b) {
    if (a.data.index() != b.data.index()) {
        return false;
    }
    if (const auto* ao = a.get_if<JsonObject>()) {
        const auto& bo = *b.get_if<JsonObject>();
        if (ao->size() != bo.size()) {
            return false;
        }
        for (const auto& [k, v] : *ao) {
            auto it = bo.find(std::string_view(k));
            if (it == bo.end() || !deepEqual(v, it->second)) {
                return false;
            }
        }
        return true;
    }
    if (const auto* aa = a.get_if<JsonArray>()) {
        const auto& ba = *b.get_if<JsonArray>();
        if (aa->size() != ba.size()) {
            return false;
        }
        for (size_t i = 0; i < aa->size(); ++i) {
            if (!deepEqual((*aa)[i], ba[i])) {
                return false;
            }
        }
        return true;
    }
    return timestar::docstore::writeJson(a) == timestar::docstore::writeJson(b);
}

// Golden vectors generated from iot-core's JavaScript
// (test/fixtures/docdb/generate_vectors.mjs). HTTP_LIB_DIR is <src>/lib/http.
inline std::string fixturePath(const std::string& name) {
#ifdef HTTP_LIB_DIR
    return std::string(HTTP_LIB_DIR) + "/../../test/fixtures/docdb/" + name;
#else
    return "../test/fixtures/docdb/" + name;
#endif
}

inline std::vector<std::string> readLines(const std::string& path) {
    std::vector<std::string> lines;
    std::ifstream in(path);
    std::string line;
    while (std::getline(in, line)) {
        if (!line.empty()) {
            lines.push_back(std::move(line));
        }
    }
    return lines;
}

inline bool hasTag(const Json& vector, std::string_view tag) {
    const auto& obj = *vector.get_if<JsonObject>();
    auto it = obj.find(std::string_view("tags"));
    if (it == obj.end()) {
        return false;
    }
    for (const auto& t : *it->second.get_if<JsonArray>()) {
        if (*t.get_if<std::string>() == tag) {
            return true;
        }
    }
    return false;
}

inline const Json& field(const Json& object, std::string_view key) {
    return object.get_if<JsonObject>()->find(key)->second;
}

}  // namespace docstore_test
