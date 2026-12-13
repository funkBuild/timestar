#pragma once

// JSON values as the document store sees them.
//
// Documents are parsed into Glaze's generic value (objects keep insertion
// order, every number is a double — the same model JavaScript has, which is
// what iot-core's DocumentDb was written against) and stored in ONE canonical
// compact form produced by writeJson(). That canonical form is a contract:
//
//   - "an update that changes nothing writes nothing" compares canonical bytes;
//   - the matcher's byte-needle prefilter searches stored bytes for
//     `"key":value` and is only sound because every stored body, and every
//     needle, comes out of the same writer.
//
// Numbers are written exactly as ECMAScript's Number::toString does, so a
// document that round-trips through the store keeps the bytes
// JSON.stringify would have produced for it.

#include <glaze/json.hpp>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore {

using Json = glz::generic;
using JsonObject = Json::object_t;
using JsonArray = Json::array_t;

// Parse `text` into `out`. Returns an error message on failure.
std::optional<std::string> parseJson(std::string_view text, Json& out);

// Canonical compact serialisation. Non-finite numbers are written as null and
// -0 as 0, as JSON.stringify does.
void appendJson(std::string& out, const Json& value);
std::string writeJson(const Json& value);
void appendJsonString(std::string& out, std::string_view s);

// ECMAScript Number::toString (radix 10).
void appendJsNumber(std::string& out, double value);
// The definition of appendJsNumber: shortest round-trip digits, laid out as
// Number::toString lays them out. appendJsNumber takes shortcuts for whole
// numbers and short decimals and must write exactly these bytes.
void appendJsNumberGeneral(std::string& out, double value);

inline bool isScalar(const Json& v) {
    return !v.holds<JsonObject>() && !v.holds<JsonArray>();
}

// JavaScript truthiness of a JSON value.
bool truthy(const Json& v);

// `===` between two JSON values as iot-core's matcher uses it: scalars compare
// by type and value; two objects or two arrays are never equal (in JavaScript
// they are distinct references). `a == nullptr` means "undefined".
bool strictEquals(const Json* a, const Json& b);

// Relational comparison restricted to like types: number with number, string
// with string (byte order). Anything else is "not comparable" and every
// operator answers false — the store does not reproduce JavaScript's
// coercions here. Returns <0, 0, >0, or nullopt.
std::optional<int> compareLike(const Json* a, const Json& b);

// Split a dotted path into its segments ("a.b.0" -> a, b, 0).
std::vector<std::string> splitPath(std::string_view path);

// Follow `segments` from `root` the way iot-core's matcher does
// (`o ? o[k] : undefined` at each step): through object properties, array
// indices and an array's "length". Returns nullptr for "undefined". A
// synthesised value (an array's length) is placed in `scratch`.
const Json* getPath(const Json& root, const std::vector<std::string>& segments, Json& scratch);

// True for the canonical decimal form of an array index ("0", "17"; not "01",
// "-1", "1.0"). `index` receives the value.
bool parseArrayIndex(std::string_view s, size_t& index);

}  // namespace timestar::docstore
