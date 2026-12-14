#pragma once

// Attribute values of the table store, and their three spellings.
//
//   wire     DynamoDB's typed JSON:  {"S":"x"}  {"N":"1.5"}  {"M":{...}}
//   stored   canonical compact JSON, the same form writeJson() produces for
//            documents:  "x"  1.5  {...}
//   memory   AttrValue (below)
//
// Stored items are plain JSON so that every front-end reads the same bytes
// (the native JSON API will return them as they are). Two DynamoDB types have
// no JSON counterpart:
//
//   N  is a decimal with 38 significant digits. A stored number is an IEEE
//      double. A value a double cannot hold EXACTLY (it would not print back
//      as the digits that were sent) is refused, never rounded.
//   B  is stored as the one-key object {"$b":"<canonical base64>"}. A map that
//      would be mistaken for one (a nested map whose only key is "$b",
//      "$$b", ...) is stored with one more '$' on that key and read back with
//      it removed, so the two can never be confused. The root item is always a
//      map and is exempt.
//
// Sets (SS, NS, BS) are not supported and are refused by name.

#include "doc_json.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace timestar::docstore::table {

enum class AttrType : uint8_t { Null, Bool, Number, String, Binary, List, Map, StringSet, NumberSet, BinarySet };

struct AttrValue;
using AttrList = std::vector<AttrValue>;
// Insertion order, unique names. Items have tens of attributes; a linear
// probe beats a hash table at that size and keeps the stored order stable.
using AttrMap = std::vector<std::pair<std::string, AttrValue>>;

struct AttrValue {
    AttrType type = AttrType::Null;
    bool boolean = false;
    double number = 0;
    std::string text;  // String: UTF-8. Binary: canonical base64 (padded, zero trailing bits).
    // List: its elements. A set: its members, each a String, Number or Binary,
    // distinct and in order (normalizeSet). DynamoDB leaves a set's order
    // undefined; keeping one makes equal sets the same bytes.
    AttrList list;
    AttrMap map;

    static AttrValue null() { return {}; }
    static AttrValue ofBool(bool b) {
        AttrValue v;
        v.type = AttrType::Bool;
        v.boolean = b;
        return v;
    }
    static AttrValue ofNumber(double n) {
        AttrValue v;
        v.type = AttrType::Number;
        v.number = n;
        return v;
    }
    static AttrValue ofString(std::string s) {
        AttrValue v;
        v.type = AttrType::String;
        v.text = std::move(s);
        return v;
    }
    static AttrValue ofBinary(std::string canonicalBase64) {
        AttrValue v;
        v.type = AttrType::Binary;
        v.text = std::move(canonicalBase64);
        return v;
    }
    static AttrValue ofList() {
        AttrValue v;
        v.type = AttrType::List;
        return v;
    }
    static AttrValue ofMap() {
        AttrValue v;
        v.type = AttrType::Map;
        return v;
    }

    bool isMap() const { return type == AttrType::Map; }
    bool isList() const { return type == AttrType::List; }
    bool isSet() const { return type >= AttrType::StringSet; }

    // Map access (the value must be a Map).
    const AttrValue* find(std::string_view name) const;
    AttrValue* find(std::string_view name);
    // Replaces an existing attribute in place, or appends.
    AttrValue& set(std::string_view name, AttrValue value);
    bool erase(std::string_view name);
};

// DynamoDB's name for a type: "S", "N", "B", "BOOL", "NULL", "L", "M", "SS", "NS", "BS".
std::string_view typeName(AttrType type);

// ------------------------------------------------------------------ numbers

// Parses a DynamoDB number. On failure returns the reason (DynamoDB's wording
// where the rule is DynamoDB's; ours where the value is not exactly a double).
std::optional<std::string> parseWireNumber(std::string_view text, double& out);
// Plain decimal notation with the shortest digits that read back as `value`,
// which is how DynamoDB prints numbers ("1000000000000000000000", "0.0000001").
void appendPlainNumber(std::string& out, double value);
// a + b (or a - b) as DECIMAL arithmetic on the digits each double prints as:
// 0.1 + 0.2 is 0.3. nullopt when the exact result is not a double.
std::optional<double> decimalAdd(double a, double b, bool subtract);

// ------------------------------------------------------------------- binary

// True when `text` is canonical base64 (alphabet, padding, zero trailing bits).
bool isCanonicalBase64(std::string_view text);
// Decodes padded or unpadded base64. nullopt for a character outside the alphabet.
std::optional<std::string> base64Decode(std::string_view text);
std::string base64EncodeCanonical(std::string_view bytes);
// Bytes a canonical base64 string decodes to.
size_t base64DecodedSize(std::string_view canonical);

// --------------------------------------------------------------------- wire

inline constexpr int kMaxNesting = 32;  // DynamoDB's limit on nested lists and maps

// One typed value ({"S":"x"}). Returns the reason on failure.
std::optional<std::string> wireToAttr(const Json& typed, AttrValue& out, int depth = 0);
// An item or key: {"name": typed, ...}. `out` becomes a Map.
std::optional<std::string> wireToAttrMap(const Json& object, AttrValue& out);
void appendWire(std::string& out, const AttrValue& value);
// {"name":typed,...}
void appendWireMap(std::string& out, const AttrValue& map);

// --------------------------------------------------------------------- sets

// Sorts a set's members. False if two of them are equal.
bool normalizeSet(AttrValue& set);
// set := set ∪ other, set := set \ other; both of the same set type.
void uniteSets(AttrValue& set, const AttrValue& other);
void subtractSet(AttrValue& set, const AttrValue& other);

// ------------------------------------------------------------------- stored

// A type JSON does not have is stored as an object with one member named for
// it: {"$b":"<base64>"}, {"$ss":["a"]}, {"$ns":[1]}, {"$bs":["<base64>"]}. An
// ordinary nested map that would look like one — a single member with such a
// name, however many '$' it starts with — is stored with one more '$'.
bool isTypeMarker(std::string_view key);

// Canonical JSON of an item (`item` must be a Map).
void appendStoredItem(std::string& out, const AttrValue& item);
// Canonical JSON of one value INSIDE an item (an attribute's value, a list
// element): what appendStoredItem writes for it there.
void appendStoredValue(std::string& out, const AttrValue& value);
// Parses what appendStoredItem wrote. False for anything else.
bool parseStoredItem(std::string_view text, AttrValue& out);
// Stored text straight to the wire form, with no AttrValue in between. The
// result is byte-for-byte appendWireMap(parseStoredItem(text)) — the fast
// route for reads, held to that definition by a test. False if `text` is not
// a stored item (nothing is appended then).
bool storedItemToWire(std::string& out, std::string_view text);
// One value of a stored item (the text of an attribute's value) to its typed
// wire form, e.g. 5 -> {"N":"5"}. False, with nothing appended, if `text` is
// not exactly one stored value.
bool storedValueToWire(std::string& out, std::string_view text);

// --------------------------------------------------------------- comparison

// DynamoDB equality: same type and same value; lists by position, maps by name.
bool attrEquals(const AttrValue& a, const AttrValue& b);
// Ordering, defined only between two strings, two numbers or two binaries
// (strings and binaries by unsigned byte). nullopt otherwise.
std::optional<int> attrCompare(const AttrValue& a, const AttrValue& b);

// ---------------------------------------------------------------- key bytes
//
// Order-preserving encodings for key attributes. A number is its double with
// the sign bit flipped (all bits flipped when negative), big-endian: eight
// bytes that sort numerically. A string that is followed by more key is
// written with 0x00 escaped as 0x00 0xFF and terminated by 0x00 0x00, which
// sorts exactly as the raw bytes do; a string that ends the key is written
// raw.

void appendKeyNumber(std::string& out, double value);
double decodeKeyNumber(std::string_view eightBytes);
void appendKeyStringEscaped(std::string& out, std::string_view s);  // no terminator
void appendKeyStringTerminated(std::string& out, std::string_view s);
// Reads a terminated string at the front of `key`, removes it (terminator
// included) from the view and returns the decoded bytes. nullopt if no
// terminator is found.
std::optional<std::string> takeKeyString(std::string_view& key);

}  // namespace timestar::docstore::table
