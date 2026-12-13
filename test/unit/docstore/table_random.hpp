#pragma once

// Random attribute values and items for the table store's differential tests.
// The pools are chosen for what goes wrong in text: escapes, a NUL, non-ASCII,
// names that look like the binary marker, numbers in every notation.

#include "../../../lib/docstore/table_value.hpp"

#include <random>
#include <string>
#include <vector>

namespace table_random {

using timestar::docstore::table::AttrValue;

inline const std::vector<std::string>& nestedNames() {
    static const std::vector<std::string> names = {"a",  "b", "c",    "$b",   "$$b", "$$$b", "$c",
                                                   "b$", " ", "k\"q", "n\\s", "é",   "long-name-of-an-attribute",
                                                   "$ss", "$$ss", "$ns", "$$$ns", "$bs", "$$bs"};
    return names;
}

inline const std::vector<std::string>& itemNames() {
    static const std::vector<std::string> names = {"pk", "sk", "$b", "$$b", "data", "list", "n", "é", "with space"};
    return names;
}

// Members from small pools, so that two sets often share some.
inline AttrValue randomSet(std::mt19937_64& rng) {
    using timestar::docstore::table::AttrType;
    static const std::vector<std::string> strings = {"", "a", "b", "q\"uote", "é", "$b", "\x01", "10", "9"};
    static const double numbers[] = {0, 1, -1, 1.5, 10, 9, 1e21, 1e-7, 0.1};
    static const std::vector<std::string> binaries = {"AA==", "/w==", "AQ==", "AAEC", "", "aGk="};
    AttrValue set;
    const int kind = static_cast<int>(rng() % 3);
    set.type = kind == 0 ? AttrType::StringSet : kind == 1 ? AttrType::NumberSet : AttrType::BinarySet;
    const size_t pool = kind == 0 ? strings.size() : kind == 1 ? std::size(numbers) : binaries.size();
    for (size_t i = 0; i < pool; ++i) {
        if (rng() % 3 == 0 || (i + 1 == pool && set.list.empty())) {
            set.list.push_back(kind == 0   ? AttrValue::ofString(strings[i])
                               : kind == 1 ? AttrValue::ofNumber(numbers[i])
                                           : AttrValue::ofBinary(binaries[i]));
        }
    }
    (void)timestar::docstore::table::normalizeSet(set);
    return set;
}

inline bool holdsASet(const AttrValue& value) {
    if (value.isSet()) {
        return true;
    }
    for (const auto& element : value.list) {
        if (holdsASet(element)) {
            return true;
        }
    }
    for (const auto& [name, child] : value.map) {
        if (holdsASet(child)) {
            return true;
        }
    }
    return false;
}

inline AttrValue randomValue(std::mt19937_64& rng, int depth) {
    static const std::vector<std::string> strings = {
        "",
        "a",
        "b",
        "with \"quotes\"",
        "back\\slash",
        "tab\there",
        "line\nbreak",
        std::string("nul\0in", 6),
        "héllo",
        "\xE2\x82\xAC",
        "$b",
        "{\"$b\":\"x\"}",
        "1e5",
        "null",
        "\x01\x1f",
        "a/b",
        std::string(70, 'x'),
        std::string(40, 'y') + "\"" + std::string(40, 'z'),
        "\xF0\x9F\x98\x80 emoji",
        "del\x7f",
    };
    const int pick = static_cast<int>(rng() % (depth >= 4 ? 5 : 7));
    if (rng() % 10 == 0) {
        return randomSet(rng);
    }
    switch (pick) {
        case 0:
            return AttrValue::null();
        case 1:
            return AttrValue::ofBool(rng() % 2 == 0);
        case 2: {
            static const double numbers[] = {0,
                                             1,
                                             2,
                                             -1,
                                             1.5,
                                             -0.25,
                                             1e21,
                                             1e22,
                                             1e-7,
                                             1e-6,
                                             123456789012345,
                                             0.1,
                                             3.14159,
                                             1e100,
                                             -9.99e-100,
                                             9007199254740992.0,
                                             1e-130,
                                             21.5,
                                             1765432100123.0,
                                             0.000123,
                                             1e15,
                                             1e16,
                                             999999999999999.0,
                                             0.001,
                                             -7.25,
                                             42};
            return AttrValue::ofNumber(numbers[rng() % std::size(numbers)]);
        }
        case 3:
            return AttrValue::ofString(strings[rng() % strings.size()]);
        case 4: {
            std::string bytes(rng() % 9, '\0');
            for (auto& c : bytes) {
                c = static_cast<char>(rng());
            }
            return AttrValue::ofBinary(timestar::docstore::table::base64EncodeCanonical(bytes));
        }
        case 5: {
            AttrValue list = AttrValue::ofList();
            const size_t n = rng() % 4;
            for (size_t i = 0; i < n; ++i) {
                list.list.push_back(randomValue(rng, depth + 1));
            }
            return list;
        }
        default: {
            AttrValue map = AttrValue::ofMap();
            const size_t n = rng() % 4;
            for (size_t i = 0; i < n; ++i) {
                map.set(nestedNames()[rng() % nestedNames().size()], randomValue(rng, depth + 1));
            }
            return map;
        }
    }
}

inline AttrValue randomItem(std::mt19937_64& rng) {
    AttrValue item = AttrValue::ofMap();
    const size_t n = 1 + rng() % 6;
    for (size_t i = 0; i < n; ++i) {
        item.set(itemNames()[rng() % itemNames().size()], randomValue(rng, 0));
    }
    return item;
}

}  // namespace table_random
