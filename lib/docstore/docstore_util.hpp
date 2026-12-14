#pragma once

#include <tsl/robin_map.h>

#include <functional>
#include <string>
#include <string_view>

namespace timestar::docstore {

// A string-keyed map that can be probed with a string_view. Every query and
// every write looks its partition up in one or two of these; without
// heterogeneous lookup each probe would allocate a std::string just to ask.
struct StringViewHash {
    using is_transparent = void;
    size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
};
struct StringViewEqual {
    using is_transparent = void;
    bool operator()(std::string_view a, std::string_view b) const noexcept { return a == b; }
};
template <class V>
using StringMap = tsl::robin_map<std::string, V, StringViewHash, StringViewEqual>;

}  // namespace timestar::docstore
