#pragma once

// Direct routes for PutItem: from the request's text to the stored text
// without building the JSON DOM or the attribute values in between.
//
// The general route is parseJson -> wireToAttrMap -> appendStoredItem: three
// passes and an allocation per value, which measured at three quarters of a
// 5 KB put. An SDK serialises items compactly with JSON.stringify's spelling
// of every string, and that is exactly what the stored form is made of, so
// the item's text can be rewritten token by token instead.
//
// As everywhere else, the fast route is only a performance choice.
// wireItemToStored() answers true ONLY when `out` receives byte for byte what
// the general route would store; for anything it is not sure of — an escape
// the canonical writer would not emit, a repeated name, an unknown type tag,
// any error at all — it answers false and the caller takes the general route,
// which remains the definition and the source of every error message.
// DirectPutRouteStoresWhatTheGeneralRouteWould (table_direct_test.cpp) holds
// it to that over generated and mutated items.

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace timestar::docstore::table {

// One top-level attribute of an item that was transcoded directly.
struct WireAttribute {
    std::string_view name;   // as written between the quotes; never contains an escape
    std::string_view typed;  // its typed value in the request text, e.g. {"S":"x"}
};

// `wire` is the text of an item as a client sends it: {"name":{"S":"x"},...}.
// On true, the item's stored form has been appended to `out` and `attributes`
// lists its top-level attributes in order. On false nothing is appended.
bool wireItemToStored(std::string_view wire, std::string& out, std::vector<WireAttribute>& attributes);

// The items of a request's puts, taken out of its body.
struct LiftedItem {
    std::string stored;
    std::vector<WireAttribute> attributes;  // views into the request body
};
struct LiftedItems {
    std::vector<LiftedItem> items;
    // The body with each lifted item replaced by its position in `items`, a
    // number. A body in which some put's Item is not an object is not lifted
    // at all, so a number found there is always one of these.
    std::string rest;
};

// Where a request keeps its puts' items.
enum class ItemPlacement : uint8_t { PutItem, BatchWriteItem, TransactWriteItems };

// Walks `body` once and lifts every item that can be written directly; an item
// that cannot stays where it is, for the general route to read. False when
// nothing was lifted or the body is not a shape this is sure of: use the body
// itself then. The rest is not validated: parse it.
bool liftItems(std::string_view body, ItemPlacement placement, LiftedItems& lifted);
// Overload that recycles LiftedItem stored/attributes heap buffers from `pool`
// (avoiding per-item allocations on hot PutItem/BatchWriteItem/Transact paths).
bool liftItems(std::string_view body, ItemPlacement placement, LiftedItems& lifted, std::vector<LiftedItem>& pool);
// Returns `lifted.items` buffers to `pool` (capping pool size and per-buffer capacity).
void recycleLiftedItems(LiftedItems& lifted, std::vector<LiftedItem>& pool);

}  // namespace timestar::docstore::table
