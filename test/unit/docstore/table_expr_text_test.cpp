// Conditions, updates and projections evaluated on an item's stored text
// (table_expr_text.cpp). Each is a faster route to what the value route
// answers, so every test compares the two over random items and random
// expressions: where the text route answers, the answers must be the same;
// where it is not sure it must leave nothing behind. A few directed cases
// then check that the shapes the routes exist for are in fact decided by them.

#include "../../../lib/docstore/table_expr.hpp"
#include "table_random.hpp"

#include <gtest/gtest.h>

#include <random>
#include <string>
#include <vector>

using namespace timestar::docstore;
using namespace timestar::docstore::table;
using table_random::randomItem;
using table_random::randomValue;

namespace {

std::string stored(const AttrValue& item) {
    std::string out;
    appendStoredItem(out, item);
    return out;
}

// Builds expression text over an item, with every name and value behind a
// placeholder (so reserved words and odd names are not the generator's problem).
class Builder {
public:
    Builder(std::mt19937_64& rng, const AttrValue& item) : rng_(rng), item_(item) {}

    Placeholders placeholders;

    std::string name(const std::string& attribute) {
        for (const auto& [placeholder, existing] : placeholders.names) {
            if (existing == attribute) {
                return placeholder;
            }
        }
        std::string placeholder = "#n" + std::to_string(placeholders.names.size());
        placeholders.addName(placeholder, attribute);
        return placeholder;
    }

    std::string value(AttrValue v) {
        std::string placeholder = ":v" + std::to_string(placeholders.values.size());
        placeholders.addValue(placeholder, std::move(v));
        return placeholder;
    }

    // A document path, usually one that exists. `resolved` is what it names.
    std::string path(const AttrValue** resolved = nullptr, bool namesOnly = false) {
        std::string out;
        const AttrValue* cur = &item_;
        for (int depth = 0; depth < 4; ++depth) {
            if (cur && cur->isMap() && !cur->map.empty() && rng_() % 8 != 0) {
                const auto& member = cur->map[rng_() % cur->map.size()];
                out += (out.empty() ? "" : ".") + name(member.first);
                cur = &member.second;
            } else if (cur && cur->isList() && !cur->list.empty() && !out.empty() && !namesOnly && rng_() % 3 != 0) {
                const size_t index = rng_() % (cur->list.size() + 1);
                out += "[" + std::to_string(index) + "]";
                cur = index < cur->list.size() ? &cur->list[index] : nullptr;
            } else {
                // Something that is probably not there.
                const auto& pool = out.empty() ? table_random::itemNames() : table_random::nestedNames();
                const std::string& chosen = pool[rng_() % pool.size()];
                out += (out.empty() ? "" : ".") + name(chosen);
                cur = cur && cur->isMap() ? cur->find(chosen) : nullptr;
            }
            if (!cur || !(cur->isMap() || cur->isList()) || rng_() % 2 == 0) {
                break;
            }
        }
        if (resolved) {
            *resolved = cur;
        }
        return out;
    }

    // A constant: often the very value at the path, so comparisons are not all false.
    std::string constant(const AttrValue* at) {
        if (at && rng_() % 2 == 0) {
            return value(*at);
        }
        return value(randomValue(rng_, 4));
    }

    std::string leaf() {
        const AttrValue* at = nullptr;
        const std::string p = path(&at);
        static const char* const kOps[] = {"=", "<>", "<", "<=", ">", ">="};
        switch (rng_() % 12) {
            case 0:
                return "attribute_exists(" + p + ")";
            case 1:
                return "attribute_not_exists(" + p + ")";
            case 2:
            case 3:
            case 4:
            case 5:
            case 6:
                return p + " " + kOps[rng_() % 6] + " " + constant(at);
            case 7:
                return constant(at) + " " + kOps[rng_() % 6] + " " + p;
            case 8:
                return p + " BETWEEN " + constant(at) + " AND " + constant(at);
            case 9:
                switch (rng_() % 4) {
                    case 0:
                        return "begins_with(" + p + ", " + constant(at) + ")";
                    case 1:
                        return "contains(" + p + ", " + constant(at) + ")";
                    case 2:
                        return "size(" + p + ") > " + value(AttrValue::ofNumber(static_cast<double>(rng_() % 4)));
                    default:
                        return p + " IN (" + constant(at) + ", " + constant(at) + ")";
                }
            case 10:
                return "attribute_type(" + p + ", " + value(AttrValue::ofString(rng_() % 2 ? "S" : "N")) + ")";
            default:
                return p + " = " + path();
        }
    }

    std::string condition(int depth = 0) {
        if (depth >= 2 || rng_() % 3 == 0) {
            return leaf();
        }
        switch (rng_() % 3) {
            case 0:
                return "(" + condition(depth + 1) + ") AND (" + condition(depth + 1) + ")";
            case 1:
                return "(" + condition(depth + 1) + ") OR (" + condition(depth + 1) + ")";
            default:
                return "NOT (" + condition(depth + 1) + ")";
        }
    }

    std::string update() {
        std::vector<std::string> sets;
        std::vector<std::string> adds;
        std::vector<std::string> removes;
        const size_t actions = 1 + rng_() % 3;
        for (size_t i = 0; i < actions; ++i) {
            const AttrValue* at = nullptr;
            const std::string p = path(&at, rng_() % 6 != 0);
            switch (rng_() % 10) {
                case 0:
                case 1:
                case 2:
                case 3:
                    sets.push_back(p + " = " + value(randomValue(rng_, 3)));
                    break;
                case 4:
                    sets.push_back(p + " = " + p + (rng_() % 2 ? " + " : " - ") +
                                   value(AttrValue::ofNumber(rng_() % 2 ? 1 : 0.1)));
                    break;
                case 5:
                    switch (rng_() % 4) {
                        case 0:
                            sets.push_back(p + " = " + path());  // a copy of another attribute
                            break;
                        case 1:
                            sets.push_back(p + " = if_not_exists(" + path() + ", " + value(AttrValue::ofNumber(0)) +
                                           ") + " + value(AttrValue::ofNumber(1)));
                            break;
                        case 2:
                            sets.push_back(p + " = " + value(AttrValue::ofNumber(10)) + " - " + path());
                            break;
                        default:
                            sets.push_back(p + " = if_not_exists(" + p + ", " + value(randomValue(rng_, 4)) + ")");
                            break;
                    }
                    break;
                case 6:
                case 7:
                    adds.push_back(p + " " + value(AttrValue::ofNumber(rng_() % 2 ? 1 : 0.1)));
                    break;
                default:
                    removes.push_back(p);
                    break;
            }
        }
        const auto join = [](const std::vector<std::string>& parts) {
            std::string out;
            for (const auto& part : parts) {
                out += (out.empty() ? "" : ", ") + part;
            }
            return out;
        };
        std::string out;
        if (!sets.empty()) {
            out += "SET " + join(sets);
        }
        if (!adds.empty()) {
            out += " ADD " + join(adds);
        }
        if (!removes.empty()) {
            out += " REMOVE " + join(removes);
        }
        return out;
    }

    std::string projection() {
        std::string out;
        const size_t paths = 1 + rng_() % 3;
        for (size_t i = 0; i < paths; ++i) {
            // Mostly top-level names: what the text route is for.
            std::string p;
            if (rng_() % 4 == 0) {
                p = path();
            } else {
                p = name(table_random::itemNames()[rng_() % table_random::itemNames().size()]);
            }
            out += (out.empty() ? "" : ", ") + p;
        }
        return out;
    }

private:
    std::mt19937_64& rng_;
    const AttrValue& item_;
};

AttrValue shadow() {
    AttrValue item = AttrValue::ofMap();
    item.set("deviceId", AttrValue::ofString("device-00042"));
    item.set("shadowName", AttrValue::ofString("default"));
    item.set("version", AttrValue::ofNumber(7));
    item.set("ok", AttrValue::ofBool(true));
    AttrValue reported = AttrValue::ofMap();
    for (int i = 0; i < 20; ++i) {
        reported.set("sensor" + std::to_string(i), AttrValue::ofNumber(20.5 + i));
    }
    item.set("reportedState", std::move(reported));
    AttrValue tags = AttrValue::ofList();
    tags.list.push_back(AttrValue::ofString("a"));
    item.set("tags", std::move(tags));
    item.set("bin", AttrValue::ofBinary("aGVsbG8="));
    return item;
}

}  // namespace

TEST(TableExprTextTest, TextConditionsAgreeWithTheParsedRoute) {
    std::mt19937_64 rng(20261213);
    int parsed = 0;
    int decided = 0;
    for (int i = 0; i < 60000; ++i) {
        const AttrValue item = randomItem(rng);
        const std::string text = stored(item);
        Builder builder(rng, item);
        const std::string expression = builder.condition();
        const auto condition = Condition::parse(expression, builder.placeholders);
        if (!condition) {
            continue;  // the generator wrote something the grammar refuses (types, mostly)
        }
        ++parsed;
        const bool byValue = condition->matches(item);
        const auto byText = condition->matchesText(text);
        if (byText) {
            ++decided;
            ASSERT_EQ(*byText, byValue) << expression << "\n  on " << text;
        }
        // "No such item" is an empty map.
        const auto onNothing = condition->matchesText("{}");
        if (onNothing) {
            ASSERT_EQ(*onNothing, condition->matches(AttrValue::ofMap())) << expression;
        }
    }
    EXPECT_GT(parsed, 20000);
    EXPECT_GT(decided, parsed / 4) << "the text route decides almost nothing";
}

TEST(TableExprTextTest, TheEverydayConditionsAreDecidedFromText) {
    const AttrValue item = shadow();
    const std::string text = stored(item);
    struct Case {
        const char* expression;
        bool expected;
    };
    for (const Case& c : {
             Case{"attribute_exists(deviceId)", true},
             Case{"attribute_not_exists(deviceId)", false},
             Case{"attribute_not_exists(absent)", true},
             Case{"version = :seven", true},
             Case{"version < :ten", true},
             Case{":ten < version", false},
             Case{"version <> :seven", false},
             Case{"absent <> :seven", true},
             Case{"absent = :seven", false},
             Case{"shadowName = :default", true},
             Case{"shadowName > :a", true},
             Case{"ok = :yes", true},
             Case{"reportedState.sensor7 >= :ten", true},
             Case{"reportedState.absent = :ten", false},
             Case{"version = :default", false},  // a number against a string
             Case{"attribute_not_exists(deviceId) OR version < :ten", true},
             Case{"attribute_exists(deviceId) AND NOT version = :ten", true},
             Case{"attribute_exists(bin)", true},
             Case{"attribute_exists(bin.x)", false},
             Case{"attribute_exists(tags)", true},
             Case{"version BETWEEN :seven AND :ten", true},
             Case{"version BETWEEN :ten AND :ten", false},
             Case{"shadowName BETWEEN :a AND :default", true},
             Case{"version BETWEEN :a AND :default", false},  // a number between strings
             Case{"version IN (:ten, :seven)", true},
             Case{"shadowName IN (:ten, :seven)", false},
             Case{"absent IN (:ten, :seven)", false},
             Case{"begins_with(shadowName, :def)", true},
             Case{"begins_with(shadowName, :a)", false},
             Case{"begins_with(version, :a)", false},
             Case{"contains(shadowName, :fau)", true},
             Case{"contains(absent, :a)", false},
         }) {
        Placeholders ph;
        ph.addValue(":seven", AttrValue::ofNumber(7));
        ph.addValue(":ten", AttrValue::ofNumber(10));
        ph.addValue(":default", AttrValue::ofString("default"));
        ph.addValue(":a", AttrValue::ofString("a"));
        ph.addValue(":yes", AttrValue::ofBool(true));
        ph.addValue(":def", AttrValue::ofString("def"));
        ph.addValue(":fau", AttrValue::ofString("fau"));
        const auto condition = Condition::parse(c.expression, ph);
        ASSERT_TRUE(condition.has_value()) << c.expression << ": " << condition.error();
        EXPECT_EQ(condition->matches(item), c.expected) << c.expression;
        const auto byText = condition->matchesText(text);
        ASSERT_TRUE(byText.has_value()) << c.expression << " was not decided from text";
        EXPECT_EQ(*byText, c.expected) << c.expression;
    }
    // What it leaves to the value route.
    for (const char* expression : {"size(tags) > :seven", "tags[0] = :a", "contains(tags, :a)",
                                   "attribute_type(version, :n)", "bin = :bin", "version = shadowName"}) {
        Placeholders ph;
        ph.addValue(":seven", AttrValue::ofNumber(7));
        ph.addValue(":ten", AttrValue::ofNumber(10));
        ph.addValue(":a", AttrValue::ofString("a"));
        ph.addValue(":bin", AttrValue::ofBinary("aGVsbG8="));
        ph.addValue(":n", AttrValue::ofString("N"));
        const auto condition = Condition::parse(expression, ph);
        ASSERT_TRUE(condition.has_value()) << expression << ": " << condition.error();
        EXPECT_FALSE(condition->matchesText(text).has_value()) << expression;
    }
}

TEST(TableExprTextTest, TextUpdatesStoreWhatTheParsedRouteWould) {
    std::mt19937_64 rng(20261214);
    int parsed = 0;
    int decided = 0;
    for (int i = 0; i < 80000; ++i) {
        const AttrValue item = randomItem(rng);
        const std::string text = stored(item);
        Builder builder(rng, item);
        const std::string expression = builder.update();
        const auto update = Update::parse(expression, builder.placeholders);
        if (!update) {
            continue;  // overlapping paths, an operand of the wrong type, ...
        }
        ++parsed;
        AttrValue byValue = item;
        const auto error = update->apply(byValue);
        std::string byText = "keep";
        const bool ok = update->applyToText(text, byText);
        if (!ok) {
            ASSERT_EQ(byText, "keep") << expression;
            continue;
        }
        ++decided;
        ASSERT_FALSE(error.has_value()) << "the text route applied what the value route refuses (" << *error
                                        << "): " << expression << "\n  on " << text;
        ASSERT_EQ(byText, "keep" + stored(byValue)) << expression << "\n  on " << text;
        // The result is a stored item like any other.
        AttrValue back;
        ASSERT_TRUE(parseStoredItem(std::string_view(byText).substr(4), back)) << byText;
    }
    EXPECT_GT(parsed, 30000);
    EXPECT_GT(decided, parsed / 6) << "the text route applies almost nothing";
}

TEST(TableExprTextTest, TheEverydayUpdatesAreMadeOnText) {
    const AttrValue item = shadow();
    const std::string text = stored(item);
    for (const char* expression : {
             "SET reportedState.sensor7 = :t ADD updates :one",
             "SET version = :t",
             "SET added = :s, reportedState.added = :t",
             "ADD version :one",
             "ADD reportedState.sensor3 :one",
             "REMOVE ok",
             "REMOVE reportedState.sensor1, reportedState.sensor19, absent",
             "SET shadowName = :s REMOVE tags ADD tally :one",
             "SET bin = :s",
             "SET reportedState = :s",
             "SET version = version + :one",
             "SET version = version - :t, copied = shadowName",
             "SET seen = if_not_exists(seen, :one) + :one, version = if_not_exists(version, :t)",
             "SET reportedState.sensor2 = reportedState.sensor2 + :one, saved = reportedState",
             "SET saved = bin, alsoTags = tags",
             "SET version = reportedState.sensor1, reportedState.sensor1 = version",  // both read the old item
             "SET fallback = if_not_exists(absent, shadowName)",
         }) {
        Placeholders ph;
        ph.addValue(":t", AttrValue::ofNumber(21.5));
        ph.addValue(":one", AttrValue::ofNumber(1));
        ph.addValue(":s", AttrValue::ofString("text"));
        const auto update = Update::parse(expression, ph);
        ASSERT_TRUE(update.has_value()) << expression << ": " << update.error();
        AttrValue byValue = item;
        ASSERT_FALSE(update->apply(byValue).has_value()) << expression;
        std::string byText;
        ASSERT_TRUE(update->applyToText(text, byText)) << expression << " was not applied on text";
        EXPECT_EQ(byText, stored(byValue)) << expression;
    }
    // What it leaves to the value route: arithmetic on the item, lists, a
    // parent that does not exist, a value of the wrong type, a binary's inside.
    for (const char* expression : {
             "SET version = version + shadowName",
             "SET version = absent",
             "SET tags = list_append(tags, tags)",
             "SET tags[0] = :s",
             "REMOVE tags[0]",
             "SET nowhere.below = :s",
             "ADD shadowName :one",
             "SET shadowName.below = :s",
             "SET bin.below = :s",
             "SET version = if_not_exists(absent, absent)",
         }) {
        Placeholders ph;
        ph.addValue(":one", AttrValue::ofNumber(1));
        ph.addValue(":s", AttrValue::ofString("text"));
        const auto update = Update::parse(expression, ph);
        ASSERT_TRUE(update.has_value()) << expression << ": " << update.error();
        std::string byText = "keep";
        EXPECT_FALSE(update->applyToText(text, byText)) << expression;
        EXPECT_EQ(byText, "keep") << expression;
    }
}

// A nested map with one member named like the binary marker is stored with an
// extra '$'; adding or removing a member beside it changes that spelling, so
// the text route must not edit such a map.
TEST(TableExprTextTest, MarkerNamedMembersAreLeftToTheValueRoute) {
    AttrValue item = AttrValue::ofMap();
    AttrValue one = AttrValue::ofMap();
    one.set("$b", AttrValue::ofString("x"));
    item.set("m", one);
    AttrValue two = AttrValue::ofMap();
    two.set("$b", AttrValue::ofString("x"));
    two.set("a", AttrValue::ofNumber(1));
    item.set("n", two);
    const std::string text = stored(item);
    ASSERT_EQ(text, R"({"m":{"$$b":"x"},"n":{"$b":"x","a":1}})");
    for (const char* expression : {"SET m.a = :v", "REMOVE n.a", "SET n.c = :v", "SET n.a = :v", "REMOVE m.a"}) {
        Placeholders ph;
        ph.addValue(":v", AttrValue::ofNumber(2));
        const auto update = Update::parse(expression, ph);
        ASSERT_TRUE(update.has_value()) << expression;
        AttrValue byValue = item;
        ASSERT_FALSE(update->apply(byValue).has_value());
        std::string byText;
        if (update->applyToText(text, byText)) {
            EXPECT_EQ(byText, stored(byValue)) << expression;
        }
    }
    // At the top level nothing is ever escaped, and other attributes are free.
    Placeholders ph;
    ph.addValue(":v", AttrValue::ofNumber(2));
    const auto update = Update::parse("SET extra = :v", ph);
    ASSERT_TRUE(update.has_value());
    AttrValue byValue = item;
    ASSERT_FALSE(update->apply(byValue).has_value());
    std::string byText;
    ASSERT_TRUE(update->applyToText(text, byText));
    EXPECT_EQ(byText, stored(byValue));
}

TEST(TableExprTextTest, ProjectedTextAgreesWithTheParsedRoute) {
    std::mt19937_64 rng(20261215);
    int parsed = 0;
    int decided = 0;
    for (int i = 0; i < 40000; ++i) {
        const AttrValue item = randomItem(rng);
        const std::string text = stored(item);
        Builder builder(rng, item);
        const std::string expression = builder.projection();
        const auto paths = parseProjection(expression, builder.placeholders);
        if (!paths) {
            continue;
        }
        ++parsed;
        std::string byValue = "keep";
        appendWireMap(byValue, project(item, *paths));
        std::string byText = "keep";
        if (projectTextToWire(byText, text, *paths)) {
            ++decided;
            ASSERT_EQ(byText, byValue) << expression << "\n  on " << text;
        } else {
            ASSERT_EQ(byText, "keep") << expression;
        }
    }
    EXPECT_GT(parsed, 15000);
    EXPECT_GT(decided, parsed / 3);

    const AttrValue item = shadow();
    Placeholders ph;
    const auto paths = parseProjection("deviceId, version, absent, bin, reportedState", ph);
    ASSERT_TRUE(paths.has_value()) << paths.error();
    std::string byText;
    ASSERT_TRUE(projectTextToWire(byText, stored(item), *paths));
    std::string byValue;
    appendWireMap(byValue, project(item, *paths));
    EXPECT_EQ(byText, byValue);
    EXPECT_TRUE(byText.starts_with(R"({"deviceId":{"S":"device-00042"},"version":{"N":"7"},"reportedState":{"M":{)"))
        << byText;
}

// One stored value at a time, as a projection reads them.
TEST(TableExprTextTest, ASingleStoredValueIsTranscodedAsItIsInsideAnItem) {
    std::mt19937_64 rng(5);
    for (int i = 0; i < 20000; ++i) {
        const AttrValue value = randomValue(rng, 0);
        std::string text;
        appendStoredValue(text, value);
        std::string byValue = "keep";
        appendWire(byValue, value);
        std::string byText = "keep";
        ASSERT_TRUE(storedValueToWire(byText, text)) << text;
        ASSERT_EQ(byText, byValue) << text;
    }
    for (const char* text : {"", "1,2", "{\"a\":1}x", "\"open", "[1", "tru"}) {
        std::string out = "keep";
        EXPECT_FALSE(storedValueToWire(out, text)) << text;
        EXPECT_EQ(out, "keep");
    }
}
