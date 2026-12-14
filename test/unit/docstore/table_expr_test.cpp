// DynamoDB's expression languages: conditions, key conditions, updates and
// projections. The semantics asserted here are DynamoDB's; the differential
// suite (test_api/dynamodb) checks the same behaviour against DynamoDB Local.

#include "../../../lib/docstore/table_expr.hpp"

#include "docstore_test_util.hpp"

#include <gtest/gtest.h>

using namespace timestar::docstore;
using namespace timestar::docstore::table;
using docstore_test::parse;

namespace {

AttrValue item(std::string_view wire) {
    AttrValue out;
    const auto err = wireToAttrMap(parse(wire), out);
    EXPECT_FALSE(err.has_value()) << wire << ": " << (err ? *err : "");
    return out;
}

std::string wire(const AttrValue& map) {
    std::string out;
    appendWireMap(out, map);
    return out;
}

// Placeholders: names as "#n=name", values as a wire map {":v":{...}}.
Placeholders placeholders(std::initializer_list<std::pair<std::string, std::string>> names, std::string_view values) {
    Placeholders ph;
    for (const auto& [placeholder, name] : names) {
        ph.addName(placeholder, name);
    }
    for (auto& [placeholder, value] : item(values).map) {
        ph.addValue(placeholder, value);
    }
    return ph;
}

const std::string kValues =
    R"({":one":{"N":"1"},":two":{"N":"2"},":five":{"N":"5"},":a":{"S":"a"},":abc":{"S":"abc"},":ab":{"S":"ab"},)"
    R"(":t":{"BOOL":true},":nul":{"NULL":true},":S":{"S":"S"},":N":{"S":"N"},":L":{"S":"L"},":M":{"S":"M"},)"
    R"(":lst":{"L":[{"N":"1"},{"N":"2"}]},":bin":{"B":"aGk="},":binprefix":{"B":"aA=="},":zero":{"N":"0"}})";

const std::string kItem =
    R"({"pk":{"S":"abc"},"n":{"N":"5"},"s":{"S":"abc"},"flag":{"BOOL":true},"nothing":{"NULL":true},)"
    R"("lst":{"L":[{"N":"1"},{"N":"2"},{"M":{"deep":{"S":"x"}}}]},"mp":{"M":{"inr":{"N":"2"},"a.b":{"N":"9"}}},)"
    R"("bin":{"B":"aGk="},"blank":{"S":""},"status":{"S":"a"}})";

bool matches(std::string_view expression, std::string_view itemWire = kItem) {
    Placeholders ph = placeholders({{"#s", "status"}, {"#dotted", "a.b"}, {"#n", "n"}}, kValues);
    auto parsed = Condition::parse(expression, ph);
    EXPECT_TRUE(parsed.has_value()) << expression << ": " << (parsed ? "" : parsed.error());
    return parsed && parsed->matches(item(itemWire));
}

std::string conditionError(std::string_view expression) {
    Placeholders ph = placeholders({{"#s", "status"}}, kValues);
    auto parsed = Condition::parse(expression, ph);
    return parsed ? std::string() : parsed.error();
}

// The item after an update, or "ERROR: ..." .
std::string updated(std::string_view expression, std::string_view itemWire, std::string_view values = kValues) {
    Placeholders ph = placeholders({{"#s", "status"}, {"#n", "n"}}, values);
    auto parsed = Update::parse(expression, ph);
    if (!parsed) {
        return "PARSE: " + parsed.error();
    }
    AttrValue target = item(itemWire);
    if (auto err = parsed->apply(target)) {
        return "ERROR: " + *err;
    }
    return wire(target);
}

}  // namespace

TEST(TableExprTest, Comparisons) {
    EXPECT_TRUE(matches("n = :five"));
    EXPECT_FALSE(matches("n = :one"));
    EXPECT_TRUE(matches("n <> :one"));
    EXPECT_TRUE(matches("n > :two AND n >= :five AND n <= :five AND NOT n < :five"));
    EXPECT_TRUE(matches("s = :abc"));
    EXPECT_TRUE(matches("s > :ab"));
    EXPECT_TRUE(matches(":one < n"));
    EXPECT_TRUE(matches("flag = :t"));
    EXPECT_TRUE(matches("nothing = :nul"));
    EXPECT_TRUE(matches("#s = :a"));
    EXPECT_TRUE(matches("#n = :five"));
}

TEST(TableExprTest, TypesNeverCoerce) {
    EXPECT_FALSE(matches("n = :abc"));
    EXPECT_TRUE(matches("n <> :abc"));
    EXPECT_FALSE(matches("n > :a"));  // a number is not ordered against a string
    EXPECT_FALSE(matches("n < :a"));
    EXPECT_FALSE(matches("s BETWEEN :one AND :five"));
}

TEST(TableExprTest, AMissingAttributeMakesEveryComparisonFalseExceptNotEqual) {
    EXPECT_FALSE(matches("absent = :one"));
    EXPECT_TRUE(matches("absent <> :one"));  // verified against DynamoDB Local
    EXPECT_FALSE(matches("absent < :one"));
    EXPECT_FALSE(matches("absent >= :one"));
    EXPECT_FALSE(matches("absent BETWEEN :one AND :five"));
    EXPECT_FALSE(matches("absent IN (:one, :two)"));
    EXPECT_FALSE(matches("begins_with(absent, :a)"));
    EXPECT_FALSE(matches("contains(absent, :a)"));
    EXPECT_FALSE(matches("size(absent) > :zero"));
    EXPECT_TRUE(matches("attribute_not_exists(absent)"));
    EXPECT_FALSE(matches("attribute_exists(absent)"));
    // An item that does not exist is an item with no attributes.
    EXPECT_TRUE(matches("attribute_not_exists(pk)", "{}"));
    EXPECT_FALSE(matches("attribute_exists(pk)", "{}"));
    EXPECT_FALSE(matches("n = :five", "{}"));
}

TEST(TableExprTest, BetweenAndIn) {
    EXPECT_TRUE(matches("n BETWEEN :one AND :five"));
    EXPECT_TRUE(matches("n BETWEEN :five AND :five"));
    EXPECT_FALSE(matches("n BETWEEN :one AND :two"));
    EXPECT_TRUE(matches("n BETWEEN :one AND :five AND s = :abc"));
    EXPECT_TRUE(matches("n IN (:one, :five)"));
    EXPECT_FALSE(matches("n IN (:one, :two)"));
    EXPECT_TRUE(matches("s IN (:abc)"));
    EXPECT_TRUE(matches("n in (:five)"));  // keywords are case-insensitive
    EXPECT_TRUE(matches("n between :one and :five"));
}

TEST(TableExprTest, Functions) {
    EXPECT_TRUE(matches("attribute_exists(n)"));
    EXPECT_TRUE(matches("attribute_exists(nothing)"));  // a NULL attribute exists
    EXPECT_TRUE(matches("attribute_exists(blank)"));
    EXPECT_TRUE(matches("attribute_type(n, :N) AND attribute_type(s, :S) AND attribute_type(lst, :L)"));
    EXPECT_FALSE(matches("attribute_type(n, :S)"));
    EXPECT_TRUE(matches("attribute_type(mp, :M)"));
    EXPECT_TRUE(matches("begins_with(s, :ab)"));
    EXPECT_TRUE(matches("begins_with(s, :abc)"));
    EXPECT_FALSE(matches("begins_with(n, :a)"));  // a number begins with nothing
    EXPECT_TRUE(matches("begins_with(bin, :binprefix)"));
    EXPECT_TRUE(matches("contains(s, :a)"));
    EXPECT_FALSE(matches("contains(s, :one)"));
    EXPECT_TRUE(matches("contains(lst, :two)"));
    EXPECT_FALSE(matches("contains(lst, :five)"));
    EXPECT_TRUE(matches("size(s) = :five OR size(lst) > :two"));
    EXPECT_TRUE(matches("size(lst) > :two"));
    EXPECT_TRUE(matches("size(mp) = :two"));
    EXPECT_TRUE(matches("size(bin) = :two"));
    EXPECT_TRUE(matches("size(blank) = :zero"));
    EXPECT_FALSE(matches("size(n) > :zero"));  // a number has no size
}

TEST(TableExprTest, PathsReachIntoMapsAndLists) {
    EXPECT_TRUE(matches("mp.inr = :two"));
    EXPECT_TRUE(matches("lst[0] = :one AND lst[1] = :two"));
    EXPECT_TRUE(matches("lst[2].deep <> :a"));
    EXPECT_TRUE(matches("attribute_exists(lst[2].deep)"));
    EXPECT_FALSE(matches("attribute_exists(lst[3])"));
    EXPECT_FALSE(matches("attribute_exists(mp.inr.deeper)"));
    EXPECT_FALSE(matches("attribute_exists(n[0])"));
    // A placeholder names ONE attribute, dots included.
    EXPECT_TRUE(matches("attribute_exists(mp.#dotted)"));
    EXPECT_FALSE(matches("attribute_exists(mp.a.b)"));
}

TEST(TableExprTest, BooleanOperatorsBindAsDocumented) {
    // NOT binds tighter than AND, AND tighter than OR.
    EXPECT_TRUE(matches("n = :one OR n = :five AND s = :abc"));
    EXPECT_FALSE(matches("(n = :one OR n = :five) AND s = :a"));
    EXPECT_TRUE(matches("NOT n = :one AND s = :abc"));
    EXPECT_FALSE(matches("NOT (n = :five OR s = :a)"));
    EXPECT_TRUE(matches("NOT NOT n = :five"));
    EXPECT_TRUE(matches("(n = :five)"));
    EXPECT_TRUE(matches("((n = :five) AND s = :abc)"));
    EXPECT_TRUE(matches("attribute_not_exists(absent) or n = :one"));
}

TEST(TableExprTest, MalformedConditionsAreRefusedWithAReason) {
    EXPECT_NE(conditionError("n = ").find("Syntax error"), std::string::npos);
    EXPECT_NE(conditionError("n == :one").find("Syntax error"), std::string::npos);
    EXPECT_NE(conditionError("(n = :one").find("Syntax error"), std::string::npos);
    EXPECT_NE(conditionError("n = :one garbage").find("Syntax error"), std::string::npos);
    EXPECT_NE(conditionError("").find("can not be empty"), std::string::npos);
    EXPECT_NE(conditionError("n = :undefined").find("attribute value used in expression is not defined"),
              std::string::npos);
    EXPECT_NE(conditionError("#undefined = :one").find("attribute name used in the document path is not defined"),
              std::string::npos);
    EXPECT_NE(conditionError("nosuchfn(n)").find("Invalid function name"), std::string::npos);
    EXPECT_NE(conditionError("attribute_exists(n, s)").find("Incorrect number of operands"), std::string::npos);
    EXPECT_NE(conditionError("attribute_exists(:one)").find("requires a document path"), std::string::npos);
    EXPECT_NE(conditionError("attribute_type(n, :five)").find("attribute_type, operand type: N"), std::string::npos);
    EXPECT_NE(conditionError("attribute_type(n, :abc)").find("Invalid attribute type name found; type: abc"),
              std::string::npos);
    EXPECT_NE(conditionError("and = :one").find("reserved keyword"), std::string::npos);
    EXPECT_NE(conditionError("n = :one AND").find("Syntax error"), std::string::npos);
    EXPECT_NE(conditionError("n @ :one").find("Syntax error"), std::string::npos);
    EXPECT_NE(conditionError("size(n)").find("Syntax error"),
              std::string::npos);  // size is an operand, not a condition
    std::string deep(400, '(');
    EXPECT_NE(conditionError(deep + "n = :one").find("nested too deeply"), std::string::npos);
}

// What DynamoDB decides from the expression alone, before it sees an item.
TEST(TableExprTest, StaticChecks) {
    // Reserved words cannot be attribute names; a placeholder gets round it.
    for (const char* word : {"status", "name", "data", "list", "MAP", "Ttl", "value", "user", "remove"}) {
        EXPECT_EQ(conditionError(std::string(word) + " = :one"),
                  "Attribute name is a reserved keyword; reserved keyword: " + std::string(word));
    }
    EXPECT_EQ(conditionError("n.status = :one"), "Attribute name is a reserved keyword; reserved keyword: status");
    EXPECT_EQ(conditionError("#s = :a"), "");
    EXPECT_EQ(conditionError("size = :one"), "");  // a function name, accepted as an attribute
    EXPECT_EQ(conditionError("statuses = :one AND naming = :one AND sizes = :one"), "");

    // A pair of parentheses around nothing but another pair.
    EXPECT_EQ(conditionError("((n = :one))"), "The expression has redundant parentheses;");
    EXPECT_EQ(conditionError("n = :one AND ((s = :a))"), "The expression has redundant parentheses;");
    EXPECT_EQ(conditionError("NOT ((n = :one))"), "The expression has redundant parentheses;");
    EXPECT_EQ(conditionError("((n = :one) AND s = :a)"), "");
    EXPECT_EQ(conditionError("(n = :one) AND (s = :a)"), "");

    // The first operand may not be repeated.
    EXPECT_EQ(conditionError("n = n"),
              "The first operand must be distinct from the remaining operands for this "
              "operator or function; operator: =, first operand: [n]");
    EXPECT_NE(conditionError("n IN (:one, n)").find("operator: IN, first operand: [n]"), std::string::npos);
    EXPECT_NE(conditionError("n BETWEEN n AND :one").find("operator: BETWEEN"), std::string::npos);
    EXPECT_NE(conditionError("begins_with(s, s)").find("operator: begins_with"), std::string::npos);
    EXPECT_EQ(conditionError("n = s"), "");

    // A constant handed to an ordering operator must have an order.
    EXPECT_EQ(conditionError("flag > :t"),
              "Incorrect operand type for operator or function; operator or function: >, operand type: BOOL");
    EXPECT_NE(conditionError("n < :nul").find("operator or function: <, operand type: NULL"), std::string::npos);
    EXPECT_NE(conditionError("n BETWEEN :t AND :one").find("operator or function: BETWEEN, operand type: BOOL"),
              std::string::npos);
    EXPECT_EQ(conditionError("flag = :t AND flag <> :nul AND n IN (:t, :nul)"), "");
    EXPECT_NE(conditionError("begins_with(s, :five)").find("operator or function: begins_with, operand type: N"),
              std::string::npos);

    // BETWEEN's constant bounds must be of one type and in order.
    EXPECT_EQ(conditionError("n BETWEEN :five AND :one"),
              "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound "
              "operand: AttributeValue: {N:5}, upper bound operand: AttributeValue: {N:1}");
    EXPECT_EQ(conditionError("n BETWEEN :one AND :abc"),
              "The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: "
              "AttributeValue: {N:1}, upper bound operand: AttributeValue: {S:abc}");
    EXPECT_EQ(conditionError("n BETWEEN :one AND :one"), "");
}

TEST(TableExprTest, PlaceholdersMustAllBeUsed) {
    Placeholders ph = placeholders({{"#s", "status"}, {"#unused", "x"}}, R"({":a":{"S":"a"},":spare":{"N":"1"}})");
    ASSERT_TRUE(Condition::parse("#s = :a", ph).has_value());
    auto err = ph.unusedError();
    ASSERT_TRUE(err.has_value());
    EXPECT_NE(err->find("ExpressionAttributeNames unused in expressions: keys: {#unused}"), std::string::npos) << *err;

    Placeholders values = placeholders({{"#s", "status"}}, R"({":a":{"S":"a"},":spare":{"N":"1"}})");
    ASSERT_TRUE(Condition::parse("#s = :a", values).has_value());
    err = values.unusedError();
    ASSERT_TRUE(err.has_value());
    EXPECT_NE(err->find("ExpressionAttributeValues unused in expressions: keys: {:spare}"), std::string::npos);

    Placeholders all = placeholders({{"#s", "status"}}, R"({":a":{"S":"a"}})");
    ASSERT_TRUE(Condition::parse("#s = :a", all).has_value());
    EXPECT_FALSE(all.unusedError().has_value());
}

TEST(TableExprTest, KeyConditions) {
    auto extract = [](std::string_view expression, std::string_view range = "sk") {
        Placeholders ph = placeholders({{"#p", "pk"}, {"#k", "sk"}}, kValues);
        auto parsed = Condition::parse(expression, ph);
        EXPECT_TRUE(parsed.has_value()) << expression;
        return extractKeyCondition(*parsed, "pk", range);
    };
    using Op = KeyCondition::RangeOp;

    auto k = extract("pk = :abc");
    ASSERT_TRUE(k.has_value());
    EXPECT_EQ(k->hash.text, "abc");
    EXPECT_EQ(k->rangeOp, Op::None);

    k = extract("#p = :abc AND #k > :one");
    ASSERT_TRUE(k.has_value());
    EXPECT_EQ(k->rangeOp, Op::Gt);
    EXPECT_EQ(k->low.number, 1);

    k = extract("sk BETWEEN :one AND :five AND pk = :abc");  // either order
    ASSERT_TRUE(k.has_value());
    EXPECT_EQ(k->rangeOp, Op::Between);
    EXPECT_EQ(k->low.number, 1);
    EXPECT_EQ(k->high.number, 5);

    k = extract("(pk = :abc) AND (begins_with(sk, :ab))");
    ASSERT_TRUE(k.has_value());
    EXPECT_EQ(k->rangeOp, Op::BeginsWith);
    EXPECT_EQ(k->low.text, "ab");

    for (const auto& [expression, op] : std::vector<std::pair<std::string, Op>>{{"pk = :abc AND sk = :one", Op::Eq},
                                                                                {"pk = :abc AND sk < :one", Op::Lt},
                                                                                {"pk = :abc AND sk <= :one", Op::Le},
                                                                                {"pk = :abc AND sk >= :one", Op::Ge}}) {
        k = extract(expression);
        ASSERT_TRUE(k.has_value()) << expression;
        EXPECT_EQ(k->rangeOp, op) << expression;
    }

    EXPECT_NE(extract("sk > :one").error().find("missed key schema element: pk"), std::string::npos);
    EXPECT_NE(extract("pk > :abc").error().find("not supported"), std::string::npos);
    EXPECT_NE(extract("pk = :abc OR sk = :one").error().find("Invalid operator used in KeyConditionExpression: OR"),
              std::string::npos);
    EXPECT_NE(extract("pk = :abc AND extra = :one").error().find("missed key schema element: sk"), std::string::npos);
    EXPECT_NE(extract("pk = :abc AND sk <> :one").error().find("Invalid operator"), std::string::npos);
    EXPECT_NE(extract("pk = :abc AND sk > :one AND sk < :five").error().find("one condition per key"),
              std::string::npos);
    EXPECT_NE(extract("pk = :abc AND sk = n").error().find("expression attribute values"), std::string::npos);
    EXPECT_NE(extract("pk = :abc AND attribute_exists(sk)").error().find("Invalid operator"), std::string::npos);
    // A table with no range key accepts only the hash condition.
    EXPECT_TRUE(extract("pk = :abc", "").has_value());
    EXPECT_FALSE(extract("pk = :abc AND sk = :one", "").has_value());
}

TEST(TableExprTest, SetRemoveAdd) {
    const std::string base =
        R"({"pk":{"S":"k"},"n":{"N":"5"},"m":{"M":{"x":{"N":"1"}}},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]}})";

    EXPECT_EQ(
        updated("SET a = :one", base),
        R"({"pk":{"S":"k"},"n":{"N":"5"},"m":{"M":{"x":{"N":"1"}}},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]},"a":{"N":"1"}})");
    EXPECT_EQ(updated("SET n = n + :one, m.y = :a REMOVE m.x", base),
              R"({"pk":{"S":"k"},"n":{"N":"6"},"m":{"M":{"y":{"S":"a"}}},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]}})");
    EXPECT_EQ(updated("SET n = :five - n", base),
              R"({"pk":{"S":"k"},"n":{"N":"0"},"m":{"M":{"x":{"N":"1"}}},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]}})");
    // Every right-hand side reads the item as it was: a swap works.
    EXPECT_EQ(updated("SET a = b, b = a", R"({"a":{"N":"1"},"b":{"N":"2"}})"), R"({"a":{"N":"2"},"b":{"N":"1"}})");
    EXPECT_EQ(updated("set #n = :two remove m add c :one", base),
              R"({"pk":{"S":"k"},"n":{"N":"2"},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]},"c":{"N":"1"}})");

    // ADD is an atomic counter: it starts a absent attribute and adds to a number.
    EXPECT_EQ(updated("ADD n :two", base),
              R"({"pk":{"S":"k"},"n":{"N":"7"},"m":{"M":{"x":{"N":"1"}}},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]}})");
    EXPECT_EQ(updated("ADD c :one", R"({"pk":{"S":"k"}})"), R"({"pk":{"S":"k"},"c":{"N":"1"}})");
    EXPECT_EQ(updated("ADD m.x :five", base),
              R"({"pk":{"S":"k"},"n":{"N":"5"},"m":{"M":{"x":{"N":"6"}}},"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]}})");
    EXPECT_EQ(updated("ADD pk :one", base), "ERROR: An operand in the update expression has an incorrect data type");

    // if_not_exists and list_append.
    EXPECT_EQ(updated("SET n = if_not_exists(n, :one), z = if_not_exists(z, :one)", R"({"n":{"N":"5"}})"),
              R"({"n":{"N":"5"},"z":{"N":"1"}})");
    EXPECT_EQ(updated("SET c = if_not_exists(c, :zero) + :one", "{}"), R"({"c":{"N":"1"}})");
    EXPECT_EQ(updated("SET l = list_append(l, :lst)", R"({"l":{"L":[{"S":"x"}]}})"),
              R"({"l":{"L":[{"S":"x"},{"N":"1"},{"N":"2"}]}})");
    EXPECT_EQ(updated("SET l = list_append(:lst, if_not_exists(l, :lst))", "{}"),
              R"({"l":{"L":[{"N":"1"},{"N":"2"},{"N":"1"},{"N":"2"}]}})");
    EXPECT_EQ(updated("SET l = list_append(l, n)", R"({"l":{"L":[]},"n":{"N":"1"}})"),
              "ERROR: An operand in the update expression has an incorrect data type");
    EXPECT_EQ(updated("SET l = list_append(l, :one)", R"({"l":{"L":[]}})"),
              "PARSE: Incorrect operand type for operator or function; operator or function: list_append, operand "
              "type: N");
}

TEST(TableExprTest, ListElements) {
    const std::string base = R"({"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"},{"N":"4"}]}})";
    EXPECT_EQ(updated("SET l[1] = :a", base), R"({"l":{"L":[{"N":"1"},{"S":"a"},{"N":"3"},{"N":"4"}]}})");
    // Past the end appends.
    EXPECT_EQ(updated("SET l[9] = :a", base), R"({"l":{"L":[{"N":"1"},{"N":"2"},{"N":"3"},{"N":"4"},{"S":"a"}]}})");
    // Several removals mean the indexes as written, not as they shift.
    EXPECT_EQ(updated("REMOVE l[0], l[2]", base), R"({"l":{"L":[{"N":"2"},{"N":"4"}]}})");
    EXPECT_EQ(updated("REMOVE l[2], l[0]", base), R"({"l":{"L":[{"N":"2"},{"N":"4"}]}})");
    EXPECT_EQ(updated("REMOVE l[7]", base), base);
    EXPECT_EQ(updated("REMOVE nothere", base), base);
}

TEST(TableExprTest, UpdatesThatCannotApplyAreErrors) {
    const std::string base = R"({"n":{"N":"5"},"s":{"S":"x"},"m":{"M":{}}})";
    EXPECT_EQ(updated("SET absent.child = :one", base),
              "ERROR: The document path provided in the update expression is invalid for update");
    EXPECT_EQ(updated("SET s.child = :one", base),
              "ERROR: The document path provided in the update expression is invalid for update");
    EXPECT_EQ(updated("SET n[0] = :one", base),
              "ERROR: The document path provided in the update expression is invalid for update");
    EXPECT_EQ(updated("SET x = absent + :one", base),
              "ERROR: The provided expression refers to an attribute that does not exist in the item");
    EXPECT_EQ(updated("SET x = s + :one", base),
              "ERROR: An operand in the update expression has an incorrect data type");
    EXPECT_EQ(updated("SET x = :a - :one", base),
              "PARSE: Incorrect operand type for operator or function; operator or function: -, operand type: S");
    EXPECT_EQ(updated("SET x = n + :a", base),
              "PARSE: Incorrect operand type for operator or function; operator or function: +, operand type: S");

    EXPECT_NE(updated("SET a = :one, a = :two", base).find("Two document paths overlap"), std::string::npos);
    EXPECT_NE(updated("SET m.x = :one REMOVE m", base).find("Two document paths overlap"), std::string::npos);
    EXPECT_NE(updated("SET a = :one SET b = :two", base).find("can only be used once"), std::string::npos);
    EXPECT_EQ(updated("DELETE s :a", base),
              "PARSE: Incorrect operand type for operator or function; operator: DELETE, operand type: STRING, typeSet: "
              "ALLOWED_FOR_DELETE_OPERAND");
    EXPECT_EQ(updated("ADD s :a", base),
              "PARSE: Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: "
              "ALLOWED_FOR_ADD_OPERAND");
    EXPECT_NE(updated("", base).find("can not be empty"), std::string::npos);
    EXPECT_NE(updated("SET a", base).find("Syntax error"), std::string::npos);
    EXPECT_NE(updated("SET a = nosuch(:one)", base).find("Invalid function name"), std::string::npos);
    EXPECT_NE(updated("FROB a", base).find("Syntax error"), std::string::npos);
    // The result must still be a number this server can hold.
    EXPECT_NE(updated("SET n = n + :big", R"({"n":{"N":"1"}})", R"({":big":{"N":"9007199254740992"}})")
                  .find("cannot be stored exactly"),
              std::string::npos);
}

TEST(TableExprTest, ProjectionKeepsTheShapeOfWhatItSelects) {
    auto projected = [](std::string_view expression) {
        Placeholders ph = placeholders({{"#s", "status"}}, "{}");
        auto paths = parseProjection(expression, ph);
        EXPECT_TRUE(paths.has_value()) << expression << ": " << (paths ? "" : paths.error());
        return wire(project(item(kItem), *paths));
    };
    EXPECT_EQ(projected("n"), R"({"n":{"N":"5"}})");
    EXPECT_EQ(projected("#s, n"), R"({"n":{"N":"5"},"status":{"S":"a"}})");
    EXPECT_EQ(projected("mp.inr"), R"({"mp":{"M":{"inr":{"N":"2"}}}})");
    EXPECT_EQ(projected("lst[1], lst[0]"), R"({"lst":{"L":[{"N":"1"},{"N":"2"}]}})");
    EXPECT_EQ(projected("lst[2].deep, n"), R"({"n":{"N":"5"},"lst":{"L":[{"M":{"deep":{"S":"x"}}}]}})");
    EXPECT_EQ(projected("absent, mp.nope, lst[9]"), "{}");

    Placeholders ph;
    EXPECT_NE(parseProjection("a, a.b", ph).error().find("Two document paths overlap"), std::string::npos);
    EXPECT_NE(parseProjection("a,", ph).error().find("Syntax error"), std::string::npos);
    EXPECT_NE(parseProjection("", ph).error().find("can not be empty"), std::string::npos);
}

TEST(TableExprTest, UpdatePathsDriveUpdatedReturnValues) {
    Placeholders ph = placeholders({}, R"({":one":{"N":"1"}})");
    auto update = Update::parse("SET a.b = :one, c = :one REMOVE d ADD e :one", ph);
    ASSERT_TRUE(update.has_value());
    const AttrValue after =
        item(R"({"a":{"M":{"b":{"N":"1"},"keep":{"N":"0"}}},"c":{"N":"1"},"e":{"N":"1"},"z":{"N":"9"}})");
    EXPECT_EQ(wire(project(after, update->paths())), R"({"a":{"M":{"b":{"N":"1"}}},"c":{"N":"1"},"e":{"N":"1"}})");
}
