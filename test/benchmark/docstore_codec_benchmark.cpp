// Document codec micro-benchmark: what each stage of encoding and decoding a
// document costs, and what the vectorised / DOM-free routes buy.
//
//   ./docstore_codec_benchmark
//
// No reactor and no storage: this isolates the JSON work from the LSM.

#include "../../lib/docstore/doc_canonical.hpp"
#include "../../lib/docstore/doc_json.hpp"
#include "../../lib/docstore/doc_json_simd.hpp"
#include "../../lib/docstore/doc_matcher.hpp"
#include "../../lib/docstore/doc_raw.hpp"
#include "../../lib/docstore/doc_scan_simd.hpp"

#include <chrono>
#include <cstdio>
#include <cstring>
#include <format>
#include <string>
#include <vector>

using namespace timestar::docstore;
using Clock = std::chrono::steady_clock;

namespace {

volatile uint64_t g_sink = 0;

// Runs fn(i) for at least ~0.3 s and returns nanoseconds per call.
template <class Fn>
double timeIt(Fn&& fn) {
    uint64_t iterations = 0;
    const auto start = Clock::now();
    double elapsed = 0;
    do {
        for (int i = 0; i < 256; ++i) {
            fn(iterations++);
        }
        elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    } while (elapsed < 0.3);
    return elapsed * 1e9 / static_cast<double>(iterations);
}

void row(const char* name, double ns, size_t bytes, const char* note = "") {
    std::printf("  %-44s %9.0f ns %9.0f MB/s  %s\n", name, ns, static_cast<double>(bytes) / ns * 1000.0, note);
}

std::string notificationDoc(int i) {
    return std::format(
        R"({{"id":"n-{:04}","userId":"user-{}","type":"{}","title":"Valve {} changed state","body":"{}",)"
        R"("read":{},"createdAt":"2026-12-{:02}T10:{:02}:00.000Z","objectId":"valve-{}","severity":{},)"
        R"("channel":"push","projectId":"proj-{}","seq":{},"meta":{{"source":"rule","attempt":{}}}}})",
        i, i % 97, i % 3 ? "info" : "alert", i, std::string(360, 'b'), i % 2 ? "true" : "false", 1 + i % 28, i % 60,
        i % 5, i % 4, i % 50, i, i % 3);
}

std::string auditDoc(int i) {
    return std::format(
        R"({{"id":"evt-{:07}","key":"k-{:07}","eventId":"e-{:07}","requestId":"req-{:04}","incidentId":"inc-{}",)"
        R"("message":"{}","eventType":"fault","pressureSampleAgeSec":{},"source":"src-{}","runDurationSec":{},)"
        R"("pressureSampledAt":"2026-12-11T10:00:00.000Z","pressureContext":"run","durationQuality":"measured",)"
        R"("pressureKpa":{},"state":"s{}","timestamp":{},"faultWord":{},"expectedState":"running","cannon":"c{}",)"
        R"("detectedAt":"d{}","severity":{},"mode":"m{}"}})",
        i, i, i, i % 570, i % 7, std::string(330, 'm'), i % 105, i % 15, i * 3 % 9973, 100.5 + i % 2681, i % 7,
        1765000000000LL + i * 1000LL, i % 3, i % 6, i % 7, i % 3, i % 3);
}

// A device shadow made of many small fields (the DOM-heavy shape).
std::string shadowDoc(int fields) {
    std::string doc = R"({"version":7,"projectId":"proj-1","desiredState":{"interval":60,"mode":"auto"},"reportedState":{)";
    for (int f = 0; f < fields; ++f) {
        doc += std::format("{}\"sensor{}\":{{\"value\":{},\"unit\":\"kPa\",\"ok\":true}}", f ? "," : "", f, 20.5 + f);
    }
    doc += R"(},"metadata":{"reported":{)";
    for (int f = 0; f < fields; ++f) {
        doc += std::format("{}\"sensor{}\":{{\"timestamp\":{}}}", f ? "," : "", f, 1765447200 + f);
    }
    doc += "}}}";
    return doc;
}

std::string canonical(const std::string& text) {
    Json j;
    if (auto err = parseJson(text, j)) {
        std::printf("bad benchmark document: %s\n", err->c_str());
        std::exit(1);
    }
    return writeJson(j);
}

void benchDocument(const char* title, const std::string& text, const std::string& lateEquality,
                   const std::string& range) {
    const std::string doc = canonical(text);
    std::printf("\n%s (%zu bytes, canonical: %s)\n", title, doc.size(), isCanonicalJson(doc) ? "yes" : "NO");
    Json parsed;
    (void)parseJson(doc, parsed);

    // --- encoding (the write path) ---
    const double parse = timeIt([&](uint64_t) {
        Json j;
        (void)parseJson(doc, j);
        g_sink += j.data.index();
    });
    row("parse into a DOM", parse, doc.size());
    std::string out;
    const double write = timeIt([&](uint64_t) {
        out.clear();
        appendJson(out, parsed);
        g_sink += out.size();
    });
    row("write canonical text from the DOM", write, doc.size());
    row("  = parse + write (general encode)", parse + write, doc.size());
    const double verify = timeIt([&](uint64_t) { g_sink += isCanonicalJson(doc) ? 1 : 0; });
    row("verify already canonical (fast encode)", verify, doc.size(),
        std::format("{:.1f}x", (parse + write) / verify).c_str());

    // --- decoding (the read path) ---
    Json q1, q2;
    (void)parseJson(lateEquality, q1);
    (void)parseJson(range, q2);
    const Matcher eq = std::move(*Matcher::compile(q1));
    const Matcher rg = std::move(*Matcher::compile(q2));
    const double needle = timeIt([&](uint64_t) { g_sink += eq.mayMatchRaw(doc) ? 1 : 0; });
    row("byte prefilter (memmem)", needle, doc.size());
    const double rawEq = timeIt([&](uint64_t) { g_sink += eq.matchesRaw(doc).value_or(false) ? 1 : 0; });
    row("match equality from text (raw route)", rawEq, doc.size());
    const double rawRange = timeIt([&](uint64_t) { g_sink += rg.matchesRaw(doc).value_or(false) ? 1 : 0; });
    row("match range from text (raw route)", rawRange, doc.size());
    const double domMatch = timeIt([&](uint64_t) {
        Json j;
        (void)parseJson(doc, j);
        g_sink += rg.matches(j) ? 1 : 0;
    });
    row("match range via the DOM (general)", domMatch, doc.size(), std::format("{:.1f}x slower", domMatch / rawRange).c_str());
}

}  // namespace

int main() {
    std::printf("Document codec benchmark\n");

    benchDocument("Notification document", notificationDoc(7), R"({"objectId":"valve-2"})", R"({"seq":{"$gt":5}})");
    benchDocument("Audit document (21 fields)", auditDoc(1234), R"({"mode":"m1"})", R"({"pressureKpa":{"$gt":2700}})");
    benchDocument("Device shadow, 40 sensors (many small fields)", shadowDoc(40), R"({"version":7})",
                  R"({"reportedState.sensor39.value":{"$gt":50}})");
    benchDocument("Device shadow, 100 sensors", shadowDoc(100), R"({"version":7})",
                  R"({"metadata.reported.sensor99.timestamp":{"$gt":50}})");

    // --- insertMany body: split into documents ---
    {
        std::string body = R"({"documents":[)";
        for (int i = 0; i < 500; ++i) {
            body += (i ? "," : "") + canonical(notificationDoc(i));
        }
        body += "]}";
        std::printf("\ninsertMany body, 500 notification documents (%zu bytes)\n", body.size());
        const double general = timeIt([&](uint64_t) {
            Json j;
            (void)parseJson(body, j);
            std::string out;
            for (const auto& d : *j.get_if<JsonObject>()->find(std::string_view("documents"))->second.get_if<JsonArray>()) {
                out.clear();
                appendJson(out, d);
                g_sink += out.size();
            }
        });
        row("parse body + write each document", general, body.size());
        std::vector<std::string_view> docs;
        const double fast = timeIt([&](uint64_t) {
            g_sink += splitCanonicalInsertBody(body, docs) ? docs.size() : 0;
        });
        row("verify body + split into documents", fast, body.size(), std::format("{:.1f}x", general / fast).c_str());
    }

    // --- kernels ---
    std::printf("\nKernels\n");
    for (size_t len : {16u, 64u, 256u, 4096u}) {
        const std::string clean(len, 'a');
        const double scalar = timeIt([&](uint64_t) { g_sink += simd::findJsonEscapeScalar(clean.data(), len); });
        const double vec = timeIt([&](uint64_t) { g_sink += simd::findJsonEscape(clean.data(), len); });
        row(std::format("escape scan, {} bytes: scalar", len).c_str(), scalar, len);
        row(std::format("escape scan, {} bytes: Highway", len).c_str(), vec, len, std::format("{:.1f}x", scalar / vec).c_str());
    }
    {
        // A value that is one large nested array: the worst case for skipping.
        std::string arr = "[";
        for (int i = 0; i < 4000; ++i) {
            arr += std::format("{}{{\"t\":{},\"v\":{}}}", i ? "," : "", 1765000000 + i, 20.5 + i % 10);
        }
        arr += "]";
        const double scalar = timeIt([&](uint64_t) {
            g_sink += static_cast<uint64_t>(raw::skipValueScalar(arr.data(), arr.data() + arr.size()) - arr.data());
        });
        const double vec = timeIt([&](uint64_t) {
            g_sink += static_cast<uint64_t>(raw::skipValue(arr.data(), arr.data() + arr.size()) - arr.data());
        });
        row("skip a 4000-element array: scalar", scalar, arr.size());
        row("skip a 4000-element array: Highway", vec, arr.size(), std::format("{:.1f}x", scalar / vec).c_str());
        const std::string text(arr.size(), 'x');
        const std::string str = "\"" + text + "\"";
        const double strSkip = timeIt([&](uint64_t) {
            g_sink += static_cast<uint64_t>(raw::skipValue(str.data(), str.data() + str.size()) - str.data());
        });
        row("skip a string of the same size (memchr)", strSkip, str.size());
    }

    // How the parser treats bytes the verifier has to agree with it about.
    std::printf("\nParser behaviour the verifier depends on\n");
    for (const auto& [label, text] : std::vector<std::pair<const char*, std::string>>{
             {"invalid UTF-8 in a string", std::string("\"\xff\xfe\"")},
             {"overlong UTF-8", std::string("\"\xc0\xaf\"")},
             {"raw control character", std::string("\"a\tb\"")},
             {"duplicate keys", R"({"a":1,"a":2})"},
             {"lone surrogate escape", R"("\ud800")"},
         }) {
        Json j;
        const auto err = parseJson(text, j);
        std::printf("  %-28s parser: %-8s -> %-14s verifier: %s\n", label, err ? "rejects" : "accepts",
                    err ? "" : writeJson(j).substr(0, 14).c_str(), isCanonicalJson(text) ? "canonical" : "not canonical");
    }
    return static_cast<int>(g_sink & 1) * 0;
}
