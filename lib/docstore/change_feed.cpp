#include "change_feed.hpp"

#include "doc_json.hpp"

namespace timestar::docstore {

std::string formatChangeEvent(const ChangeEvent& event, uint64_t seq, int64_t changedAtMs) {
    const bool docTruncated = event.document.size() > kMaxAnnouncedDocumentBytes;
    const bool prevTruncated = event.previous.size() > kMaxAnnouncedDocumentBytes;

    std::string out;
    out.reserve(160 + event.id.size() + (docTruncated ? 0 : event.document.size()) +
                (prevTruncated ? 0 : event.previous.size()));
    out.append("{\"seq\":");
    out.append(std::to_string(seq));
    out.append(",\"changedAt\":");
    out.append(std::to_string(changedAtMs));
    out.append(",\"operation\":\"");
    switch (event.op) {
        case ChangeOp::Insert:
            out.append("INSERT");
            break;
        case ChangeOp::Update:
            out.append("UPDATE");
            break;
        case ChangeOp::Delete:
            out.append("DELETE");
            break;
    }
    out.append("\",\"id\":");
    appendJsonString(out, event.id);
    out.append(",\"previousKnown\":true,\"documentTruncated\":");
    out.append(docTruncated ? "true" : "false");
    out.append(",\"previousTruncated\":");
    out.append(prevTruncated ? "true" : "false");
    out.append(",\"document\":");
    out.append(event.document.empty() || docTruncated ? std::string_view("null") : std::string_view(event.document));
    out.append(",\"previous\":");
    out.append(event.previous.empty() || prevTruncated ? std::string_view("null") : std::string_view(event.previous));
    out.push_back('}');
    return out;
}

}  // namespace timestar::docstore
