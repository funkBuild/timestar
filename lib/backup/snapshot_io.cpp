#include "snapshot_io.hpp"

#include "s3_sigv4.hpp"

#include <cerrno>
#include <chrono>
#include <filesystem>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <system_error>

namespace timestar::backup {

namespace {

constexpr size_t kIoChunkBytes = 256 * 1024;

seastar::future<> ensureParentDir(const std::string& filePath) {
    auto parent = std::filesystem::path(filePath).parent_path().string();
    if (!parent.empty()) {
        co_await seastar::recursive_touch_directory(parent);
    }
}

}  // namespace

seastar::future<uint64_t> copyFileDma(const std::string& srcPath, const std::string& dstPath, uint64_t maxBytes) {
    co_await ensureParentDir(dstPath);

    auto inFile = co_await seastar::open_file_dma(srcPath, seastar::open_flags::ro);
    uint64_t fileSize = 0;
    std::exception_ptr ex;
    uint64_t copied = 0;

    try {
        fileSize = co_await inFile.size();
        const uint64_t targetBytes = std::min<uint64_t>(fileSize, maxBytes);

        auto outFile = co_await seastar::open_file_dma(
            dstPath, seastar::open_flags::wo | seastar::open_flags::create | seastar::open_flags::truncate);
        auto outStream = co_await seastar::make_file_output_stream(std::move(outFile));

        std::exception_ptr writeEx;
        try {
            uint64_t pos = 0;
            while (pos < targetBytes) {
                size_t toRead = static_cast<size_t>(std::min<uint64_t>(kIoChunkBytes, targetBytes - pos));
                auto buf = co_await inFile.dma_read_exactly<char>(pos, toRead);
                if (buf.empty()) {
                    break;
                }
                co_await outStream.write(buf.get(), buf.size());
                pos += buf.size();
                copied += buf.size();
                co_await seastar::coroutine::maybe_yield();
            }
            co_await outStream.flush();
        } catch (...) {
            writeEx = std::current_exception();
        }
        co_await outStream.close();
        if (writeEx) {
            std::rethrow_exception(writeEx);
        }
    } catch (...) {
        ex = std::current_exception();
    }

    co_await inFile.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    co_return copied;
}

seastar::future<uint64_t> hardlinkOrCopyFile(const std::string& srcPath, const std::string& dstPath) {
    co_await ensureParentDir(dstPath);

    try {
        co_await seastar::link_file(srcPath, dstPath);
        co_return co_await seastar::file_size(dstPath);
    } catch (const std::system_error& e) {
        if (e.code().value() != EXDEV && e.code().value() != EPERM && e.code().value() != EMLINK) {
            throw;
        }
    }
    co_return co_await copyFileDma(srcPath, dstPath);
}

seastar::future<std::optional<FileStatKey>> statFileKey(const std::string& path) {
    try {
        auto st = co_await seastar::file_stat(path);
        FileStatKey key;
        key.dev = st.device_id;
        key.ino = st.inode_number;
        key.size = st.size;
        key.mtimeNs = std::chrono::duration_cast<std::chrono::nanoseconds>(st.time_modified.time_since_epoch()).count();
        co_return key;
    } catch (...) {
        co_return std::nullopt;
    }
}

seastar::future<std::string> sha256FileDma(const std::string& path) {
    auto f = co_await seastar::open_file_dma(path, seastar::open_flags::ro);
    std::exception_ptr ex;
    Sha256 hasher;
    try {
        uint64_t fileSize = co_await f.size();
        uint64_t pos = 0;
        while (pos < fileSize) {
            size_t toRead = static_cast<size_t>(std::min<uint64_t>(kIoChunkBytes, fileSize - pos));
            auto buf = co_await f.dma_read_exactly<char>(pos, toRead);
            if (buf.empty()) {
                break;
            }
            hasher.update(buf.get(), buf.size());
            pos += buf.size();
            co_await seastar::coroutine::maybe_yield();
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await f.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    co_return hasher.finalHex();
}

seastar::future<> writeFileAtomicDma(const std::string& dstPath, std::string_view content) {
    co_await ensureParentDir(dstPath);
    const std::string tmpPath = dstPath + ".tmp";

    auto f = co_await seastar::open_file_dma(
        tmpPath, seastar::open_flags::wo | seastar::open_flags::create | seastar::open_flags::truncate);
    auto out = co_await seastar::make_file_output_stream(std::move(f));
    std::exception_ptr ex;
    try {
        if (!content.empty()) {
            co_await out.write(content.data(), content.size());
        }
        co_await out.flush();
    } catch (...) {
        ex = std::current_exception();
    }
    co_await out.close();
    if (ex) {
        if (co_await seastar::file_exists(tmpPath)) {
            co_await seastar::remove_file(tmpPath);
        }
        std::rethrow_exception(ex);
    }

    co_await seastar::rename_file(tmpPath, dstPath);
    auto parent = std::filesystem::path(dstPath).parent_path().string();
    if (!parent.empty()) {
        co_await seastar::sync_directory(parent);
    }
}

seastar::future<> removeDirectoryTree(const std::string& dirPath) {
    co_await seastar::async([dirPath] {
        std::error_code ec;
        std::filesystem::remove_all(dirPath, ec);
    });
}

}  // namespace timestar::backup
