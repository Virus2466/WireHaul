#include "Resume.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <exception>
#include <fstream>
#include <iterator>
#include <mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "Bencode.hpp"

namespace fs = std::filesystem;

namespace wirehaul {
namespace {

using namespace bencode;

// ============================================================================
// Configuration & Fast-Resume Helpers
// ============================================================================

constexpr size_t     kMinPiecesForParallel = 16;
constexpr unsigned   kMaxRecheckThreads    = 4;
constexpr BencodeInt kResumeVersion        = 1;

int64_t fileMtimeSeconds(const fs::path& path) {
    auto ft = fs::last_write_time(path);
    return std::chrono::duration_cast<std::chrono::seconds>(ft.time_since_epoch()).count();
}

std::string packHaveBitfield(const std::vector<bool>& have) {
    const size_t numBytes = (have.size() + 7) / 8;
    std::string packed(numBytes, '\0');
    for (size_t i = 0; i < have.size(); ++i) {
        if (have[i]) {
            packed[i / 8] = char(uint8_t(packed[i / 8]) | uint8_t(0x80 >> (i % 8)));
        }
    }
    return packed;
}

size_t unpackHaveBitfield(std::string_view packed, std::vector<bool>& have) {
    size_t good = 0;
    for (size_t i = 0; i < have.size(); ++i) {
        const bool bit = (uint8_t(packed[i / 8]) & uint8_t(0x80 >> (i % 8))) != 0;
        have[i] = bit;
        if (bit) ++good;
    }
    return good;
}

const BencodeValue* lookup(const BencodeDict& d, std::string_view key) {
    auto it = d.find(key);
    return it == d.end() ? nullptr : &it->second;
}

} // namespace

// ============================================================================
// Full Disk SHA-1 Recheck
// ============================================================================

size_t recheckPieces(const MetaInfo& m, const Storage& storage,
                     std::vector<bool>& have, const RecheckProgressFn& progress) {
    const size_t total = m.pieceHashes.size();
    if (have.size() != total) {
        throw std::runtime_error("'have' list has the wrong size");
    }

    Storage::OpenGuard openGuard(storage);

    // Small torrents: verify sequentially with a single reused buffer.
    if (total < kMinPiecesForParallel) {
        size_t good = 0;
        std::vector<uint8_t> pieceBuf;
        for (uint32_t i = 0; i < total; ++i) {
            storage.readPieceInto(i, pieceBuf);
            const bool ok = sha1(std::span<const uint8_t>(pieceBuf)) == m.pieceHashes[i];
            have[i] = ok;
            if (ok) ++good;
            if (progress) progress(i + 1, total);
        }
        return good;
    }

    // Larger torrents: hash in parallel using one reusable buffer per worker thread.
    const unsigned numThreads = std::min(kMaxRecheckThreads, std::max(1u, std::thread::hardware_concurrency()));
    std::vector<uint8_t>  results(total, 0);
    std::atomic<uint32_t> nextIndex{ 0 };
    std::atomic<bool>     failed{ false };
    size_t                checked = 0;
    size_t                good    = 0;
    std::mutex            progressMutex;
    std::exception_ptr    error;

    auto workerFn = [&] {
        std::vector<uint8_t> pieceBuf;
        try {
            while (!failed.load(std::memory_order_relaxed)) {
                const uint32_t i = nextIndex.fetch_add(1, std::memory_order_relaxed);
                if (i >= total) break;

                storage.readPieceInto(i, pieceBuf);
                const bool ok = sha1(std::span<const uint8_t>(pieceBuf)) == m.pieceHashes[i];
                results[i] = ok ? 1 : 0;

                std::lock_guard<std::mutex> lock(progressMutex);
                if (ok) ++good;
                ++checked;
                if (progress) progress(checked, total);
            }
        } catch (...) {
            std::lock_guard<std::mutex> lock(progressMutex);
            if (!error) error = std::current_exception();
            failed.store(true, std::memory_order_relaxed);
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(numThreads);
    for (unsigned t = 0; t < numThreads; ++t) {
        threads.emplace_back(workerFn);
    }
    for (auto& t : threads) {
        t.join();
    }
    if (error) {
        std::rethrow_exception(error);
    }

    for (size_t i = 0; i < total; ++i) {
        have[i] = (results[i] != 0);
    }
    return good;
}

// ============================================================================
// Bencoded Fast Resume
// ============================================================================

fs::path resumeFilePath(const MetaInfo& m, const Storage& storage) {
    return storage.root() / (".wirehaul-" + toHex(m.infoHash) + ".resume");
}

void saveResumeState(const MetaInfo& m, const Storage& storage, const std::vector<bool>& have) {
    if (have.size() != m.pieceHashes.size()) {
        throw std::runtime_error("'have' list has the wrong size");
    }

    // Backing strings must outlive the BencodeValue tree until encode() completes.
    const std::string infoHashStr(reinterpret_cast<const char*>(m.infoHash.data()), m.infoHash.size());
    const std::string packedHave = packHaveBitfield(have);

    BencodeList fileList;
    fileList.reserve(storage.filePaths().size());
    for (const auto& path : storage.filePaths()) {
        std::error_code ec;
        const uint64_t size  = fs::file_size(path, ec);
        const int64_t  mtime = ec ? 0 : fileMtimeSeconds(path);

        BencodeDict entry;
        entry.emplace("mtime", BencodeValue{ BencodeInt(mtime), {} });
        entry.emplace("size",  BencodeValue{ BencodeInt(size),  {} });
        fileList.push_back(BencodeValue{ std::move(entry), {} });
    }

    BencodeDict root;
    root.emplace("files",       BencodeValue{ std::move(fileList), {} });
    root.emplace("have",        BencodeValue{ BencodeString(packedHave), {} });
    root.emplace("info_hash",   BencodeValue{ BencodeString(infoHashStr), {} });
    root.emplace("piece_count", BencodeValue{ BencodeInt(have.size()), {} });
    root.emplace("version",     BencodeValue{ kResumeVersion, {} });

    const std::string encoded = encode(BencodeValue{ std::move(root), {} });
    const fs::path finalPath  = resumeFilePath(m, storage);
    const fs::path tmpPath    = finalPath.string() + ".tmp";

    {
        std::ofstream out(tmpPath, std::ios::binary | std::ios::trunc);
        if (!out) return;
        out.write(encoded.data(), static_cast<std::streamsize>(encoded.size()));
        out.flush();
        if (!out) return;
    }

    std::error_code ec;
    fs::rename(tmpPath, finalPath, ec);
    if (ec) {
        // Fallback for Windows if target exists and rename didn't overwrite.
        fs::remove(finalPath, ec);
        fs::rename(tmpPath, finalPath, ec);
    }
}

std::optional<size_t> loadResumeState(const MetaInfo& m, const Storage& storage,
                                      std::vector<bool>& have) {
    const size_t total = m.pieceHashes.size();
    if (have.size() != total) {
        throw std::runtime_error("'have' list has the wrong size");
    }

    const fs::path path = resumeFilePath(m, storage);
    std::ifstream in(path, std::ios::binary);
    if (!in) return std::nullopt;

    const std::string bytes((std::istreambuf_iterator<char>(in)), {});
    if (bytes.empty()) return std::nullopt;

    try {
        auto decoded = decode(bytes);
        auto* root   = decoded.as<BencodeDict>();
        if (!root) return std::nullopt;

        auto* ver   = lookup(*root, "version");
        auto* hash  = lookup(*root, "info_hash");
        auto* count = lookup(*root, "piece_count");
        auto* bits  = lookup(*root, "have");
        auto* files = lookup(*root, "files");
        if (!ver || !hash || !count || !bits || !files) return std::nullopt;

        auto* verInt   = ver->as<BencodeInt>();
        auto* hashStr  = hash->as<BencodeString>();
        auto* countInt = count->as<BencodeInt>();
        auto* bitsStr  = bits->as<BencodeString>();
        auto* fileList = files->as<BencodeList>();
        if (!verInt || !hashStr || !countInt || !bitsStr || !fileList) return std::nullopt;

        if (*verInt != kResumeVersion) return std::nullopt;
        if (hashStr->size() != m.infoHash.size() ||
            std::memcmp(hashStr->data(), m.infoHash.data(), m.infoHash.size()) != 0) {
            return std::nullopt;
        }
        if (static_cast<size_t>(*countInt) != total) return std::nullopt;
        if (bitsStr->size() != (total + 7) / 8) return std::nullopt;

        // Verify every target file still matches its saved size and mtime.
        const auto& paths = storage.filePaths();
        if (fileList->size() != paths.size()) return std::nullopt;

        for (size_t i = 0; i < paths.size(); ++i) {
            auto* fd = (*fileList)[i].as<BencodeDict>();
            if (!fd) return std::nullopt;
            auto* sv = lookup(*fd, "size");
            auto* mv = lookup(*fd, "mtime");
            auto* savedSize  = sv ? sv->as<BencodeInt>() : nullptr;
            auto* savedMtime = mv ? mv->as<BencodeInt>() : nullptr;
            if (!savedSize || !savedMtime) return std::nullopt;

            std::error_code ec;
            if (!fs::exists(paths[i], ec) || ec) return std::nullopt;
            const uint64_t actualSize = fs::file_size(paths[i], ec);
            if (ec || actualSize != static_cast<uint64_t>(*savedSize)) return std::nullopt;

            const int64_t actualMtime = fileMtimeSeconds(paths[i]);
            if (actualMtime != *savedMtime) return std::nullopt;
        }

        return unpackHaveBitfield(*bitsStr, have);
    } catch (...) {
        return std::nullopt;
    }
}

size_t restoreOrRecheck(const MetaInfo& m, const Storage& storage,
                        std::vector<bool>& have, const RecheckProgressFn& progress,
                        bool* usedFastResume) {
    if (auto fast = loadResumeState(m, storage, have)) {
        if (usedFastResume) *usedFastResume = true;
        if (progress) progress(have.size(), have.size());
        return *fast;
    }

    if (usedFastResume) *usedFastResume = false;
    const size_t good = recheckPieces(m, storage, have, progress);
    if (good > 0) {
        saveResumeState(m, storage, have);
    }
    return good;
}

} // namespace wirehaul