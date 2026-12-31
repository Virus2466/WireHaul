#pragma once

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <vector>

#include "Metainfo.hpp"

namespace wirehaul {

struct FileSpan {
    size_t   fileIndex     = 0;
    uint64_t offsetInFile  = 0;
    uint64_t offsetInPiece = 0;
    uint64_t length        = 0;
};

std::vector<FileSpan> splitIntoFileSpans(const std::vector<FileEntry>& files,
                                         uint64_t start, uint64_t length);

class Storage {
public:
    class OpenGuard {
    public:
        explicit OpenGuard(const Storage& storage);
        ~OpenGuard();
        OpenGuard(const OpenGuard&) = delete;
        OpenGuard& operator=(const OpenGuard&) = delete;

    private:
        const Storage& storage_;
    };

    Storage(const MetaInfo& m, const std::filesystem::path& downloadDir);
    ~Storage();

    bool hadExistingFiles() const { return hadExistingFiles_; }
    const std::filesystem::path& root() const { return root_; }
    const std::vector<std::filesystem::path>& filePaths() const { return fullPaths_; }

    void writePiece(uint32_t pieceIndex, std::span<const uint8_t> data);

    // Reads an entire piece or a single block (e.g. 16 KiB for seeding) into `out`.
    void readPieceInto(uint32_t pieceIndex, std::vector<uint8_t>& out) const;
    void readBlockInto(uint32_t pieceIndex, uint32_t begin, uint32_t length,
                       std::vector<uint8_t>& out) const;
    std::vector<uint8_t> readPiece(uint32_t pieceIndex) const;

private:
    struct FileHandle;

    void beginBatch() const;
    void endBatch() const;

    uint64_t pieceSize(uint32_t pieceIndex) const;
    void readRangeInto(uint64_t start, uint64_t length, std::vector<uint8_t>& out) const;
    std::filesystem::path resolveSafePath(const FileEntry& f) const;

    std::vector<FileEntry>                           files_;
    std::vector<std::filesystem::path>               fullPaths_;
    uint64_t                                         pieceLength_      = 0;
    uint64_t                                         totalLength_      = 0;
    std::filesystem::path                            root_;
    bool                                             hadExistingFiles_ = false;
    mutable std::vector<std::unique_ptr<FileHandle>> handles_;
    mutable std::atomic<int>                         batchDepth_{ 0 };
};

} // namespace wirehaul