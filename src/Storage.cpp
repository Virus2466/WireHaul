#include "Storage.hpp"

#include <algorithm>
#include <fstream>
#include <mutex>
#include <stdexcept>
#include <string>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <winioctl.h>
#endif

namespace fs = std::filesystem;

namespace wirehaul {

struct Storage::FileHandle {
    std::mutex   mutex;
    std::fstream stream;
    bool         open     = false;
    bool         writable = false;
};

namespace {

// ============================================================================
// Low-Level Stream, Path & Sparse-File Helpers
// ============================================================================

fs::path pathFromUtf8(const std::string& s) {
    return fs::path(std::u8string(s.begin(), s.end()));
}

// On Windows NTFS, marking a newly created file sparse prevents fs::resize_file()
// from synchronously zeroing gigabytes on startup. Best-effort: silently ignored
// on filesystems that don't support sparse files (e.g. FAT32/exFAT).
void markSparseIfSupported(const fs::path& path) {
#ifdef _WIN32
    HANDLE handle = CreateFileW(
        path.c_str(),
        GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE,
        nullptr,
        OPEN_EXISTING,
        FILE_ATTRIBUTE_NORMAL,
        nullptr);
    if (handle == INVALID_HANDLE_VALUE) {
        return;
    }
    DWORD bytesReturned = 0;
    DeviceIoControl(handle, FSCTL_SET_SPARSE, nullptr, 0, nullptr, 0, &bytesReturned, nullptr);
    CloseHandle(handle);
#else
    (void)path; // POSIX filesystems (ext4, XFS, APFS, Btrfs) create sparse files on truncate automatically.
#endif
}

void writeToStream(std::fstream& f, const fs::path& path,
                   uint64_t offset, const uint8_t* data, uint64_t length) {
    f.clear();
    f.seekp(static_cast<std::streamoff>(offset));
    f.write(reinterpret_cast<const char*>(data), static_cast<std::streamsize>(length));
    if (!f) {
        throw std::runtime_error("write failed: " + path.string());
    }
}

void readFromStream(std::fstream& f, const fs::path& path,
                    uint64_t offset, uint8_t* out, uint64_t length) {
    f.clear();
    f.seekg(static_cast<std::streamoff>(offset));
    f.read(reinterpret_cast<char*>(out), static_cast<std::streamsize>(length));
    if (static_cast<uint64_t>(f.gcount()) != length) {
        throw std::runtime_error("read failed: " + path.string());
    }
}

void writeAt(const fs::path& path, uint64_t offset, const uint8_t* data, uint64_t length) {
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    if (!f) {
        throw std::runtime_error("cannot open file for writing: " + path.string());
    }
    writeToStream(f, path, offset, data, length);
    f.flush();
    if (!f) {
        throw std::runtime_error("write failed: " + path.string());
    }
}

void readAt(const fs::path& path, uint64_t offset, uint8_t* out, uint64_t length) {
    std::fstream f(path, std::ios::in | std::ios::binary);
    if (!f) {
        throw std::runtime_error("cannot open file for reading: " + path.string());
    }
    readFromStream(f, path, offset, out, length);
}

} // namespace

// ============================================================================
// File Span Mapping
// ============================================================================

std::vector<FileSpan> splitIntoFileSpans(const std::vector<FileEntry>& files,
                                         uint64_t start, uint64_t length) {
    std::vector<FileSpan> spans;
    const uint64_t end = start + length;
    uint64_t fileStart = 0;

    for (size_t i = 0; i < files.size() && fileStart < end; ++i) {
        const uint64_t fileEnd = fileStart + files[i].length;
        const uint64_t from    = std::max(start, fileStart);
        const uint64_t to      = std::min(end, fileEnd);
        if (from < to) {
            spans.push_back({ i, from - fileStart, from - start, to - from });
        }
        fileStart = fileEnd;
    }
    return spans;
}

// ============================================================================
// OpenGuard & Batch Handle Management
// ============================================================================

Storage::OpenGuard::OpenGuard(const Storage& storage) : storage_(storage) {
    storage_.beginBatch();
}

Storage::OpenGuard::~OpenGuard() {
    storage_.endBatch();
}

void Storage::beginBatch() const {
    batchDepth_.fetch_add(1, std::memory_order_acq_rel);
}

void Storage::endBatch() const {
    int prev = batchDepth_.fetch_sub(1, std::memory_order_acq_rel);
    if (prev <= 1) {
        if (prev < 1) {
            batchDepth_.store(0, std::memory_order_release);
        }
        for (auto& h : handles_) {
            std::lock_guard<std::mutex> lock(h->mutex);
            if (h->open) {
                if (h->writable) {
                    h->stream.flush();
                }
                h->stream.close();
                h->open     = false;
                h->writable = false;
            }
        }
    }
}

// ============================================================================
// Storage Construction & Path Validation
// ============================================================================

fs::path Storage::resolveSafePath(const FileEntry& f) const {
    fs::path full = (root_ / pathFromUtf8(f.path)).lexically_normal();
    fs::path rel  = full.lexically_relative(root_);
    if (rel.empty() || rel == "." || *rel.begin() == "..") {
        throw std::runtime_error("file path leaves the download folder: " + f.path);
    }
    return full;
}

Storage::Storage(const MetaInfo& m, const fs::path& downloadDir)
    : files_(m.files),
      pieceLength_(m.pieceLength),
      totalLength_(m.totalLength),
      root_(fs::absolute(downloadDir).lexically_normal()) {
    if (pieceLength_ == 0) {
        throw std::runtime_error("piece length is zero");
    }
    fs::create_directories(root_);

    fullPaths_.reserve(files_.size());
    handles_.reserve(files_.size());

    // Precompute validated paths and verify available free disk space.
    uint64_t needed = 0;
    for (const auto& f : files_) {
        fs::path full = resolveSafePath(f);
        uint64_t existing = fs::exists(full) ? fs::file_size(full) : 0;
        if (existing > 0) hadExistingFiles_ = true;
        if (f.length > existing) needed += f.length - existing;
        fullPaths_.push_back(std::move(full));
    }

    const uint64_t freeBytes = fs::space(root_).available;
    if (needed > freeBytes) {
        throw std::runtime_error(
            "not enough free disk space: need " + std::to_string(needed / (1024 * 1024))
            + " MB, only " + std::to_string(freeBytes / (1024 * 1024)) + " MB free");
    }

    // Create target files (marked sparse on Windows) and resize to logical torrent size.
    for (size_t i = 0; i < files_.size(); ++i) {
        const fs::path& full = fullPaths_[i];
        fs::create_directories(full.parent_path());

        const bool created = !fs::exists(full);
        if (created) {
            std::ofstream create(full, std::ios::binary);
            if (!create) {
                throw std::runtime_error("cannot create file: " + full.string());
            }
        }
        if (created && files_[i].length > 0) {
            markSparseIfSupported(full);
        }
        if (fs::file_size(full) != files_[i].length) {
            fs::resize_file(full, files_[i].length);
        }
        handles_.push_back(std::make_unique<FileHandle>());
    }
}

Storage::~Storage() = default;

// ============================================================================
// Piece Read / Write
// ============================================================================

uint64_t Storage::pieceSize(uint32_t pieceIndex) const {
    const uint64_t start = uint64_t(pieceIndex) * pieceLength_;
    if (start >= totalLength_) {
        throw std::runtime_error("no such piece");
    }
    return std::min(pieceLength_, totalLength_ - start);
}

void Storage::writePiece(uint32_t pieceIndex, std::span<const uint8_t> data) {
    if (data.size() != pieceSize(pieceIndex)) {
        throw std::runtime_error("piece has wrong size");
    }

    const uint64_t start   = uint64_t(pieceIndex) * pieceLength_;
    const bool     batched = batchDepth_.load(std::memory_order_acquire) > 0;

    for (const auto& s : splitIntoFileSpans(files_, start, data.size())) {
        const fs::path& path = fullPaths_[s.fileIndex];
        auto& h = *handles_[s.fileIndex];
        std::lock_guard<std::mutex> lock(h.mutex);

        if (batched) {
            if (!h.open || !h.writable) {
                if (h.open) {
                    h.stream.close();
                    h.open = false;
                }
                h.stream.open(path, std::ios::in | std::ios::out | std::ios::binary);
                if (!h.stream) {
                    throw std::runtime_error("cannot open file for writing: " + path.string());
                }
                h.open     = true;
                h.writable = true;
            }
            writeToStream(h.stream, path, s.offsetInFile, data.data() + s.offsetInPiece, s.length);
        } else {
            writeAt(path, s.offsetInFile, data.data() + s.offsetInPiece, s.length);
        }
    }
}

void Storage::readPieceInto(uint32_t pieceIndex, std::vector<uint8_t>& out) const {
    const uint64_t size    = pieceSize(pieceIndex);
    const uint64_t start   = uint64_t(pieceIndex) * pieceLength_;
    const bool     batched = batchDepth_.load(std::memory_order_acquire) > 0;

    out.resize(size);
    for (const auto& s : splitIntoFileSpans(files_, start, size)) {
        const fs::path& path = fullPaths_[s.fileIndex];
        auto& h = *handles_[s.fileIndex];
        std::lock_guard<std::mutex> lock(h.mutex);

        if (batched) {
            if (!h.open) {
                // Open read-only so resume checks succeed even on read-only completed files.
                h.stream.open(path, std::ios::in | std::ios::binary);
                if (!h.stream) {
                    throw std::runtime_error("cannot open file for reading: " + path.string());
                }
                h.open     = true;
                h.writable = false;
            }
            readFromStream(h.stream, path, s.offsetInFile, out.data() + s.offsetInPiece, s.length);
        } else {
            readAt(path, s.offsetInFile, out.data() + s.offsetInPiece, s.length);
        }
    }
}

std::vector<uint8_t> Storage::readPiece(uint32_t pieceIndex) const {
    std::vector<uint8_t> out;
    readPieceInto(pieceIndex, out);
    return out;
}

} // namespace wirehaul