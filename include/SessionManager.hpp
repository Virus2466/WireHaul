#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "Downloader.hpp"
#include "Metainfo.hpp"
#include "PeerWire.hpp"
#include "Storage.hpp"

namespace wirehaul {

struct ManagedTorrentSnapshot {
    size_t       id = 0;
    std::string  infoHashHex;
    TorrentStats stats;
};

struct SessionManagerConfig {
    size_t   maxTotalConnections   = 60;
    size_t   maxConnectionsPerItem = 40;
    uint16_t listenPort            = 6881;
};

// Manages multiple concurrent torrents under one shared global connection budget.
// Thread-safe for both CLI loops and future GUI/WebView event handlers.
class SessionManager {
public:
    explicit SessionManager(SessionManagerConfig config = {});
    ~SessionManager();

    SessionManager(const SessionManager&) = delete;
    SessionManager& operator=(const SessionManager&) = delete;

    // Adds a torrent and starts downloading immediately. Returns a stable numeric ID.
    size_t addTorrent(const std::filesystem::path& torrentFile,
                      const std::filesystem::path& downloadDir);
    size_t addTorrent(MetaInfo meta, const std::filesystem::path& downloadDir);

    void pauseTorrent(size_t id);
    void resumeTorrent(size_t id);
    void removeTorrent(size_t id);

    void stopAll();
    void waitAll();

    bool anyRunning() const;
    bool allCompleted() const;
    size_t torrentCount() const;
    size_t activeConnections() const { return limiter_.active(); }
    size_t maxConnections() const { return limiter_.limit(); }

    std::vector<ManagedTorrentSnapshot> snapshots() const;
    std::vector<std::string> takeAllLogs();

private:
    struct Entry {
        size_t                          id = 0;
        std::string                     infoHashHex;
        std::unique_ptr<Storage>        storage;
        std::unique_ptr<TorrentSession> session;
    };

    SessionManagerConfig                config_;
    ConnectionLimiter                   limiter_;
    mutable std::mutex                  mutex_;
    size_t                              nextId_ = 1;
    std::vector<std::unique_ptr<Entry>> entries_;
};

} // namespace wirehaul