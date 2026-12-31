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
#include "Seeder.hpp"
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
    bool     enableSeeding         = true;  // accept inbound peer connections
    bool     seedAfterComplete     = false; // keep seeding after 100% until stopped
};

// Manages multiple concurrent torrents under one shared global connection budget
// and one shared inbound TCP Seeder listener.
class SessionManager {
public:
    explicit SessionManager(SessionManagerConfig config = {});
    ~SessionManager();

    SessionManager(const SessionManager&) = delete;
    SessionManager& operator=(const SessionManager&) = delete;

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
    uint16_t listeningPort() const { return seeder_ ? seeder_->listeningPort() : 0; }
    std::string seederError() const { return seeder_ ? seeder_->lastError() : ""; }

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
    std::unique_ptr<Seeder>             seeder_;
    mutable std::mutex                  mutex_;
    size_t                              nextId_ = 1;
    std::vector<std::unique_ptr<Entry>> entries_;
};

} // namespace wirehaul