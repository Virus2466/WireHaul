#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "Metainfo.hpp"
#include "PeerWire.hpp"
#include "Seeder.hpp"
#include "Storage.hpp"

namespace wirehaul {

enum class TorrentState {
    Idle,
    Checking,
    Downloading,
    Seeding,
    Paused,
    Completed,
    Error
};

const char* torrentStateName(TorrentState state);

struct TorrentStats {
    std::string  name;
    TorrentState state          = TorrentState::Idle;
    size_t       piecesDone     = 0;
    size_t       piecesTotal    = 0;
    uint64_t     bytesDone      = 0;
    uint64_t     totalBytes     = 0;
    uint64_t     bytesUploaded  = 0;
    double       downloadBps    = 0.0;
    double       uploadBps      = 0.0;
    int64_t      etaSeconds     = -1; // -1 = unknown
    size_t       activePeers    = 0;
    size_t       uploadPeers    = 0;
    size_t       knownPeers     = 0;
    bool         usedFastResume = false;
    std::string  statusText;
};

// Self-contained, UI-ready torrent controller.
// Handles fast-resume/recheck, continuous swarm downloading, live background tracker
// re-announcing, and optional seeding via a shared Seeder.
class TorrentSession {
public:
    TorrentSession(MetaInfo m, Storage& storage, size_t maxConnections = 50,
                   ConnectionLimiter* globalLimiter = nullptr, uint16_t listenPort = 6881,
                   Seeder* seeder = nullptr, bool seedAfterComplete = false);
    ~TorrentSession();

    TorrentSession(const TorrentSession&) = delete;
    TorrentSession& operator=(const TorrentSession&) = delete;

    void start();
    void requestStop();
    bool wait();

    bool isRunning() const { return running_.load(std::memory_order_relaxed); }
    const MetaInfo& meta() const { return meta_; }

    TorrentStats snapshot() const;
    std::vector<std::string> takeNewLogs();

private:
    void run();
    void pushLog(std::string line);

    MetaInfo                meta_;
    Storage&                storage_;
    size_t                  maxConnections_    = 50;
    ConnectionLimiter*      globalLimiter_     = nullptr;
    uint16_t                listenPort_        = 6881;
    Seeder*                 seeder_            = nullptr;
    bool                    seedAfterComplete_ = false;
    std::atomic<bool>       stopRequested_{ false };
    std::atomic<bool>       running_{ false };
    std::atomic<bool>       completed_{ false };
    std::thread             worker_;

    mutable std::mutex      statsMutex_;
    TorrentStats            stats_;
    std::deque<std::string> pendingLogs_;
};

// Legacy single-torrent CLI helpers.
void requestStop();
bool runDownload(const MetaInfo& m, Storage& storage);

} // namespace wirehaul