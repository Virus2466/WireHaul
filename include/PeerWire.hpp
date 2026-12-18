#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "Metainfo.hpp"
#include "Storage.hpp"
#include "Tracker.hpp"

namespace wirehaul {

using PeerId    = std::array<uint8_t, 20>;
using HandShake = std::array<uint8_t, 68>;

constexpr size_t   HandshakeSize  = 68;
constexpr uint32_t MaxMessageSize = 2 * 1024 * 1024; // drop peers sending oversized frames

struct Message {
    bool                 keepAlive = false;
    uint8_t              id        = 0;
    std::vector<uint8_t> payload;
};

struct PeerSessionResult {
    PeerId               remotePeerId{};
    std::vector<uint8_t> messageIds;
    std::vector<uint8_t> bitfield;
};

struct PeerReport {
    Peer        peer;
    size_t      pieces = 0;
    std::string error;
};

using ProgressFn    = std::function<void(uint32_t pieceIndex, size_t piecesDone, size_t piecesTotal)>;
using PeerReportFn  = std::function<void(const PeerReport&)>;
using StopFn        = std::function<bool()>;
using ActivePeersFn = std::function<void(size_t activePeers)>;

// Lock-free global connection budget shared across multiple concurrent TorrentSessions.
class ConnectionLimiter {
public:
    explicit ConnectionLimiter(size_t maxConnections)
        : limit_(std::max<size_t>(maxConnections, 1)) {}

    bool tryAcquire() {
        size_t cur = active_.load(std::memory_order_relaxed);
        while (cur < limit_) {
            if (active_.compare_exchange_weak(
                    cur, cur + 1, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                return true;
            }
        }   
        return false;
    }

     void release() {
        active_.fetch_sub(1, std::memory_order_acq_rel);
    }

    size_t active() const { return active_.load(std::memory_order_relaxed); }
    size_t limit()  const { return limit_;}

private:
    size_t              limit_;
    std::atomic<size_t> active_{ 0 };
};

// Thread-safe queue for injecting freshly announced peers into a running swarm
// without tearing down existing warm connections.
class PeerFeeder {
public:
    void push(const std::vector<Peer>& peers) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& p : peers) {
            pending_.push_back(p);
        }
    }

    std::vector<Peer> drain() {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<Peer> out(pending_.begin(), pending_.end());
        pending_.clear();
        return out;
    }

    void close() {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
    }

    bool isClosed() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return closed_;
    }

private:
    mutable std::mutex mutex_;
    std::deque<Peer>   pending_;
    bool               closed_ = false;
};

// Handshake & wire helpers
HandShake buildHandShake(const Sha1Digest& infoHash, const PeerId& myId);
std::optional<PeerId> parseHandshake(const HandShake& hello, const Sha1Digest& expectedInfoHash);
const char* messageName(uint8_t id);
size_t countPieces(const std::vector<uint8_t>& bitfield, size_t totalPieces);

// Single-peer entry points
PeerSessionResult runPeerSession(const Peer& peer, const MetaInfo& m, const PeerId& myId);
std::vector<uint8_t> downloadPiece(const Peer& peer, const MetaInfo& m,
                                   const PeerId& myId, uint32_t pieceIndex);

// Swarm download entry points (pass PeerFeeder for live re-announce, ConnectionLimiter for shared cap)
size_t downloadFromPeers(const std::vector<Peer>& peers, const MetaInfo& m, const PeerId& myId,
                         Storage& storage, std::vector<bool>& have,
                         const ProgressFn& progress, const PeerReportFn& report,
                         const StopFn& shouldStop, size_t maxConnections,
                         PeerFeeder* feeder = nullptr,
                         const ActivePeersFn& onActivePeers = nullptr,
                         ConnectionLimiter* globalLimiter = nullptr);

size_t downloadFromPeer(const Peer& peer, const MetaInfo& m, const PeerId& myId,
                        Storage& storage, std::vector<bool>& have,
                        const ProgressFn& progress);

} // namespace wirehaul