#include "Downloader.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "PeerWire.hpp"
#include "Resume.hpp"
#include "Tracker.hpp"

namespace wirehaul {
namespace {

using SteadyClock = std::chrono::steady_clock;

// ============================================================================
// Configuration Constants
// ============================================================================

constexpr int    kSecondsWhenNoTracker   = 30;
constexpr int    kMinReannounceSeconds   = 30;
constexpr int    kMaxReannounceSeconds   = 180;
constexpr int    kResumeSaveIntervalSec  = 30;
constexpr int    kSleepPollMs            = 100;
constexpr int    kCliRefreshMs           = 250;
constexpr size_t kMaxConnectionsDefault  = 50;
constexpr size_t kEnoughPeers            = 150;
constexpr size_t kMaxConcurrentAnnounces = 6;
constexpr size_t kMaxBufferedLogs        = 200;

std::atomic<bool> gGlobalStopRequested{ false };

// ============================================================================
// Piece, Formatting & Timing Helpers
// ============================================================================

uint64_t pieceSize(const MetaInfo& m, size_t index) {
    uint64_t start = uint64_t(index) * m.pieceLength;
    return std::min<uint64_t>(m.pieceLength, m.totalLength - start);
}

uint64_t bytesHave(const MetaInfo& m, const std::vector<bool>& have) {
    uint64_t total = 0;
    for (size_t i = 0; i < have.size(); ++i) {
        if (have[i]) total += pieceSize(m, i);
    }
    return total;
}

int secondsToWait(const AnnounceResult& r) {
    if (r.peers.empty()) return kMinReannounceSeconds;
    if (r.minInterval > 0) {
        return int(std::max<uint32_t>(r.minInterval, uint32_t(kMinReannounceSeconds)));
    }
    return int(std::clamp<uint32_t>(r.interval, uint32_t(kMinReannounceSeconds), uint32_t(kMaxReannounceSeconds)));
}

bool isSupportedTracker(const std::string& url) {
    return url.rfind("http://", 0) == 0
        || url.rfind("https://", 0) == 0
        || url.rfind("udp://", 0) == 0;
}

std::string formatEta(int64_t seconds) {
    if (seconds < 0) return "--:--";
    const int64_t h = seconds / 3600;
    const int64_t m = (seconds % 3600) / 60;
    const int64_t s = seconds % 60;
    std::ostringstream oss;
    if (h > 0) {
        oss << h << ':' << std::setw(2) << std::setfill('0') << m << ':' << std::setw(2) << s;
    } else {
        oss << m << ':' << std::setw(2) << std::setfill('0') << s;
    }
    return oss.str();
}

// ============================================================================
// Parallel Tracker Announces
// ============================================================================

struct TrackerBatchResult {
    AnnounceResult           merged;
    std::vector<std::string> succeededTrackers;
};

template <typename LogFn>
std::optional<TrackerBatchResult> announceToTrackers(const MetaInfo& m, const AnnounceParams& ap,
                                                     const std::atomic<bool>& stopFlag,
                                                     LogFn&& log) {
    std::vector<std::string> supported;
    supported.reserve(m.trackers.size());
    for (const auto& t : m.trackers) {
        if (isSupportedTracker(t)) {
            supported.push_back(t);
        } else {
            log(t + ": skipped (not an http or udp address)");
        }
    }
    if (supported.empty()) return std::nullopt;

    TrackerBatchResult out;
    std::unordered_set<std::string> seenPeers;
    std::mutex mergeMutex;
    std::atomic<size_t> nextIdx{ 0 };
    std::atomic<bool> enoughPeers{ false };

    auto workerFn = [&] {
        while (!stopFlag.load(std::memory_order_relaxed) &&
               !enoughPeers.load(std::memory_order_relaxed)) {
            size_t i = nextIdx.fetch_add(1, std::memory_order_relaxed);
            if (i >= supported.size()) break;

            const std::string& url = supported[i];
            try {
                auto r = announce(url, m, ap);

                std::lock_guard<std::mutex> lock(mergeMutex);
                out.succeededTrackers.push_back(url);

                if (r.interval > 0 && (out.merged.interval == 0 || r.interval < out.merged.interval)) {
                    out.merged.interval = r.interval;
                }
                if (r.minInterval > 0 && (out.merged.minInterval == 0 || r.minInterval < out.merged.minInterval)) {
                    out.merged.minInterval = r.minInterval;
                }

                size_t added = 0;
                for (const auto& p : r.peers) {
                    if (seenPeers.insert(p.ip + ":" + std::to_string(p.port)).second) {
                        out.merged.peers.push_back(p);
                        ++added;
                    }
                }
                log(url + ": " + std::to_string(r.peers.size()) + " peers (" + std::to_string(added) + " new)");

                if (out.merged.peers.size() >= kEnoughPeers) {
                    enoughPeers.store(true, std::memory_order_relaxed);
                }
            } catch (const std::exception& e) {
                std::lock_guard<std::mutex> lock(mergeMutex);
                log(url + ": " + e.what());
            }
        }
    };

    const size_t numThreads = std::min(supported.size(), kMaxConcurrentAnnounces);
    std::vector<std::thread> threads;
    threads.reserve(numThreads);
    for (size_t t = 0; t < numThreads; ++t) {
        threads.emplace_back(workerFn);
    }
    for (auto& t : threads) {
        t.join();
    }

    if (out.succeededTrackers.empty()) return std::nullopt;
    return out;
}

void sayGoodbye(const std::vector<std::string>& trackers, const MetaInfo& m,
                const AnnounceParams& baseParams, bool complete) {
    if (trackers.empty()) return;

    std::atomic<size_t> nextIdx{ 0 };
    auto workerFn = [&] {
        while (true) {
            size_t i = nextIdx.fetch_add(1, std::memory_order_relaxed);
            if (i >= trackers.size()) break;

            AnnounceParams ap = baseParams;
            if (complete) {
                ap.event = AnnounceEvent::Completed;
                ap.left = 0;
                try { announce(trackers[i], m, ap); } catch (...) { continue; }
            }
            ap.event = AnnounceEvent::Stopped;
            try { announce(trackers[i], m, ap); } catch (...) {}
        }
    };

    const size_t numThreads = std::min(trackers.size(), kMaxConcurrentAnnounces);
    std::vector<std::thread> threads;
    threads.reserve(numThreads);
    for (size_t t = 0; t < numThreads; ++t) {
        threads.emplace_back(workerFn);
    }
    for (auto& t : threads) {
        t.join();
    }
}

} // namespace

// ============================================================================
// TorrentSession Implementation
// ============================================================================

const char* torrentStateName(TorrentState state) {
    switch (state) {
    case TorrentState::Idle:        return "Idle";
    case TorrentState::Checking:    return "Checking";
    case TorrentState::Downloading: return "Downloading";
    case TorrentState::Paused:      return "Paused";
    case TorrentState::Completed:   return "Completed";
    case TorrentState::Error:       return "Error";
    default:                        return "Unknown";
    }
}

TorrentSession::TorrentSession(MetaInfo m, Storage& storage, size_t maxConnections,
                               ConnectionLimiter* globalLimiter, uint16_t listenPort)
    : meta_(std::move(m)),
      storage_(storage),
      maxConnections_(std::max<size_t>(maxConnections, 1)),
      globalLimiter_(globalLimiter),
      listenPort_(listenPort) {
    stats_.name        = meta_.name;
    stats_.piecesTotal = meta_.pieceHashes.size();
    stats_.totalBytes  = meta_.totalLength;
}

TorrentSession::~TorrentSession() {
    requestStop();
    if (worker_.joinable()) {
        worker_.join();
    }
}

void TorrentSession::start() {
    if (running_.load(std::memory_order_relaxed)) return;
    if (worker_.joinable()) {
        worker_.join(); // clean up prior paused/stopped run before resuming
    }
    stopRequested_.store(false, std::memory_order_relaxed);
    completed_.store(false, std::memory_order_relaxed);
    running_.store(true, std::memory_order_relaxed);
    worker_ = std::thread(&TorrentSession::run, this);
}

void TorrentSession::requestStop() {
    stopRequested_.store(true, std::memory_order_relaxed);
}

bool TorrentSession::wait() {
    if (worker_.joinable()) {
        worker_.join();
    }
    return completed_.load(std::memory_order_relaxed);
}

TorrentStats TorrentSession::snapshot() const {
    std::lock_guard<std::mutex> lock(statsMutex_);
    return stats_;
}

std::vector<std::string> TorrentSession::takeNewLogs() {
    std::lock_guard<std::mutex> lock(statsMutex_);
    std::vector<std::string> out(pendingLogs_.begin(), pendingLogs_.end());
    pendingLogs_.clear();
    return out;
}

void TorrentSession::pushLog(std::string line) {
    std::lock_guard<std::mutex> lock(statsMutex_);
    if (pendingLogs_.size() >= kMaxBufferedLogs) {
        pendingLogs_.pop_front();
    }
    pendingLogs_.push_back(std::move(line));
}

void TorrentSession::run() {
    struct RunningGuard {
        std::atomic<bool>& flag;
        ~RunningGuard() { flag.store(false, std::memory_order_relaxed); }
    } runGuard{ running_ };

    try {
        std::vector<bool> have(meta_.pieceHashes.size(), false);

        // Phase 1: Fast resume or full SHA-1 recheck if files exist or resume file exists.
        if (storage_.hadExistingFiles() || std::filesystem::exists(resumeFilePath(meta_, storage_))) {
            {
                std::lock_guard<std::mutex> lock(statsMutex_);
                stats_.state      = TorrentState::Checking;
                stats_.statusText = "Checking files on disk...";
            }
            bool usedFast = false;
            size_t good = restoreOrRecheck(meta_, storage_, have, [&](size_t checked, size_t total) {
                std::lock_guard<std::mutex> lock(statsMutex_);
                stats_.piecesDone = checked;
                stats_.statusText = "Checked " + std::to_string(checked) + "/" + std::to_string(total);
            }, &usedFast);

            const uint64_t doneBytes = bytesHave(meta_, have);
            {
                std::lock_guard<std::mutex> lock(statsMutex_);
                stats_.piecesDone     = good;
                stats_.bytesDone      = doneBytes;
                stats_.usedFastResume = usedFast;
            }
            pushLog(std::string(usedFast ? "fast-resumed " : "verified ")
                    + std::to_string(good) + " of " + std::to_string(have.size()) + " pieces on disk");

            if (good == have.size()) {
                completed_.store(true, std::memory_order_relaxed);
                std::lock_guard<std::mutex> lock(statsMutex_);
                stats_.state      = TorrentState::Completed;
                stats_.etaSeconds = 0;
                stats_.statusText = "Already complete";
                return;
            }
        }

        // Phase 2: Continuous swarm + live background tracker re-announcing.
        const PeerId   myId             = makePeerId();
        const uint64_t initialHaveBytes = bytesHave(meta_, have);
        std::atomic<uint64_t> liveBytesDone{ initialHaveBytes };
        std::atomic<bool>     swarmDone{ false };

        PeerFeeder feeder;
        std::mutex trackersMutex;
        std::unordered_set<std::string> contactedTrackers;

        {
            std::lock_guard<std::mutex> lock(statsMutex_);
            stats_.state      = TorrentState::Downloading;
            stats_.statusText = "Announcing to trackers...";
        }

        auto logFn = [&](std::string msg) { pushLog(std::move(msg)); };

        std::thread trackerThread([&] {
            bool firstAnnounce = true;
            std::unordered_set<std::string> uniquePeers;

            while (!stopRequested_.load(std::memory_order_relaxed) &&
                   !swarmDone.load(std::memory_order_relaxed)) {
                AnnounceParams ap;
                ap.peerId     = myId;
                ap.port       = listenPort_;
                const uint64_t current = liveBytesDone.load(std::memory_order_relaxed);
                ap.downloaded = current > initialHaveBytes ? (current - initialHaveBytes) : 0;
                ap.left       = meta_.totalLength > current ? (meta_.totalLength - current) : 0;
                ap.event      = firstAnnounce ? AnnounceEvent::Started : AnnounceEvent::None;
                firstAnnounce = false;

                int waitSec = kSecondsWhenNoTracker;
                if (auto batch = announceToTrackers(meta_, ap, stopRequested_, logFn)) {
                    {
                        std::lock_guard<std::mutex> lock(trackersMutex);
                        for (const auto& t : batch->succeededTrackers) {
                            contactedTrackers.insert(t);
                        }
                    }
                    for (const auto& p : batch->merged.peers) {
                        uniquePeers.insert(p.ip + ":" + std::to_string(p.port));
                    }
                    {
                        std::lock_guard<std::mutex> lock(statsMutex_);
                        stats_.knownPeers = uniquePeers.size();
                    }
                    if (!batch->merged.peers.empty()) {
                        feeder.push(batch->merged.peers);
                    }
                    waitSec = secondsToWait(batch->merged);
                }

                const auto deadline = SteadyClock::now() + std::chrono::seconds(waitSec);
                while (!stopRequested_.load(std::memory_order_relaxed) &&
                       !swarmDone.load(std::memory_order_relaxed) &&
                       SteadyClock::now() < deadline) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(kSleepPollMs));
                }
            }
            feeder.close();
        });

        const auto downloadStart = SteadyClock::now();
        auto lastResumeSave      = downloadStart;
        uint64_t sessionBytes    = 0;

        auto progress = [&](uint32_t pieceIdx, size_t done, size_t total) {
            const uint64_t pBytes  = pieceSize(meta_, pieceIdx);
            sessionBytes          += pBytes;
            const uint64_t nowHave = initialHaveBytes + sessionBytes;
            liveBytesDone.store(nowHave, std::memory_order_relaxed);

            const auto now       = SteadyClock::now();
            const double elapsed = std::chrono::duration<double>(now - downloadStart).count();
            const double bps     = elapsed > 0.25 ? double(sessionBytes) / elapsed : 0.0;
            const uint64_t rem   = meta_.totalLength > nowHave ? (meta_.totalLength - nowHave) : 0;
            const int64_t eta    = (bps > 1.0) ? int64_t(double(rem) / bps) : -1;

            {
                std::lock_guard<std::mutex> lock(statsMutex_);
                stats_.piecesDone  = done;
                stats_.bytesDone   = nowHave;
                stats_.downloadBps = bps;
                stats_.etaSeconds  = (done == total) ? 0 : eta;
                stats_.statusText  = "Downloading";
            }

            if (done == total || now - lastResumeSave >= std::chrono::seconds(kResumeSaveIntervalSec)) {
                lastResumeSave = now;
                saveResumeState(meta_, storage_, have);
            }
        };

        auto report = [&](const PeerReport& rep) {
            if (rep.pieces > 0) {
                pushLog(rep.peer.ip + ":" + std::to_string(rep.peer.port)
                        + " gave us " + std::to_string(rep.pieces) + " pieces");
            }
        };

        auto onActivePeers = [&](size_t active) {
            std::lock_guard<std::mutex> lock(statsMutex_);
            stats_.activePeers = active;
        };

        auto shouldStop = [&] { return stopRequested_.load(std::memory_order_relaxed); };

        downloadFromPeers(
            std::vector<Peer>{}, meta_, myId, storage_, have,
            progress, report, shouldStop, maxConnections_,
            &feeder, onActivePeers, globalLimiter_);

        swarmDone.store(true, std::memory_order_relaxed);
        feeder.close();
        if (trackerThread.joinable()) {
            trackerThread.join();
        }

        const size_t doneCount = size_t(std::count(have.begin(), have.end(), true));
        const bool   done      = (doneCount == have.size());
        if (doneCount > 0) {
            saveResumeState(meta_, storage_, have);
        }

        AnnounceParams finalAp;
        finalAp.peerId     = myId;
        finalAp.port       = listenPort_;
        const uint64_t end = bytesHave(meta_, have);
        finalAp.downloaded = end > initialHaveBytes ? (end - initialHaveBytes) : 0;
        finalAp.left       = meta_.totalLength > end ? (meta_.totalLength - end) : 0;

        std::vector<std::string> goodbyeList;
        {
            std::lock_guard<std::mutex> lock(trackersMutex);
            goodbyeList.assign(contactedTrackers.begin(), contactedTrackers.end());
        }
        sayGoodbye(goodbyeList, meta_, finalAp, done);

        completed_.store(done, std::memory_order_relaxed);
        {
            std::lock_guard<std::mutex> lock(statsMutex_);
            stats_.piecesDone  = doneCount;
            stats_.bytesDone   = end;
            stats_.activePeers = 0;
            stats_.downloadBps = 0.0;
            stats_.state       = done ? TorrentState::Completed : TorrentState::Paused;
            stats_.etaSeconds  = done ? 0 : -1;
            stats_.statusText  = done ? "Download complete" : "Paused / stopped";
        }
    } catch (const std::exception& e) {
        std::lock_guard<std::mutex> lock(statsMutex_);
        stats_.state      = TorrentState::Error;
        stats_.statusText = e.what();
    }
}

// ============================================================================
// Legacy Single-Torrent CLI Entry Points
// ============================================================================

void requestStop() {
    gGlobalStopRequested.store(true, std::memory_order_relaxed);
}

bool runDownload(const MetaInfo& m, Storage& storage) {
    gGlobalStopRequested.store(false, std::memory_order_relaxed);

    TorrentSession session(m, storage, kMaxConnectionsDefault);
    session.start();

    for (;;) {
        if (gGlobalStopRequested.load(std::memory_order_relaxed)) {
            session.requestStop();
        }

        for (const auto& line : session.takeNewLogs()) {
            std::cout << "\r" << line << "                    \n";
        }

        const TorrentStats st = session.snapshot();
        if (st.state == TorrentState::Completed ||
            st.state == TorrentState::Paused ||
            st.state == TorrentState::Error) {
            break;
        }

        if (st.state == TorrentState::Checking) {
            std::cout << "\r" << st.statusText << "   " << std::flush;
        } else if (st.state == TorrentState::Downloading) {
            const size_t pct  = st.piecesTotal ? (st.piecesDone * 100 / st.piecesTotal) : 0;
            const double mbps = st.downloadBps / (1024.0 * 1024.0);
            std::cout << "\rpieces " << st.piecesDone << '/' << st.piecesTotal
                      << " (" << pct << "%) "
                      << std::fixed << std::setprecision(1) << mbps << " MB/s"
                      << " | peers " << st.activePeers << '/' << st.knownPeers
                      << " | ETA " << formatEta(st.etaSeconds) << "   " << std::flush;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(kCliRefreshMs));
    }

    const bool ok = session.wait();
    for (const auto& line : session.takeNewLogs()) {
        std::cout << "\n" << line;
    }

    const TorrentStats finalSt = session.snapshot();
    std::cout << "\n";
    if (ok) {
        std::cout << "download complete\n";
    } else if (finalSt.state == TorrentState::Error) {
        std::cout << "error: " << finalSt.statusText << "\n";
    } else {
        std::cout << "stopped. " << finalSt.piecesDone << " of " << finalSt.piecesTotal
                  << " pieces are saved. Run again to resume.\n";
    }
    return ok;
}

} // namespace wirehaul