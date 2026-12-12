
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "PeerWire.hpp"
#include "Resume.hpp"
#include "Tracker.hpp"
#include "Downloader.hpp"
namespace wirehaul {
namespace {

using SteadyClock = std::chrono::steady_clock;

// ============================================================================
// Configuration Constants
// ============================================================================

constexpr int    kMaxRounds              = 20;
constexpr int    kMaxStalledRounds       = 5;
constexpr int    kSecondsWhenNoTracker   = 60;
constexpr int    kMinWaitSeconds         = 30;
constexpr int    kMaxWaitSeconds         = 180;
constexpr int    kSleepPollMs            = 100;
constexpr size_t kMaxConnections         = 50;
constexpr size_t kEnoughPeers            = 150;
constexpr size_t kMaxConcurrentAnnounces = 6;

std::atomic<bool> gStopRequested{ false };

// ============================================================================
// Piece & Timing Helpers
// ============================================================================

void sleepUnlessStopped(int seconds) {
    const auto deadline = SteadyClock::now() + std::chrono::seconds(seconds);
    while (!gStopRequested.load(std::memory_order_relaxed) && SteadyClock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(kSleepPollMs));
    }
}

bool isComplete(const std::vector<bool>& have) {
    return std::find(have.begin(), have.end(), false) == have.end();
}

size_t countHave(const std::vector<bool>& have) {
    return size_t(std::count(have.begin(), have.end(), true));
}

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

uint64_t bytesLeft(const MetaInfo& m, const std::vector<bool>& have) {
    return m.totalLength - bytesHave(m, have);
}

int secondsToWait(const AnnounceResult& r) {
    if (r.peers.empty()) return kMinWaitSeconds;
    if (r.minInterval > 0) {
        return int(std::max<uint32_t>(r.minInterval, uint32_t(kMinWaitSeconds)));
    }
    return int(std::clamp<uint32_t>(r.interval, uint32_t(kMinWaitSeconds), uint32_t(kMaxWaitSeconds)));
}

bool isSupportedTracker(const std::string& url) {
    return url.rfind("http://", 0) == 0
        || url.rfind("https://", 0) == 0
        || url.rfind("udp://", 0) == 0;
}

// ============================================================================
// Resume Recheck
// ============================================================================

void markPiecesAlreadyOnDisk(const MetaInfo& m, const Storage& storage, std::vector<bool>& have) {
    if (!storage.hadExistingFiles()) return;

    std::cout << "checking the files already on disk...\n";
    auto lastPrint = SteadyClock::now();

    size_t good = recheckPieces(m, storage, have, [&](size_t checked, size_t total) {
        auto now = SteadyClock::now();
        if (checked != total && now - lastPrint < std::chrono::seconds(1)) return;
        lastPrint = now;
        std::cout << "\rchecked " << checked << '/' << total << "   " << std::flush;
    });

    std::cout << "\nfound " << good << " of " << have.size() << " pieces already on disk\n";
}

// ============================================================================
// Parallel Tracker Announces
// ============================================================================

struct TrackerBatchResult {
    AnnounceResult merged;
    std::vector<std::string> succeededTrackers;
};

std::optional<TrackerBatchResult> announceToTrackers(const MetaInfo& m, const AnnounceParams& ap) {
    std::vector<std::string> supported;
    supported.reserve(m.trackers.size());
    for (const auto& t : m.trackers) {
        if (isSupportedTracker(t)) {
            supported.push_back(t);
        } else {
            std::cout << t << ": skipped (not an http or udp address)\n";
        }
    }
    if (supported.empty()) return std::nullopt;

    TrackerBatchResult out;
    std::unordered_set<std::string> seenPeers;
    std::mutex mergeMutex;
    std::atomic<size_t> nextIdx{ 0 };
    std::atomic<bool> enoughPeers{ false };

    auto workerFn = [&] {
        while (!gStopRequested.load(std::memory_order_relaxed) &&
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
                std::cout << url << ": " << r.peers.size() << " peers (" << added << " new)\n";

                if (out.merged.peers.size() >= kEnoughPeers) {
                    enoughPeers.store(true, std::memory_order_relaxed);
                }
            } catch (const std::exception& e) {
                std::lock_guard<std::mutex> lock(mergeMutex);
                std::cout << url << ": " << e.what() << '\n';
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

// ============================================================================
// Download Round & Orchestration
// ============================================================================

void downloadRound(const AnnounceResult& r, const MetaInfo& m, const PeerId& myId,
                   Storage& storage, std::vector<bool>& have) {
    const auto roundStart = SteadyClock::now();
    auto lastPrint = roundStart;
    uint64_t bytesInRound = 0;

    auto progress = [&](uint32_t pieceIdx, size_t done, size_t total) {
        bytesInRound += pieceSize(m, pieceIdx);
        auto now = SteadyClock::now();
        if (done != total && now - lastPrint < std::chrono::seconds(1)) return;
        lastPrint = now;

        double elapsed = std::chrono::duration<double>(now - roundStart).count();
        double mbPerSec = elapsed > 0.05
            ? double(bytesInRound) / (1024.0 * 1024.0 * elapsed)
            : 0.0;
        std::cout << "\rpieces " << done << '/' << total
                  << " (" << (done * 100 / total) << "%) "
                  << (int(mbPerSec * 10) / 10.0) << " MB/s   " << std::flush;
    };

    size_t activePeers      = 0;
    size_t unreachablePeers = 0;
    size_t droppedPeers     = 0;

    auto report = [&](const PeerReport& rep) {
        if (rep.pieces > 0) {
            ++activePeers;
            std::cout << '\n' << rep.peer.ip << ':' << rep.peer.port
                      << " gave us " << rep.pieces << " pieces\n";
        } else if (!rep.error.empty()) {
            if (rep.error.find("[while connecting]") != std::string::npos) {
                ++unreachablePeers;
            } else {
                ++droppedPeers;
            }
        }
    };

    auto shouldStop = [] { return gStopRequested.load(std::memory_order_relaxed); };

    std::cout << "trying " << r.peers.size() << " peers, up to " << kMaxConnections << " at a time\n";
    size_t got = downloadFromPeers(r.peers, m, myId, storage, have, progress, report, shouldStop, kMaxConnections);
    std::cout << "\nround summary: " << got << " pieces from " << activePeers << " peers"
              << " (" << unreachablePeers << " unreachable, " << droppedPeers << " dropped/choked)\n";
}

bool downloadTorrent(const MetaInfo& m, Storage& storage, std::vector<bool>& have) {
    AnnounceParams ap;
    ap.peerId = makePeerId();

    const uint64_t initialHaveBytes = bytesHave(m, have);
    std::unordered_set<std::string> contactedTrackers;
    int stalledRounds = 0;

    for (int round = 1;
         round <= kMaxRounds && !isComplete(have) && !gStopRequested.load(std::memory_order_relaxed);
         ++round) {
        const size_t before = countHave(have);
        const uint64_t currentHave = bytesHave(m, have);
        ap.downloaded = currentHave > initialHaveBytes ? (currentHave - initialHaveBytes) : 0;
        ap.left       = m.totalLength - currentHave;
        ap.event      = (round == 1) ? AnnounceEvent::Started : AnnounceEvent::None;

        int wait = kSecondsWhenNoTracker;
        if (auto batch = announceToTrackers(m, ap)) {
            for (const auto& t : batch->succeededTrackers) {
                contactedTrackers.insert(t);
            }
            if (!batch->merged.peers.empty()) {
                downloadRound(batch->merged, m, ap.peerId, storage, have);
            }
            wait = secondsToWait(batch->merged);
        }

        const size_t after = countHave(have);
        stalledRounds = (after > before) ? 0 : stalledRounds + 1;

        if (isComplete(have) || gStopRequested.load(std::memory_order_relaxed) ||
            round == kMaxRounds || stalledRounds >= kMaxStalledRounds) {
            break;
        }

        std::cout << "round " << round << " of " << kMaxRounds << ": "
                  << (have.size() - after) << " pieces left\n"
                  << "Asking the tracker again in " << wait
                  << " s (Ctrl+C to stop, you can resume later)\n";
        sleepUnlessStopped(wait);
    }

    const bool complete = isComplete(have);
    const uint64_t finalHave = bytesHave(m, have);
    ap.downloaded = finalHave > initialHaveBytes ? (finalHave - initialHaveBytes) : 0;
    ap.left       = m.totalLength - finalHave;

    std::vector<std::string> goodbyeList(contactedTrackers.begin(), contactedTrackers.end());
    sayGoodbye(goodbyeList, m, ap, complete);

    const size_t haveCount = countHave(have);
    if (complete) {
        std::cout << "download complete\n";
    } else if (gStopRequested.load(std::memory_order_relaxed)) {
        std::cout << "stopped. " << haveCount << " of " << have.size()
                  << " pieces are saved. Run again to resume.\n";
    } else if (stalledRounds >= kMaxStalledRounds) {
        std::cout << "giving up: no new pieces in " << kMaxStalledRounds << " rounds. "
                  << haveCount << " of " << have.size() << " pieces are saved. Try again later.\n";
    } else {
        std::cout << "incomplete: " << haveCount << " of " << have.size()
                  << " pieces. Run again to continue...\n";
    }

    return complete;
}

} // namespace

// ============================================================================
// Public API
// ============================================================================

void requestStop() {
    gStopRequested.store(true, std::memory_order_relaxed);
}

bool runDownload(const MetaInfo& m, Storage& storage) {
    gStopRequested.store(false, std::memory_order_relaxed);

    std::vector<bool> have(m.pieceHashes.size(), false);
    markPiecesAlreadyOnDisk(m, storage, have);
    if (isComplete(have)) {
        std::cout << "download already complete\n";
        return true;
    }
    return downloadTorrent(m, storage, have);
}

} // namespace wirehaul