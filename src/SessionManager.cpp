#include "SessionManager.hpp"

#include <algorithm>
#include <fstream>
#include <iterator>
#include <stdexcept>

namespace wirehaul {
namespace {

std::string readWholeFile(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot open torrent file: " + path.string());
    }
    return std::string((std::istreambuf_iterator<char>(in)), {});
}

} // namespace

// ============================================================================
// Construction & Teardown
// ============================================================================

SessionManager::SessionManager(SessionManagerConfig config)
    : config_(config), limiter_(config.maxTotalConnections) {
    if (config_.enableSeeding) {
        seeder_ = std::make_unique<Seeder>(config_.listenPort, &limiter_);
        seeder_->start(); // non-fatal if port is already bound; downloads still proceed
    }
}

SessionManager::~SessionManager() {
    stopAll();
    waitAll();
    if (seeder_) {
        seeder_->stop();
    }
}

// ============================================================================
// Torrent Lifecycle
// ============================================================================

size_t SessionManager::addTorrent(const std::filesystem::path& torrentFile,
                                  const std::filesystem::path& downloadDir) {
    const std::string bytes = readWholeFile(torrentFile);
    return addTorrent(parseMetainfo(bytes), downloadDir);
}

size_t SessionManager::addTorrent(MetaInfo meta, const std::filesystem::path& downloadDir) {
    const std::string hashHex = toHex(meta.infoHash);

    auto storage = std::make_unique<Storage>(meta, downloadDir);
    const size_t perTorrentCap = std::min(config_.maxConnectionsPerItem, config_.maxTotalConnections);
    auto session = std::make_unique<TorrentSession>(
        std::move(meta), *storage, perTorrentCap, &limiter_,
        config_.listenPort, seeder_.get(), config_.seedAfterComplete);

    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& e : entries_) {
        if (e->infoHashHex == hashHex) {
            throw std::runtime_error("torrent already added: " + hashHex);
        }
    }

    auto entry         = std::make_unique<Entry>();
    entry->id          = nextId_++;
    entry->infoHashHex = hashHex;
    entry->storage     = std::move(storage);
    entry->session     = std::move(session);

    const size_t id = entry->id;
    entry->session->start();
    entries_.push_back(std::move(entry));
    return id;
}

void SessionManager::pauseTorrent(size_t id) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& e : entries_) {
        if (e->id == id) {
            e->session->requestStop();
            return;
        }
    }
}

void SessionManager::resumeTorrent(size_t id) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& e : entries_) {
        if (e->id == id) {
            e->session->start();
            return;
        }
    }
}

void SessionManager::removeTorrent(size_t id) {
    std::unique_ptr<Entry> removed;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = std::find_if(entries_.begin(), entries_.end(),
            [id](const std::unique_ptr<Entry>& e) { return e->id == id; });
        if (it == entries_.end()) return;
        removed = std::move(*it);
        entries_.erase(it);
    }
    if (removed && removed->session) {
        removed->session->requestStop();
        removed->session->wait();
    }
}

void SessionManager::stopAll() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& e : entries_) {
        e->session->requestStop();
    }
}

void SessionManager::waitAll() {
    std::vector<TorrentSession*> sessions;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        sessions.reserve(entries_.size());
        for (auto& e : entries_) {
            sessions.push_back(e->session.get());
        }
    }
    for (auto* s : sessions) {
        s->wait();
    }
}

// ============================================================================
// Inspection & Snapshots
// ============================================================================

bool SessionManager::anyRunning() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::any_of(entries_.begin(), entries_.end(),
        [](const std::unique_ptr<Entry>& e) { return e->session->isRunning(); });
}

bool SessionManager::allCompleted() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (entries_.empty()) return false;
    return std::all_of(entries_.begin(), entries_.end(),
        [](const std::unique_ptr<Entry>& e) {
            const auto st = e->session->snapshot().state;
            return st == TorrentState::Completed || st == TorrentState::Seeding;
        });
}

size_t SessionManager::torrentCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return entries_.size();
}

std::vector<ManagedTorrentSnapshot> SessionManager::snapshots() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<ManagedTorrentSnapshot> out;
    out.reserve(entries_.size());
    for (const auto& e : entries_) {
        out.push_back({ e->id, e->infoHashHex, e->session->snapshot() });
    }
    return out;
}

std::vector<std::string> SessionManager::takeAllLogs() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::string> out;
    for (auto& e : entries_) {
        const std::string prefix = "[" + e->session->meta().name + "] ";
        for (auto& line : e->session->takeNewLogs()) {
            out.push_back(prefix + std::move(line));
        }
    }
    return out;
}

} // namespace wirehaul