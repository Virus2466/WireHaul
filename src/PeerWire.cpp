#include "PeerWire.hpp"

#include <algorithm>
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstring>
#include <deque>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <vector>

namespace wirehaul {
namespace {

using asio::awaitable;
using asio::use_awaitable;
using asio::ip::tcp;
using SteadyClock = std::chrono::steady_clock;

// ============================================================================
// Configuration & BitTorrent Protocol Constants
// ============================================================================

constexpr char     kProtocol[]               = "BitTorrent protocol";
constexpr uint32_t kBlockSize                = 16 * 1024;
constexpr uint64_t kMaxPieceSize             = 64 * 1024 * 1024;

// Timeouts & intervals
constexpr int kSecondsPerPeer                = 10;
constexpr int kSecondsConnect                = 5;
constexpr int kSecondsHandshake              = 8;
constexpr int kSecondsUnchoke                = 25;
constexpr int kSecondsIdle                   = 15;
constexpr int kPeerRetryCooldownSeconds      = 60;
constexpr int kStopCheckMs                   = 100;
constexpr int kConnectPaceMs                 = 20;
constexpr int kGlobalSlotPollMs              = 50;
constexpr int kPieceWaitMs                   = 250;
constexpr int kFeederPollMs                  = 500;

// Pipeline & swarm tuning
constexpr size_t kRequestsInFlight           = 40;
constexpr size_t kMinRequestsInFlight        = 4;
constexpr size_t kMaxActivePiecesPerPeer     = 2;
constexpr size_t kMaxConcurrentConnects      = 30;
constexpr size_t kEndgamePieces              = 16;
constexpr int    kMaxHashFailures            = 3;
constexpr int    kMaxChokesPerPiece          = 5;
constexpr int    kMaxMessagesToRead          = 10;

// Wire message IDs
constexpr uint8_t kMsgChoke                  = 0;
constexpr uint8_t kMsgUnchoke                = 1;
constexpr uint8_t kMsgInterested             = 2;
constexpr uint8_t kMsgNotInterested          = 3;
constexpr uint8_t kMsgHave                   = 4;
constexpr uint8_t kMsgBitfield               = 5;
constexpr uint8_t kMsgRequest                = 6;
constexpr uint8_t kMsgPiece                  = 7;
constexpr uint8_t kMsgCancel                 = 8;
constexpr uint8_t kMsgSuggestPiece           = 13;
constexpr uint8_t kMsgHaveAll                = 14;
constexpr uint8_t kMsgHaveNone               = 15;
constexpr uint8_t kMsgRejectRequest          = 16;
constexpr uint8_t kMsgAllowedFast            = 17;
constexpr uint8_t kMsgExtended               = 20;

// ============================================================================
// Binary & Bitfield Helpers
// ============================================================================

uint32_t readU32(const uint8_t* p) {
    return (uint32_t(p[0]) << 24)
         | (uint32_t(p[1]) << 16)
         | (uint32_t(p[2]) << 8)
         |  uint32_t(p[3]);
}

void writeU32(uint8_t* p, uint32_t v) {
    p[0] = uint8_t(v >> 24);
    p[1] = uint8_t(v >> 16);
    p[2] = uint8_t(v >> 8);
    p[3] = uint8_t(v);
}

std::string peerKey(const Peer& p) {
    return p.ip + ":" + std::to_string(p.port);
}

const char* validateBitfield(const std::vector<uint8_t>& bitfield, size_t totalPieces) {
    if (bitfield.size() != (totalPieces + 7) / 8) {
        return "wrong size";
    }
    size_t usedInLastByte = totalPieces % 8;
    if (usedInLastByte != 0 && (bitfield.back() & (0xFF >> usedInLastByte))) {
        return "unused bits are set";
    }
    return nullptr;
}

void appendBlockMessage(std::vector<uint8_t>& out, uint8_t msgId,
                        uint32_t pieceIndex, uint32_t begin, uint32_t length) {
    size_t off = out.size();
    out.resize(off + 17);
    writeU32(out.data() + off, 13);
    out[off + 4] = msgId;
    writeU32(out.data() + off + 5, pieceIndex);
    writeU32(out.data() + off + 9, begin);
    writeU32(out.data() + off + 13, length);
}

// ============================================================================
// Async & Coroutine Primitives
// ============================================================================

void startWatchdogUntil(asio::steady_timer& timer, tcp::socket& sock, SteadyClock::time_point deadline) {
    timer.expires_at(deadline);
    timer.async_wait([&timer, &sock](const asio::error_code& ec) {
        if (!ec && timer.expiry() <= SteadyClock::now()) {
            asio::error_code ignored;
            sock.close(ignored);
        }
    });
}

void startWatchdog(asio::steady_timer& timer, tcp::socket& sock, int seconds) {
    startWatchdogUntil(timer, sock, SteadyClock::now() + std::chrono::seconds(seconds));
}

template <typename T>
T runSync(awaitable<T> coro) {
    asio::io_context ctx;
    T result{};
    std::exception_ptr error;

    asio::co_spawn(ctx, std::move(coro),
        [&](std::exception_ptr e, T value) {
            error = e;
            result = std::move(value);
        });
    ctx.run();

    if (error) std::rethrow_exception(error);
    return result;
}

template <typename Fn>
auto runOnPool(asio::thread_pool& pool, Fn fn) -> awaitable<std::invoke_result_t<Fn>> {
    using Result = std::invoke_result_t<Fn>;
    auto callerEx = co_await asio::this_coro::executor;

    co_await asio::post(pool, use_awaitable);
    if constexpr (std::is_void_v<Result>) {
        std::exception_ptr ep;
        try { fn(); } catch (...) { ep = std::current_exception(); }
        co_await asio::post(callerEx, use_awaitable);
        if (ep) std::rethrow_exception(ep);
    } else {
        std::optional<Result> res;
        std::exception_ptr ep;
        try { res.emplace(fn()); } catch (...) { ep = std::current_exception(); }
        co_await asio::post(callerEx, use_awaitable);
        if (ep) std::rethrow_exception(ep);
        co_return std::move(*res);
    }
}

// ============================================================================
// Wire I/O & Peer Session State
// ============================================================================

awaitable<void> readMessageInto(tcp::socket& sock, Message& msg) {
    uint8_t lenBuf[4];
    co_await asio::async_read(sock, asio::buffer(lenBuf), use_awaitable);
    uint32_t len = readU32(lenBuf);

    msg.keepAlive = false;
    msg.id = 0;

    if (len == 0) {
        msg.keepAlive = true;
        msg.payload.clear();
        co_return;
    }
    if (len > MaxMessageSize) {
        throw std::runtime_error("peer sent a message with wrong size.");
    }

    msg.payload.resize(len - 1);
    if (len == 1) {
        co_await asio::async_read(sock, asio::buffer(&msg.id, 1), use_awaitable);
    } else {
        std::array<asio::mutable_buffer, 2> bufs = {
            asio::buffer(&msg.id, 1),
            asio::buffer(msg.payload)
        };
        co_await asio::async_read(sock, bufs, use_awaitable);
    }
}

awaitable<Message> readMessage(tcp::socket& sock) {
    Message msg;
    co_await readMessageInto(sock, msg);
    co_return msg;
}

awaitable<void> sendMessage(tcp::socket& sock, uint8_t id, std::span<const uint8_t> payload = {}) {
    std::vector<uint8_t> out(5 + payload.size());
    writeU32(out.data(), uint32_t(1 + payload.size()));
    out[4] = id;
    std::copy(payload.begin(), payload.end(), out.begin() + 5);
    co_await asio::async_write(sock, asio::buffer(out), use_awaitable);
}

awaitable<PeerId> connectAndHandshake(tcp::socket& sock, const Peer& peer,
                                      const MetaInfo& m, const PeerId& myId,
                                      asio::steady_timer* watchdog = nullptr) {
    auto addr = asio::ip::make_address(peer.ip);
    co_await sock.async_connect(tcp::endpoint(addr, peer.port), use_awaitable);

    asio::error_code ignored;
    sock.set_option(tcp::no_delay(true), ignored);
    if (watchdog) {
        startWatchdog(*watchdog, sock, kSecondsHandshake);
    }

    HandShake hello = buildHandShake(m.infoHash, myId);
    co_await asio::async_write(sock, asio::buffer(hello), use_awaitable);

    HandShake reply{};
    co_await asio::async_read(sock, asio::buffer(reply.data(), 1), use_awaitable);
    if (reply[0] != 19) {
        throw std::runtime_error("peer is not speaking the BitTorrent protocol");
    }
    co_await asio::async_read(sock, asio::buffer(reply.data() + 1, HandshakeSize - 1), use_awaitable);

    auto remoteId = parseHandshake(reply, m.infoHash);
    if (!remoteId) {
        throw std::runtime_error("peer hello is for a different torrent");
    }
    co_return *remoteId;
}

struct PeerState {
    bool choked      = true;
    bool sawBitfield = false;
    std::vector<uint8_t> bitfield;

    bool hasPiece(size_t index) const {
        return index / 8 < bitfield.size()
            && (bitfield[index / 8] & (0x80 >> (index % 8))) != 0;
    }

    void applyMessage(const Message& msg, size_t totalPieces) {
        const size_t bitfieldBytes = (totalPieces + 7) / 8;

        switch (msg.id) {
        case kMsgChoke:
            choked = true;
            break;

        case kMsgUnchoke:
            choked = false;
            break;

        case kMsgBitfield:
            if (const char* why = validateBitfield(msg.payload, totalPieces)) {
                throw std::runtime_error(std::string("peer sent a bad bitfield: ") + why);
            }
            bitfield = msg.payload;
            sawBitfield = true;
            break;

        case kMsgHave:
            if (msg.payload.size() == 4) {
                uint32_t index = readU32(msg.payload.data());
                if (index >= totalPieces) {
                    throw std::runtime_error("peer sent a bad 'have' message");
                }
                if (bitfield.size() != bitfieldBytes) {
                    bitfield.assign(bitfieldBytes, 0);
                }
                bitfield[index / 8] |= uint8_t(0x80 >> (index % 8));
            }
            break;

        case kMsgHaveAll:
            if (msg.payload.empty()) {
                bitfield.assign(bitfieldBytes, 0xFF);
                size_t usedInLastByte = totalPieces % 8;
                if (usedInLastByte != 0 && !bitfield.empty()) {
                    bitfield.back() &= uint8_t(0xFF << (8 - usedInLastByte));
                }
                sawBitfield = true;
            }
            break;

        case kMsgHaveNone:
            if (msg.payload.empty()) {
                bitfield.assign(bitfieldBytes, 0);
                sawBitfield = true;
            }
            break;

        default:
            break;
        }
    }
};

template <typename KeepWaitingFn>
awaitable<void> waitForUnchoke(tcp::socket& sock, asio::steady_timer& watchdog,
                               PeerState& st, size_t totalPieces,
                               int timeoutSeconds, KeepWaitingFn&& keepWaiting) {
    auto deadline = SteadyClock::now() + std::chrono::seconds(timeoutSeconds);
    Message msg;
    while (st.choked) {
        if (st.sawBitfield && !keepWaiting()) {
            co_return;
        }
        startWatchdogUntil(watchdog, sock, deadline);
        co_await readMessageInto(sock, msg);
        if (!msg.keepAlive) {
            st.applyMessage(msg, totalPieces);
        }
    }
    startWatchdog(watchdog, sock, kSecondsIdle);
}

awaitable<void> waitForUnchoke(tcp::socket& sock, asio::steady_timer& watchdog,
                               PeerState& st, size_t totalPieces) {
    co_await waitForUnchoke(sock, watchdog, st, totalPieces, kSecondsUnchoke, [] { return true; });
}

template <typename KeepWaitingFn>
awaitable<void> openSession(tcp::socket& sock, asio::steady_timer& watchdog, const Peer& peer,
                            const MetaInfo& m, const PeerId& myId, PeerState& st,
                            std::string& stage, size_t* activeConnects, KeepWaitingFn&& keepWaiting) {
    stage = "connecting";
    startWatchdog(watchdog, sock, kSecondsConnect);
    {
        struct ConnectSlot {
            size_t* count;
            explicit ConnectSlot(size_t* c) : count(c) { if (count) ++(*count); }
            ~ConnectSlot() { if (count) --(*count); }
        } slot(activeConnects);

        co_await connectAndHandshake(sock, peer, m, myId, &watchdog);
    }

    stage = "waiting for the peer to unchoke us";
    startWatchdog(watchdog, sock, kSecondsUnchoke);
    co_await sendMessage(sock, kMsgInterested);
    co_await waitForUnchoke(sock, watchdog, st, m.pieceHashes.size(), kSecondsUnchoke, keepWaiting);
}

// ============================================================================
// Piece & Block Pipeline Buffer
// ============================================================================

struct PieceBuffer {
    uint32_t index     = 0;
    uint64_t pieceSize = 0;
    size_t   numBlocks = 0;
    size_t   scan      = 0;
    size_t   inFlight  = 0;
    size_t   received  = 0;
    int      attempts  = 0;
    std::vector<uint8_t> data;
    std::vector<bool>    have;
    std::vector<bool>    requested;

    PieceBuffer() = default;
    PieceBuffer(const MetaInfo& m, uint32_t idx) : index(idx) {
        uint64_t start = uint64_t(idx) * m.pieceLength;
        pieceSize = std::min<uint64_t>(m.pieceLength, m.totalLength - start);
        if (pieceSize > kMaxPieceSize) {
            throw std::runtime_error("piece is too big");
        }
        numBlocks = size_t((pieceSize + kBlockSize - 1) / kBlockSize);
        data.resize(pieceSize);
        have.assign(numBlocks, false);
        requested.assign(numBlocks, false);
    }

    bool   isComplete()        const { return received == numBlocks; }
    size_t unrequestedBlocks() const { return numBlocks - received - inFlight; }

    void resetRequests() {
        std::fill(requested.begin(), requested.end(), false);
        inFlight = 0;
        scan = 0;
    }

    void resetAll() {
        std::fill(have.begin(), have.end(), false);
        received = 0;
        resetRequests();
    }

    void appendRequests(std::vector<uint8_t>& reqBatch, size_t& totalInFlight, size_t maxInFlight) {
        if (inFlight == 0 && scan >= numBlocks && received < numBlocks) {
            scan = 0;
        }
        while (totalInFlight < maxInFlight && scan < numBlocks) {
            if (have[scan] || requested[scan]) {
                ++scan;
                continue;
            }
            uint32_t reqBegin  = uint32_t(scan * kBlockSize);
            uint32_t reqLength = uint32_t(std::min<uint64_t>(kBlockSize, pieceSize - reqBegin));
            appendBlockMessage(reqBatch, kMsgRequest, index, reqBegin, reqLength);
            requested[scan] = true;
            ++inFlight;
            ++totalInFlight;
            ++scan;
        }
    }

    void appendCancels(std::vector<uint8_t>& cancelBatch) const {
        for (size_t b = 0; b < numBlocks; ++b) {
            if (!requested[b] || have[b]) continue;
            uint32_t begin  = uint32_t(b * kBlockSize);
            uint32_t length = uint32_t(std::min<uint64_t>(kBlockSize, pieceSize - begin));
            appendBlockMessage(cancelBatch, kMsgCancel, index, begin, length);
        }
    }

    void handleReject(uint32_t begin, size_t& totalInFlight, bool choked, size_t& peerMaxInFlight) {
        if (begin % kBlockSize != 0) return;
        size_t block = begin / kBlockSize;
        if (block >= numBlocks || !requested[block]) return;

        requested[block] = false;
        if (inFlight > 0) --inFlight;
        if (totalInFlight > 0) --totalInFlight;
        scan = std::min(scan, block);

        if (!choked && peerMaxInFlight > kMinRequestsInFlight) {
            size_t reduced = totalInFlight > 0 ? totalInFlight : peerMaxInFlight / 2;
            peerMaxInFlight = std::max(kMinRequestsInFlight, reduced);
        }
    }

    void acceptBlock(uint32_t begin, std::span<const uint8_t> blockData, size_t& totalInFlight) {
        if (begin % kBlockSize != 0) return;
        size_t block = begin / kBlockSize;
        if (block >= numBlocks || have[block]) return;

        if (blockData.size() != std::min<uint64_t>(kBlockSize, pieceSize - begin)) {
            throw std::runtime_error("block has the wrong size");
        }

        std::memcpy(data.data() + begin, blockData.data(), blockData.size());
        have[block] = true;
        ++received;
        if (requested[block]) {
            requested[block] = false;
            if (inFlight > 0) --inFlight;
            if (totalInFlight > 0) --totalInFlight;
        }
    }
};

// ============================================================================
// Swarm State, Rarest-First Availability & RAII Guards
// ============================================================================

struct Swarm {
    const MetaInfo&      m;
    const PeerId&        myId;
    Storage&             storage;
    std::vector<bool>&   have;
    const ProgressFn&    progress;
    const PeerReportFn&  report;
    const StopFn&        shouldStop;
    const ActivePeersFn& onActivePeers;
    PeerFeeder*          feeder        = nullptr;
    ConnectionLimiter*   globalLimiter = nullptr;

    std::deque<Peer>                                         waiting;
    std::unordered_map<std::string, SteadyClock::time_point> peerLastTried;
    std::unordered_map<std::string, bool>                    peerInFlight;
    std::vector<uint8_t>                                     inProgress;
    std::vector<uint8_t>                                     saved;
    std::vector<uint32_t>                                    availability;
    std::mutex                                               storageMutex;
    asio::thread_pool                                        diskPool;
    std::set<tcp::socket*>                                   activeSockets;
    std::set<asio::steady_timer*>                            activeTimers;

    size_t haveCount      = 0;
    size_t downloaded     = 0;
    size_t workersLeft    = 0;
    size_t connecting     = 0;
    size_t connectedPeers = 0;

    Swarm(const MetaInfo& meta, const PeerId& id, Storage& store, std::vector<bool>& haveList,
          const ProgressFn& onProgress, const PeerReportFn& onReport, const StopFn& stopFn,
          const ActivePeersFn& activeCb, PeerFeeder* peerFeeder, ConnectionLimiter* limiter,
          unsigned poolThreads)
        : m(meta), myId(id), storage(store), have(haveList),
          progress(onProgress), report(onReport), shouldStop(stopFn),
          onActivePeers(activeCb), feeder(peerFeeder), globalLimiter(limiter),
          diskPool(poolThreads) {}

    bool wantsStop() const { return shouldStop && shouldStop(); }
    bool complete()  const { return haveCount == have.size(); }

    void enqueuePeers(const std::vector<Peer>& peers) {
        const auto now = SteadyClock::now();
        for (const auto& p : peers) {
            const std::string key = peerKey(p);
            if (peerInFlight[key]) continue;
            auto it = peerLastTried.find(key);
            if (it != peerLastTried.end() &&
                now - it->second < std::chrono::seconds(kPeerRetryCooldownSeconds)) {
                continue;
            }
            peerLastTried[key] = now;
            peerInFlight[key]  = true;
            waiting.push_back(p);
        }
    }

    void drainFeeder() {
        if (!feeder) return;
        auto fresh = feeder->drain();
        if (!fresh.empty()) {
            enqueuePeers(fresh);
        }
    }

    void notifyActivePeers() const {
        if (onActivePeers) onActivePeers(connectedPeers);
    }

    void cancelAllActive() {
        for (auto* sock : std::vector<tcp::socket*>(activeSockets.begin(), activeSockets.end())) {
            asio::error_code ignored;
            sock->close(ignored);
        }
        for (auto* timer : std::vector<asio::steady_timer*>(activeTimers.begin(), activeTimers.end())) {
            timer->cancel();
        }
    }
};

class AvailabilityTracker {
public:
    explicit AvailabilityTracker(Swarm& sw) : sw_(sw), counted_(sw.availability.size(), 0) {}

    ~AvailabilityTracker() {
        for (size_t i = 0; i < counted_.size(); ++i) {
            if (counted_[i] && sw_.availability[i] > 0) {
                --sw_.availability[i];
            }
        }
    }

    AvailabilityTracker(const AvailabilityTracker&) = delete;
    AvailabilityTracker& operator=(const AvailabilityTracker&) = delete;

    void sync(const PeerState& st) {
        const size_t total = counted_.size();
        for (size_t i = 0; i < total; ++i) {
            const bool has = st.hasPiece(i);
            if (has && !counted_[i]) {
                counted_[i] = 1;
                ++sw_.availability[i];
            } else if (!has && counted_[i]) {
                counted_[i] = 0;
                if (sw_.availability[i] > 0) --sw_.availability[i];
            }
        }
    }

private:
    Swarm&               sw_;
    std::vector<uint8_t> counted_;
};

struct PieceClaim {
    Swarm&   sw;
    uint32_t piece;
    PieceClaim(Swarm& s, uint32_t p) : sw(s), piece(p) { ++sw.inProgress[piece]; }
    ~PieceClaim() { --sw.inProgress[piece]; }
    PieceClaim(const PieceClaim&) = delete;
    PieceClaim& operator=(const PieceClaim&) = delete;
};

struct ActivePiece {
    PieceBuffer                 buf;
    std::unique_ptr<PieceClaim> claim;
};

struct ScopedTimerGuard {
    Swarm&              sw;
    asio::steady_timer* timer;
    ScopedTimerGuard(Swarm& s, asio::steady_timer* t) : sw(s), timer(t) {
        sw.activeTimers.insert(timer);
    }
    ~ScopedTimerGuard() {
        timer->cancel();
        sw.activeTimers.erase(timer);
    }
    ScopedTimerGuard(const ScopedTimerGuard&) = delete;
    ScopedTimerGuard& operator=(const ScopedTimerGuard&) = delete;
};

struct ScopedSocketGuards {
    Swarm&              sw;
    tcp::socket*        sock;
    asio::steady_timer* watchdog;
    ScopedSocketGuards(Swarm& s, tcp::socket* sk, asio::steady_timer* wd)
        : sw(s), sock(sk), watchdog(wd) {
        sw.activeSockets.insert(sock);
        sw.activeTimers.insert(watchdog);
    }
    ~ScopedSocketGuards() {
        watchdog->cancel();
        sw.activeTimers.erase(watchdog);
        sw.activeSockets.erase(sock);
    }
    ScopedSocketGuards(const ScopedSocketGuards&) = delete;
    ScopedSocketGuards& operator=(const ScopedSocketGuards&) = delete;
};

struct ConnectedPeerGuard {
    Swarm& sw;
    explicit ConnectedPeerGuard(Swarm& s) : sw(s) {
        ++sw.connectedPeers;
        sw.notifyActivePeers();
    }
    ~ConnectedPeerGuard() {
        if (sw.connectedPeers > 0) --sw.connectedPeers;
        sw.notifyActivePeers();
    }
    ConnectedPeerGuard(const ConnectedPeerGuard&) = delete;
    ConnectedPeerGuard& operator=(const ConnectedPeerGuard&) = delete;
};

struct GlobalSlotGuard {
    ConnectionLimiter* limiter = nullptr;
    explicit GlobalSlotGuard(ConnectionLimiter* l) : limiter(l) {}
    ~GlobalSlotGuard() { if (limiter) limiter->release(); }
    GlobalSlotGuard(const GlobalSlotGuard&) = delete;
    GlobalSlotGuard& operator=(const GlobalSlotGuard&) = delete;
};

bool peerHasAnyMissing(const Swarm& sw, const PeerState& st) {
    const size_t total = sw.have.size();
    for (size_t i = 0; i < total; ++i) {
        if (!sw.have[i] && st.hasPiece(i)) return true;
    }
    return false;
}

template <typename IsActiveFn>
std::optional<uint32_t> pickNextPiece(const Swarm& sw, const PeerState& st, size_t cursor,
                                      bool allowInProgress, IsActiveFn&& isActive) {
    const size_t total   = sw.have.size();
    const bool   endgame = (total - sw.haveCount) <= kEndgamePieces || allowInProgress;

    std::optional<uint32_t> best;
    uint32_t bestRarity = std::numeric_limits<uint32_t>::max();
    for (size_t k = 0; k < total; ++k) {
        size_t i = (cursor + k) % total;
        if (sw.have[i] || isActive(uint32_t(i)) || !st.hasPiece(i) || sw.inProgress[i] != 0) {
            continue;
        }
        const uint32_t rarity = sw.availability[i];
        if (rarity < bestRarity) {
            bestRarity = rarity;
            best = uint32_t(i);
            if (bestRarity <= 1) break;
        }
    }
    if (best || !endgame) return best;

    uint8_t bestClaims = 255;
    bestRarity = std::numeric_limits<uint32_t>::max();
    for (size_t k = 0; k < total; ++k) {
        size_t i = (cursor + k) % total;
        if (sw.have[i] || isActive(uint32_t(i)) || !st.hasPiece(i)) continue;
        const uint8_t  claims = sw.inProgress[i];
        const uint32_t rarity = sw.availability[i];
        if (claims < bestClaims || (claims == bestClaims && rarity < bestRarity)) {
            bestClaims = claims;
            bestRarity = rarity;
            best = uint32_t(i);
        }
    }
    return best;
}

// ============================================================================
// Swarm Peer Session Helpers
// ============================================================================

awaitable<bool> acquireGlobalSlot(Swarm& sw) {
    if (!sw.globalLimiter) co_return true;
    auto ex = co_await asio::this_coro::executor;
    while (!sw.complete() && !sw.wantsStop()) {
        if (sw.globalLimiter->tryAcquire()) co_return true;
        asio::steady_timer waitTimer(ex);
        ScopedTimerGuard guard(sw, &waitTimer);
        waitTimer.expires_after(std::chrono::milliseconds(kGlobalSlotPollMs));
        asio::error_code ignored;
        co_await waitTimer.async_wait(asio::redirect_error(use_awaitable, ignored));
    }
    co_return false;
}

awaitable<void> paceConnectSlot(Swarm& sw) {
    auto ex = co_await asio::this_coro::executor;
    while (sw.connecting >= kMaxConcurrentConnects && !sw.complete() && !sw.wantsStop()) {
        asio::steady_timer pace(ex);
        ScopedTimerGuard guard(sw, &pace);
        pace.expires_after(std::chrono::milliseconds(kConnectPaceMs));
        asio::error_code ignored;
        co_await pace.async_wait(asio::redirect_error(use_awaitable, ignored));
    }
}

awaitable<void> pruneCompletedPieces(Swarm& sw, tcp::socket& sock,
                                     std::deque<ActivePiece>& active,
                                     std::vector<uint8_t>& cancelBatch) {
    cancelBatch.clear();
    for (auto it = active.begin(); it != active.end();) {
        if (sw.have[it->buf.index]) {
            it->buf.appendCancels(cancelBatch);
            it = active.erase(it);
        } else {
            ++it;
        }
    }
    if (!cancelBatch.empty()) {
        co_await asio::async_write(sock, asio::buffer(cancelBatch), use_awaitable);
    }
}

awaitable<bool> verifyAndSavePiece(Swarm& sw, tcp::socket& sock, asio::steady_timer& watchdog,
                                   uint32_t idx, std::shared_ptr<std::vector<uint8_t>> sharedPiece,
                                   std::string& stage) {
    stage = "checking the SHA-1 hash of piece " + std::to_string(idx);
    watchdog.cancel();

    bool hashOk = co_await runOnPool(sw.diskPool, [&sw, sharedPiece, idx]() -> bool {
        if (sha1(std::span<const uint8_t>(*sharedPiece)) != sw.m.pieceHashes[idx]) {
            return false;
        }
        std::lock_guard<std::mutex> lock(sw.storageMutex);
        if (!sw.saved[idx]) {
            sw.storage.writePiece(idx, *sharedPiece);
            sw.saved[idx] = 1;
        }
        return true;
    });

    startWatchdog(watchdog, sock, kSecondsIdle);
    co_return hashOk;
}

awaitable<void> peerSession(Swarm& sw, Peer peer) {
    const std::string key = peerKey(peer);
    struct PeerFlightGuard {
        Swarm& sw;
        const std::string& key;
        ~PeerFlightGuard() {
            sw.peerInFlight[key] = false;
            sw.peerLastTried[key] = SteadyClock::now();
        }
    } flightGuard{ sw, key };

    if (!(co_await acquireGlobalSlot(sw))) co_return;
    GlobalSlotGuard globalGuard(sw.globalLimiter);

    co_await paceConnectSlot(sw);
    if (sw.complete() || sw.wantsStop()) co_return;

    auto ex = co_await asio::this_coro::executor;
    tcp::socket sock(ex);
    asio::steady_timer watchdog(ex);
    ScopedSocketGuards socketGuards(sw, &sock, &watchdog);
    AvailabilityTracker availTracker(sw);

    PeerState state;
    std::string stage = "connecting";
    PeerReport result;
    result.peer = peer;
    const size_t total = sw.have.size();

    try {
        co_await openSession(sock, watchdog, peer, sw.m, sw.myId, state, stage, &sw.connecting,
            [&] { return peerHasAnyMissing(sw, state); });
        availTracker.sync(state);
        ConnectedPeerGuard connectedGuard(sw);

        std::deque<ActivePiece> active;
        auto totalInFlight = [&] {
            size_t n = 0;
            for (const auto& ap : active) n += ap.buf.inFlight;
            return n;
        };
        auto unrequestedInActive = [&] {
            size_t n = 0;
            for (const auto& ap : active) n += ap.buf.unrequestedBlocks();
            return n;
        };
        auto hasActive = [&](uint32_t idx) {
            return std::any_of(active.begin(), active.end(),
                [idx](const ActivePiece& ap) { return ap.buf.index == idx; });
        };

        size_t cursor          = 0;
        int    waitTurns       = 0;
        int    noBitfieldMsgs  = 0;
        bool   allowInProgress = false;
        size_t peerMaxInFlight = kRequestsInFlight;
        size_t rejects         = 0;
        int    chokes          = 0;

        Message msg;
        msg.payload.reserve(kBlockSize + 16);
        std::vector<uint8_t> reqBatch;
        std::vector<uint8_t> cancelBatch;

        while (!sw.complete() && !sw.wantsStop()) {
            co_await pruneCompletedPieces(sw, sock, active, cancelBatch);

            if (active.empty()) {
                auto next = pickNextPiece(sw, state, cursor, allowInProgress, hasActive);
                if (!next) {
                    if (!state.sawBitfield) {
                        if (++noBitfieldMsgs > kMaxMessagesToRead * 2) break;
                        stage = "waiting for the peer's bitfield";
                        startWatchdog(watchdog, sock, kSecondsHandshake);
                        co_await readMessageInto(sock, msg);
                        if (!msg.keepAlive) {
                            state.applyMessage(msg, total);
                            availTracker.sync(state);
                        }
                        continue;
                    }
                    if (!peerHasAnyMissing(sw, state)) break;

                    if (++waitTurns >= 4) {
                        allowInProgress = true;
                        continue;
                    }
                    asio::steady_timer waitTimer(ex);
                    ScopedTimerGuard waitGuard(sw, &waitTimer);
                    waitTimer.expires_after(std::chrono::milliseconds(kPieceWaitMs));
                    asio::error_code ignored;
                    co_await waitTimer.async_wait(asio::redirect_error(use_awaitable, ignored));
                    continue;
                }

                waitTurns = 0;
                allowInProgress = false;
                active.push_back({ PieceBuffer(sw.m, *next), std::make_unique<PieceClaim>(sw, *next) });
                cursor = *next + 1;
            }

            while (active.size() < kMaxActivePiecesPerPeer &&
                   totalInFlight() + unrequestedInActive() < peerMaxInFlight) {
                auto next = pickNextPiece(sw, state, cursor, allowInProgress, hasActive);
                if (!next) break;
                active.push_back({ PieceBuffer(sw.m, *next), std::make_unique<PieceClaim>(sw, *next) });
                cursor = *next + 1;
            }

            if (state.choked) {
                co_await waitForUnchoke(sock, watchdog, state, total);
                availTracker.sync(state);
                for (auto& ap : active) ap.buf.resetRequests();
            }

            const auto& front = active.front().buf;
            stage = "downloading piece " + std::to_string(front.index) + " ("
                  + std::to_string(front.received) + " of " + std::to_string(front.numBlocks)
                  + " blocks received)";

            size_t inFlight = totalInFlight();
            reqBatch.clear();
            for (auto& ap : active) {
                ap.buf.appendRequests(reqBatch, inFlight, peerMaxInFlight);
            }
            if (!reqBatch.empty()) {
                co_await asio::async_write(sock, asio::buffer(reqBatch), use_awaitable);
            }

            co_await readMessageInto(sock, msg);
            startWatchdog(watchdog, sock, kSecondsIdle);
            if (msg.keepAlive) continue;

            if (msg.id == kMsgRejectRequest && msg.payload.size() == 12) {
                uint32_t idx   = readU32(msg.payload.data());
                uint32_t begin = readU32(msg.payload.data() + 4);
                size_t maxRejects = 20;
                for (auto& ap : active) {
                    if (ap.buf.index == idx) {
                        ap.buf.handleReject(begin, inFlight, state.choked, peerMaxInFlight);
                        maxRejects = ap.buf.numBlocks * 2 + 20;
                        break;
                    }
                }
                if (++rejects > maxRejects) {
                    throw std::runtime_error("peer rejected requests");
                }
                continue;
            }

            if (msg.id != kMsgPiece) {
                state.applyMessage(msg, total);
                availTracker.sync(state);
                if (state.choked) {
                    if (++chokes > kMaxChokesPerPiece) {
                        throw std::runtime_error("peer keeps choking us");
                    }
                    co_await waitForUnchoke(sock, watchdog, state, total);
                    availTracker.sync(state);
                    for (auto& ap : active) ap.buf.resetRequests();
                }
                continue;
            }

            if (msg.payload.size() < 8) {
                throw std::runtime_error("bad piece message");
            }
            uint32_t idx   = readU32(msg.payload.data());
            uint32_t begin = readU32(msg.payload.data() + 4);

            auto it = std::find_if(active.begin(), active.end(),
                [idx](const ActivePiece& ap) { return ap.buf.index == idx; });
            if (it == active.end()) continue;

            it->buf.acceptBlock(begin,
                std::span<const uint8_t>(msg.payload.data() + 8, msg.payload.size() - 8), inFlight);

            if (it->buf.isComplete()) {
                if (sw.have[idx]) {
                    active.erase(it);
                    continue;
                }

                auto sharedPiece = std::make_shared<std::vector<uint8_t>>(std::move(it->buf.data));
                bool hashOk = co_await verifyAndSavePiece(sw, sock, watchdog, idx, sharedPiece, stage);

                if (hashOk) {
                    if (!sw.have[idx]) {
                        sw.have[idx] = true;
                        ++sw.haveCount;
                        ++sw.downloaded;
                        ++result.pieces;
                        if (sw.progress) sw.progress(idx, sw.haveCount, total);
                    }
                    active.erase(it);
                    chokes = 0;
                    rejects = 0;
                } else {
                    if (++it->buf.attempts >= kMaxHashFailures) {
                        throw std::runtime_error("peer keeps sending bad data");
                    }
                    it->buf.data = std::move(*sharedPiece);
                    it->buf.resetAll();
                }
            }
        }

        if (result.pieces == 0 && !sw.complete() && !sw.wantsStop()) {
            throw std::runtime_error(
                "peer has nothing we need (it has "
                + std::to_string(countPieces(state.bitfield, total)) + " of "
                + std::to_string(total) + " pieces)");
        }
    } catch (const std::exception& e) {
        if ((!sw.complete() && !sw.wantsStop()) || result.pieces == 0) {
            result.error = std::string(e.what()) + " [while " + stage + "]";
        }
    }

    if (sw.report) {
        try { sw.report(result); } catch (...) {}
    }
}

awaitable<void> worker(Swarm& sw) {
    auto ex = co_await asio::this_coro::executor;
    while (!sw.complete() && !sw.wantsStop()) {
        sw.drainFeeder();
        if (!sw.waiting.empty()) {
            Peer peer = sw.waiting.front();
            sw.waiting.pop_front();
            co_await peerSession(sw, peer);
            continue;
        }
        if (!sw.feeder || sw.feeder->isClosed()) {
            break;
        }
        asio::steady_timer pollTimer(ex);
        ScopedTimerGuard guard(sw, &pollTimer);
        pollTimer.expires_after(std::chrono::milliseconds(kFeederPollMs));
        asio::error_code ignored;
        co_await pollTimer.async_wait(asio::redirect_error(use_awaitable, ignored));
    }
    --sw.workersLeft;
}

awaitable<void> stopWatcher(Swarm& sw, asio::io_context& ctx) {
    auto ex = co_await asio::this_coro::executor;
    asio::steady_timer timer(ex);
    int  completeTicks   = 0;
    bool cancelled       = false;
    int  postCancelTicks = 0;

    while (sw.workersLeft > 0) {
        if (!cancelled && (sw.wantsStop() || (sw.complete() && ++completeTicks >= 2))) {
            cancelled = true;
            sw.cancelAllActive();
        }
        if (cancelled && ++postCancelTicks >= 5) {
            ctx.stop();
            co_return;
        }
        timer.expires_after(std::chrono::milliseconds(kStopCheckMs));
        co_await timer.async_wait(use_awaitable);
    }
}

// ============================================================================
// Single-Peer Helpers (used by runPeerSession / downloadPiece)
// ============================================================================

awaitable<PeerSessionResult> talkToPeer(const Peer& peer, const MetaInfo& m, const PeerId& myId) {
    auto ex = co_await asio::this_coro::executor;
    tcp::socket sock(ex);
    asio::steady_timer watchdog(ex);
    startWatchdog(watchdog, sock, kSecondsPerPeer);

    PeerSessionResult result;
    result.remotePeerId = co_await connectAndHandshake(sock, peer, m, myId);

    for (int i = 0; i < kMaxMessagesToRead; ++i) {
        Message msg = co_await readMessage(sock);
        if (msg.keepAlive) continue;

        result.messageIds.push_back(msg.id);
        if (msg.id == kMsgBitfield) {
            if (const char* why = validateBitfield(msg.payload, m.pieceHashes.size())) {
                throw std::runtime_error(std::string("peer sent a bad bitfield: ") + why);
            }
            result.bitfield = std::move(msg.payload);
            break;
        }
    }

    watchdog.cancel();
    co_return result;
}

awaitable<std::vector<uint8_t>> fetchPieceBlocks(tcp::socket& sock, asio::steady_timer& watchdog,
                                                 PeerState& st, const MetaInfo& m,
                                                 uint32_t pieceIndex, std::string& stage) {
    PieceBuffer pb(m, pieceIndex);
    co_await waitForUnchoke(sock, watchdog, st, m.pieceHashes.size());

    size_t totalInFlight   = 0;
    size_t peerMaxInFlight = kRequestsInFlight;
    size_t rejects         = 0;
    int    chokes          = 0;

    Message msg;
    msg.payload.reserve(kBlockSize + 16);
    std::vector<uint8_t> reqBatch;

    while (!pb.isComplete()) {
        stage = "downloading piece " + std::to_string(pieceIndex) + " ("
              + std::to_string(pb.received) + " of " + std::to_string(pb.numBlocks)
              + " blocks received)";

        reqBatch.clear();
        pb.appendRequests(reqBatch, totalInFlight, peerMaxInFlight);
        if (!reqBatch.empty()) {
            co_await asio::async_write(sock, asio::buffer(reqBatch), use_awaitable);
        }

        co_await readMessageInto(sock, msg);
        startWatchdog(watchdog, sock, kSecondsIdle);
        if (msg.keepAlive) continue;

        if (msg.id == kMsgRejectRequest && msg.payload.size() == 12) {
            uint32_t idx   = readU32(msg.payload.data());
            uint32_t begin = readU32(msg.payload.data() + 4);
            if (idx == pieceIndex) {
                pb.handleReject(begin, totalInFlight, st.choked, peerMaxInFlight);
            }
            if (++rejects > pb.numBlocks * 2 + 20) {
                throw std::runtime_error("peer rejected requests");
            }
            continue;
        }

        if (msg.id != kMsgPiece) {
            st.applyMessage(msg, m.pieceHashes.size());
            if (st.choked) {
                if (++chokes > kMaxChokesPerPiece) {
                    throw std::runtime_error("peer keeps choking us");
                }
                co_await waitForUnchoke(sock, watchdog, st, m.pieceHashes.size());
                pb.resetRequests();
                totalInFlight = 0;
            }
            continue;
        }

        if (msg.payload.size() < 8) {
            throw std::runtime_error("bad piece message");
        }
        uint32_t idx   = readU32(msg.payload.data());
        uint32_t begin = readU32(msg.payload.data() + 4);
        if (idx != pieceIndex) continue;

        pb.acceptBlock(begin,
            std::span<const uint8_t>(msg.payload.data() + 8, msg.payload.size() - 8), totalInFlight);
    }

    co_return std::move(pb.data);
}

awaitable<std::vector<uint8_t>> fetchPiece(const Peer& peer, const MetaInfo& m,
                                           const PeerId& myId, uint32_t pieceIndex) {
    if (pieceIndex >= m.pieceHashes.size()) {
        throw std::runtime_error("no such piece");
    }

    auto ex = co_await asio::this_coro::executor;
    tcp::socket sock(ex);
    asio::steady_timer watchdog(ex);
    std::string stage = "connecting";

    try {
        PeerState state;
        co_await openSession(sock, watchdog, peer, m, myId, state, stage, nullptr, [] { return true; });
        if (state.sawBitfield && !state.hasPiece(pieceIndex)) {
            throw std::runtime_error("peer does not have this piece");
        }

        auto piece = co_await fetchPieceBlocks(sock, watchdog, state, m, pieceIndex, stage);
        stage = "checking the SHA-1 hash of piece " + std::to_string(pieceIndex);
        if (sha1(std::span<const uint8_t>(piece)) != m.pieceHashes[pieceIndex]) {
            throw std::runtime_error("piece failed the SHA-1 check");
        }

        watchdog.cancel();
        co_return piece;
    } catch (const std::exception& e) {
        watchdog.cancel();
        throw std::runtime_error(std::string(e.what()) + " [while " + stage + "]");
    }
}

} // namespace

// ============================================================================
// Public API
// ============================================================================

HandShake buildHandShake(const Sha1Digest& infoHash, const PeerId& myId) {
    HandShake h{};
    h[0] = 19;
    std::memcpy(h.data() + 1,  kProtocol,       19);
    std::memcpy(h.data() + 28, infoHash.data(), 20);
    std::memcpy(h.data() + 48, myId.data(),     20);
    return h;
}

std::optional<PeerId> parseHandshake(const HandShake& hello, const Sha1Digest& expectedInfoHash) {
    if (hello[0] != 19) return std::nullopt;
    if (std::memcmp(hello.data() + 1,  kProtocol,               19) != 0) return std::nullopt;
    if (std::memcmp(hello.data() + 28, expectedInfoHash.data(), 20) != 0) return std::nullopt;

    PeerId id;
    std::memcpy(id.data(), hello.data() + 48, 20);
    return id;
}

const char* messageName(uint8_t id) {
    switch (id) {
    case kMsgChoke:         return "choke";
    case kMsgUnchoke:       return "unchoke";
    case kMsgInterested:    return "interested";
    case kMsgNotInterested: return "not interested";
    case kMsgHave:          return "have";
    case kMsgBitfield:      return "bitfield";
    case kMsgRequest:       return "request";
    case kMsgPiece:         return "piece";
    case kMsgCancel:        return "cancel";
    case kMsgSuggestPiece:  return "suggest piece";
    case kMsgHaveAll:       return "have all";
    case kMsgHaveNone:      return "have none";
    case kMsgRejectRequest: return "reject request";
    case kMsgAllowedFast:   return "allowed fast";
    case kMsgExtended:      return "extended";
    default:                return "unknown";
    }
}

size_t countPieces(const std::vector<uint8_t>& bitfield, size_t totalPieces) {
    size_t count = 0;
    for (size_t i = 0; i < totalPieces && i / 8 < bitfield.size(); ++i) {
        if (bitfield[i / 8] & (0x80 >> (i % 8))) ++count;
    }
    return count;
}

PeerSessionResult runPeerSession(const Peer& peer, const MetaInfo& m, const PeerId& myId) {
    return runSync(talkToPeer(peer, m, myId));
}

std::vector<uint8_t> downloadPiece(const Peer& peer, const MetaInfo& m, const PeerId& myId, uint32_t pieceIndex) {
    return runSync(fetchPiece(peer, m, myId, pieceIndex));
}

size_t downloadFromPeers(const std::vector<Peer>& peers, const MetaInfo& m, const PeerId& myId,
                         Storage& storage, std::vector<bool>& have, const ProgressFn& progress,
                         const PeerReportFn& report, const StopFn& shouldStop, size_t maxConnections,
                         PeerFeeder* feeder, const ActivePeersFn& onActivePeers,
                         ConnectionLimiter* globalLimiter) {
    if (have.size() != m.pieceHashes.size()) {
        throw std::runtime_error("'have' list has the wrong size");
    }

    const unsigned poolThreads = std::clamp(std::thread::hardware_concurrency(), 2u, 4u);
    Swarm sw(m, myId, storage, have, progress, report, shouldStop,
             onActivePeers, feeder, globalLimiter, poolThreads);

    sw.inProgress.assign(have.size(), 0);
    sw.availability.assign(have.size(), 0);
    sw.saved.resize(have.size());
    for (size_t i = 0; i < have.size(); ++i) {
        sw.saved[i] = have[i] ? 1 : 0;
    }
    sw.haveCount = size_t(std::count(have.begin(), have.end(), true));
    if (sw.complete()) return 0;

    sw.enqueuePeers(peers);
    sw.drainFeeder();

    const size_t maxWorkers = std::max<size_t>(maxConnections, 1);
    const size_t workers    = feeder ? maxWorkers : std::min(maxWorkers, sw.waiting.size());
    if (workers == 0) return 0;

    Storage::OpenGuard openGuard(storage);
    asio::io_context ctx;
    sw.workersLeft = workers;
    for (size_t i = 0; i < workers; ++i) {
        asio::co_spawn(ctx, worker(sw), asio::detached);
    }
    asio::co_spawn(ctx, stopWatcher(sw, ctx), asio::detached);

    ctx.run();
    sw.diskPool.join();
    return sw.downloaded;
}

size_t downloadFromPeer(const Peer& peer, const MetaInfo& m, const PeerId& myId, Storage& storage,
                        std::vector<bool>& have, const ProgressFn& progress) {
    PeerReport last;
    downloadFromPeers(
        { peer }, m, myId, storage, have, progress,
        [&](const PeerReport& r) { last = r; },
        nullptr, 1);
    if (!last.error.empty()) {
        throw std::runtime_error(last.error);
    }
    return last.pieces;
}

} // namespace wirehaul