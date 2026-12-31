#include "Seeder.hpp"

#include <algorithm>
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstring>
#include <deque>
#include <exception>
#include <random>
#include <stdexcept>

namespace wirehaul {
namespace {

using asio::awaitable;
using asio::use_awaitable;
using asio::ip::tcp;
using SteadyClock = std::chrono::steady_clock;

// ============================================================================
// Configuration & Wire Constants
// ============================================================================

constexpr char     kProtocol[]            = "BitTorrent protocol";
constexpr uint32_t kMaxBlockRequestBytes  = 32 * 1024; // accept standard 16 KiB up to 32 KiB
constexpr int      kHandshakeTimeoutSec   = 8;
constexpr int      kIdleTimeoutSec        = 120;       // standard 2-minute keep-alive window
constexpr int      kChokeIntervalSec      = 10;        // regular choking tick
constexpr int      kOptimisticEveryTicks  = 3;         // 30s optimistic unchoke rotation
constexpr size_t   kMaxUploadSlots        = 4;         // 3 regular + 1 optimistic
constexpr size_t   kMaxInboundPeers       = 64;
constexpr size_t   kMaxPendingUploads     = 64;

constexpr uint8_t  kMsgChoke              = 0;
constexpr uint8_t  kMsgUnchoke            = 1;
constexpr uint8_t  kMsgInterested         = 2;
constexpr uint8_t  kMsgNotInterested      = 3;
constexpr uint8_t  kMsgRequest            = 6;
constexpr uint8_t  kMsgPiece              = 7;
constexpr uint8_t  kMsgCancel             = 8;
constexpr uint8_t  kMsgBitfield           = 5;

// ============================================================================
// Binary & Async Helpers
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

std::vector<uint8_t> makeSimpleMessage(uint8_t id) {
    std::vector<uint8_t> out(5);
    writeU32(out.data(), 1);
    out[4] = id;
    return out;
}

std::vector<uint8_t> makeBitfieldMessage(const std::vector<uint8_t>& bitfield) {
    std::vector<uint8_t> out(5 + bitfield.size());
    writeU32(out.data(), uint32_t(1 + bitfield.size()));
    out[4] = kMsgBitfield;
    std::copy(bitfield.begin(), bitfield.end(), out.begin() + 5);
    return out;
}

void armWatchdog(asio::steady_timer& timer, tcp::socket& sock, int seconds) {
    timer.expires_after(std::chrono::seconds(seconds));
    timer.async_wait([&timer, &sock](const asio::error_code& ec) {
        if (!ec && timer.expiry() <= SteadyClock::now()) {
            asio::error_code ignored;
            sock.close(ignored);
        }
    });
}

template <typename Fn>
auto runOnDiskPool(asio::thread_pool& pool, Fn fn) -> awaitable<std::invoke_result_t<Fn>> {
    auto callerEx = co_await asio::this_coro::executor;
    co_await asio::post(pool, use_awaitable);

    std::optional<std::invoke_result_t<Fn>> res;
    std::exception_ptr ep;
    try { res.emplace(fn()); } catch (...) { ep = std::current_exception(); }

    co_await asio::post(callerEx, use_awaitable);
    if (ep) std::rethrow_exception(ep);
    co_return std::move(*res);
}

awaitable<void> readFrame(tcp::socket& sock, Message& msg) {
    uint8_t lenBuf[4];
    co_await asio::async_read(sock, asio::buffer(lenBuf), use_awaitable);
    const uint32_t len = readU32(lenBuf);

    msg.keepAlive = false;
    msg.id = 0;
    if (len == 0) {
        msg.keepAlive = true;
        msg.payload.clear();
        co_return;
    }
    if (len > MaxMessageSize) {
        throw std::runtime_error("oversized inbound peer frame");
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

} // namespace

// ============================================================================
// Inbound Peer Session & Seeder Internals
// ============================================================================

struct InboundPeer : std::enable_shared_from_this<InboundPeer> {
    tcp::socket                 sock;
    asio::steady_timer          watchdog;
    std::shared_ptr<SeedTarget> target;
    bool                        peerInterested  = false;
    bool                        amChoking       = true;
    uint64_t                    bytesSentWindow = 0;
    SteadyClock::time_point     connectedAt     = SteadyClock::now();

    std::deque<std::vector<uint8_t>> writeQueue;
    bool                             writing    = false;

    explicit InboundPeer(tcp::socket s)
        : sock(std::move(s)), watchdog(sock.get_executor()) {}

    void enqueueWrite(std::vector<uint8_t> frame) {
        if (writeQueue.size() >= kMaxPendingUploads) return;
        writeQueue.push_back(std::move(frame));
        if (!writing) {
            startWrite();
        }
    }

    void startWrite() {
        if (writeQueue.empty()) {
            writing = false;
            return;
        }
        writing = true;
        auto self = shared_from_this();
        asio::async_write(sock, asio::buffer(writeQueue.front()),
            [self](const asio::error_code& ec, size_t) {
                if (ec) {
                    self->writeQueue.clear();
                    self->writing = false;
                    asio::error_code ignored;
                    self->sock.close(ignored);
                    return;
                }
                self->writeQueue.pop_front();
                self->startWrite();
            });
    }

    void setChoked(bool choke) {
        if (amChoking == choke) return;
        amChoking = choke;
        enqueueWrite(makeSimpleMessage(choke ? kMsgChoke : kMsgUnchoke));
    }

    void close() {
        watchdog.cancel();
        asio::error_code ignored;
        sock.close(ignored);
    }
};

struct Seeder::Impl {
    asio::io_context                        ctx;
    asio::thread_pool                       diskPool{ 2 };
    std::optional<tcp::acceptor>            acceptor;
    std::vector<std::shared_ptr<InboundPeer>> peers;
    std::weak_ptr<InboundPeer>              optimisticPeer;

    void removePeer(const std::shared_ptr<InboundPeer>& peer) {
        peers.erase(std::remove(peers.begin(), peers.end(), peer), peers.end());
    }
};

// ============================================================================
// Seeder Public API & Coroutine Loops
// ============================================================================

Seeder::Seeder(uint16_t listenPort, ConnectionLimiter* globalLimiter)
    : requestedPort_(listenPort),
      globalLimiter_(globalLimiter),
      impl_(std::make_unique<Impl>()) {}

Seeder::~Seeder() {
    stop();
}

std::string Seeder::lastError() const {
    std::lock_guard<std::mutex> lock(errorMutex_);
    return lastError_;
}

void Seeder::registerTorrent(std::shared_ptr<SeedTarget> target) {
    if (!target) return;
    std::lock_guard<std::mutex> lock(targetsMutex_);
    targets_[toHex(target->infoHash)] = std::move(target);
}

void Seeder::unregisterTorrent(const Sha1Digest& infoHash) {
    std::shared_ptr<SeedTarget> removed;
    {
        std::lock_guard<std::mutex> lock(targetsMutex_);
        auto it = targets_.find(toHex(infoHash));
        if (it == targets_.end()) return;
        removed = std::move(it->second);
        targets_.erase(it);
    }

    // Detach Storage under lock so any in-flight diskPool read finishes cleanly before Storage dies.
    if (removed) {
        std::lock_guard<std::mutex> lock(removed->storageMutex);
        removed->storage = nullptr;
    }

    if (running_.load(std::memory_order_relaxed) && impl_) {
        asio::post(impl_->ctx, [this, removed] {
            for (auto& p : impl_->peers) {
                if (p->target == removed) {
                    p->close();
                }
            }
        });
    }
}

bool Seeder::start() {
    if (running_.load(std::memory_order_relaxed)) return true;

    try {
        impl_->ctx.restart();
        tcp::acceptor acc(impl_->ctx);
        acc.open(tcp::v4());
        acc.set_option(tcp::acceptor::reuse_address(true));
        acc.bind(tcp::endpoint(tcp::v4(), requestedPort_));
        acc.listen();
        actualPort_.store(acc.local_endpoint().port(), std::memory_order_relaxed);
        impl_->acceptor.emplace(std::move(acc));
    } catch (const std::exception& e) {
        std::lock_guard<std::mutex> lock(errorMutex_);
        lastError_ = e.what();
        return false;
    }

    running_.store(true, std::memory_order_relaxed);

    // Coroutine 1: accept incoming peer connections.
    auto acceptLoop = [this]() -> awaitable<void> {
        while (running_.load(std::memory_order_relaxed)) {
            asio::error_code ec;
            tcp::socket sock = co_await impl_->acceptor->async_accept(
                asio::redirect_error(use_awaitable, ec));
            if (ec) break;

            if (impl_->peers.size() >= kMaxInboundPeers) {
                sock.close(ec);
                continue;
            }
            if (globalLimiter_ && !globalLimiter_->tryAcquire()) {
                sock.close(ec);
                continue;
            }

            auto peer = std::make_shared<InboundPeer>(std::move(sock));
            asio::co_spawn(impl_->ctx, [this, peer]() -> awaitable<void> {
                struct SlotGuard {
                    ConnectionLimiter* limiter;
                    ~SlotGuard() { if (limiter) limiter->release(); }
                } slotGuard{ globalLimiter_ };

                struct PeerListGuard {
                    Seeder::Impl* impl;
                    std::shared_ptr<InboundPeer> peer;
                    std::shared_ptr<SeedTarget>  target;
                    ~PeerListGuard() {
                        peer->close();
                        impl->removePeer(peer);
                        if (target && target->uploadPeers) {
                            target->uploadPeers->fetch_sub(1, std::memory_order_relaxed);
                        }
                    }
                } listGuard{ impl_.get(), peer, nullptr };

                try {
                    asio::error_code ignored;
                    peer->sock.set_option(tcp::no_delay(true), ignored);
                    armWatchdog(peer->watchdog, peer->sock, kHandshakeTimeoutSec);

                    // Read incoming 68-byte BitTorrent handshake.
                    HandShake incoming{};
                    co_await asio::async_read(peer->sock, asio::buffer(incoming), use_awaitable);
                    if (incoming[0] != 19 || std::memcmp(incoming.data() + 1, kProtocol, 19) != 0) {
                        co_return;
                    }

                    Sha1Digest reqHash{};
                    std::memcpy(reqHash.data(), incoming.data() + 28, 20);

                    std::shared_ptr<SeedTarget> target;
                    {
                        std::lock_guard<std::mutex> lock(targetsMutex_);
                        auto it = targets_.find(toHex(reqHash));
                        if (it != targets_.end()) target = it->second;
                    }
                    if (!target) co_return;

                    peer->target     = target;
                    listGuard.target = target;
                    impl_->peers.push_back(peer);
                    if (target->uploadPeers) {
                        target->uploadPeers->fetch_add(1, std::memory_order_relaxed);
                    }

                    // Send our handshake + current bitfield.
                    HandShake reply = buildHandShake(target->infoHash, target->myId);
                    co_await asio::async_write(peer->sock, asio::buffer(reply), use_awaitable);
                    peer->enqueueWrite(makeBitfieldMessage(target->have->buildBitfield()));

                    Message msg;
                    msg.payload.reserve(64);

                    while (running_.load(std::memory_order_relaxed)) {
                        armWatchdog(peer->watchdog, peer->sock, kIdleTimeoutSec);
                        co_await readFrame(peer->sock, msg);
                        if (msg.keepAlive) continue;

                        if (msg.id == kMsgInterested) {
                            peer->peerInterested = true;
                            // Unchoke immediately if we have free upload slots.
                            size_t unchokedCount = 0;
                            for (const auto& p : impl_->peers) {
                                if (!p->amChoking) ++unchokedCount;
                            }
                            if (unchokedCount < kMaxUploadSlots) {
                                peer->setChoked(false);
                            }
                        } else if (msg.id == kMsgNotInterested) {
                            peer->peerInterested = false;
                            peer->setChoked(true);
                        } else if (msg.id == kMsgRequest && msg.payload.size() == 12) {
                            if (peer->amChoking) continue;

                            const uint32_t idx    = readU32(msg.payload.data());
                            const uint32_t begin  = readU32(msg.payload.data() + 4);
                            const uint32_t length = readU32(msg.payload.data() + 8);

                            if (length == 0 || length > kMaxBlockRequestBytes ||
                                idx >= target->pieceCount || !target->have->has(idx)) {
                                continue;
                            }
                            const uint64_t pieceStart = uint64_t(idx) * target->pieceLength;
                            const uint64_t pSize = std::min(target->pieceLength, target->totalLength - pieceStart);
                            if (uint64_t(begin) + uint64_t(length) > pSize) {
                                continue;
                            }

                            // Read only the requested 16 KiB block off-thread on diskPool.
                            auto frame = co_await runOnDiskPool(impl_->diskPool,
                                [target, idx, begin, length]() -> std::vector<uint8_t> {
                                    std::vector<uint8_t> block;
                                    {
                                        std::lock_guard<std::mutex> lock(target->storageMutex);
                                        if (!target->storage) return {};
                                        target->storage->readBlockInto(idx, begin, length, block);
                                    }
                                    std::vector<uint8_t> out(13 + block.size());
                                    writeU32(out.data(), uint32_t(9 + block.size()));
                                    out[4] = kMsgPiece;
                                    writeU32(out.data() + 5, idx);
                                    writeU32(out.data() + 9, begin);
                                    std::memcpy(out.data() + 13, block.data(), block.size());
                                    return out;
                                });

                            if (frame.empty()) break; // torrent was unregistered
                            peer->enqueueWrite(std::move(frame));
                            peer->bytesSentWindow += length;
                            if (target->uploadBytes) {
                                target->uploadBytes->fetch_add(length, std::memory_order_relaxed);
                            }
                        } else if (msg.id == kMsgCancel) {
                            // Blocks are small (16 KiB) and served immediately; ignore cleanly.
                        }
                    }
                } catch (...) {
                    // Clean disconnect handled by SlotGuard and PeerListGuard.
                }
            }, asio::detached);
        }
    };

    // Coroutine 2: 10s choking loop with 30s optimistic unchoke rotation.
    auto chokeLoop = [this]() -> awaitable<void> {
        asio::steady_timer timer(impl_->ctx);
        std::mt19937 rng{ std::random_device{}() };
        int tick = 0;

        while (running_.load(std::memory_order_relaxed)) {
            timer.expires_after(std::chrono::seconds(kChokeIntervalSec));
            asio::error_code ec;
            co_await timer.async_wait(asio::redirect_error(use_awaitable, ec));
            if (ec || !running_.load(std::memory_order_relaxed)) break;

            ++tick;
            std::vector<std::shared_ptr<InboundPeer>> interested;
            for (const auto& p : impl_->peers) {
                if (p->peerInterested) interested.push_back(p);
            }

            // Pick a new optimistic unchoke peer every 30s (3 ticks).
            std::shared_ptr<InboundPeer> opt = impl_->optimisticPeer.lock();
            if (tick % kOptimisticEveryTicks == 0 || !opt || !opt->peerInterested) {
                std::vector<std::shared_ptr<InboundPeer>> chokedInterested;
                for (const auto& p : interested) {
                    if (p->amChoking) chokedInterested.push_back(p);
                }
                if (!chokedInterested.empty()) {
                    std::uniform_int_distribution<size_t> dist(0, chokedInterested.size() - 1);
                    opt = chokedInterested[dist(rng)];
                    impl_->optimisticPeer = opt;
                } else {
                    opt.reset();
                }
            }

            // Rank remaining interested peers by activity (anti-starvation via connection order).
            std::sort(interested.begin(), interested.end(),
                [](const auto& a, const auto& b) {
                    if (a->bytesSentWindow != b->bytesSentWindow) {
                        return a->bytesSentWindow > b->bytesSentWindow;
                    }
                    return a->connectedAt < b->connectedAt;
                });

            std::vector<std::shared_ptr<InboundPeer>> chosen;
            const size_t regularSlots = opt ? (kMaxUploadSlots - 1) : kMaxUploadSlots;
            for (const auto& p : interested) {
                if (p == opt) continue;
                if (chosen.size() < regularSlots) chosen.push_back(p);
            }
            if (opt) chosen.push_back(opt);

            for (const auto& p : impl_->peers) {
                const bool shouldUnchoke =
                    std::find(chosen.begin(), chosen.end(), p) != chosen.end();
                p->setChoked(!shouldUnchoke);
                p->bytesSentWindow = 0;
            }
        }
    };

    asio::co_spawn(impl_->ctx, acceptLoop(), asio::detached);
    asio::co_spawn(impl_->ctx, chokeLoop(),  asio::detached);

    thread_ = std::thread([this] {
        impl_->ctx.run();
        impl_->diskPool.join();
    });
    return true;
}

void Seeder::stop() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) return;

    if (impl_) {
        asio::post(impl_->ctx, [this] {
            if (impl_->acceptor && impl_->acceptor->is_open()) {
                asio::error_code ignored;
                impl_->acceptor->close(ignored);
            }
            for (auto& p : std::vector<std::shared_ptr<InboundPeer>>(impl_->peers)) {
                p->close();
            }
            impl_->ctx.stop();
        });
    }
    if (thread_.joinable()) {
        thread_.join();
    }
}

} // namespace wirehaul