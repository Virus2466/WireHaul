#include "UdpTracker.hpp"

#include <algorithm>
#include <asio.hpp>
#include <chrono>
#include <cstring>
#include <random>
#include <stdexcept>

namespace wirehaul {
namespace {

using asio::awaitable;
using asio::use_awaitable;
using asio::ip::udp;
using SteadyClock = std::chrono::steady_clock;

// ============================================================================
// BEP-15 Protocol Constants & Binary Helpers
// ============================================================================

constexpr uint64_t kProtocolMagic   = 0x41727101980ULL;
constexpr uint32_t kActionConnect   = 0;
constexpr uint32_t kActionAnnounce  = 1;
constexpr uint32_t kActionError     = 3;
constexpr size_t   kMaxPacketBytes  = 16 * 1024;
constexpr int      kMaxTimeoutShift = 8; // caps exponential backoff multiplier at 256x

void put32(std::vector<uint8_t>& out, uint32_t v) {
    out.push_back(uint8_t(v >> 24));
    out.push_back(uint8_t(v >> 16));
    out.push_back(uint8_t(v >> 8));
    out.push_back(uint8_t(v));
}

void put64(std::vector<uint8_t>& out, uint64_t v) {
    put32(out, uint32_t(v >> 32));
    put32(out, uint32_t(v));
}

uint32_t get32(const uint8_t* p) {
    return (uint32_t(p[0]) << 24)
         | (uint32_t(p[1]) << 16)
         | (uint32_t(p[2]) << 8)
         |  uint32_t(p[3]);
}

uint64_t get64(const uint8_t* p) {
    return (uint64_t(get32(p)) << 32) | uint64_t(get32(p + 4));
}

uint32_t eventCode(AnnounceEvent e) {
    switch (e) {
    case AnnounceEvent::Completed: return 1;
    case AnnounceEvent::Started:   return 2;
    case AnnounceEvent::Stopped:   return 3;
    default:                       return 0;
    }
}

uint32_t randomU32() {
    thread_local std::mt19937 rng{ std::random_device{}() };
    return rng();
}

void throwIfTrackerError(std::span<const uint8_t> packet, uint32_t transactionId) {
    if (packet.size() >= 8 &&
        get32(packet.data()) == kActionError &&
        get32(packet.data() + 4) == transactionId) {
        std::string text(reinterpret_cast<const char*>(packet.data()) + 8, packet.size() - 8);
        throw std::runtime_error("tracker: " + text);
    }
}

// ============================================================================
// Async UDP Exchange Coroutines
// ============================================================================

// Sends one UDP request and waits for a matching reply until `timeoutMs` expires.
// Packets from other endpoints or with mismatched transaction IDs are ignored.
awaitable<std::optional<std::vector<uint8_t>>> askOnce(
    udp::socket& sock, const udp::endpoint& tracker,
    const std::vector<uint8_t>& request, int timeoutMs, uint32_t transactionId) {
    auto ex = co_await asio::this_coro::executor;
    co_await sock.async_send_to(asio::buffer(request), tracker, use_awaitable);

    asio::steady_timer timer(ex);
    timer.expires_after(std::chrono::milliseconds(timeoutMs));
    timer.async_wait([&timer, &sock](const asio::error_code& ec) {
        if (!ec && timer.expiry() <= SteadyClock::now()) {
            asio::error_code ignored;
            sock.cancel(ignored);
        }
    });

    std::vector<uint8_t> buffer(kMaxPacketBytes);
    for (;;) {
        udp::endpoint from;
        size_t n = 0;
        try {
            n = co_await sock.async_receive_from(asio::buffer(buffer), from, use_awaitable);
        } catch (const asio::system_error& e) {
            timer.cancel();
            if (e.code() == asio::error::operation_aborted) co_return std::nullopt;
            if (e.code() == asio::error::connection_reset || e.code() == asio::error::connection_refused) {
                throw std::runtime_error("udp tracker is not listening on that port");
            }
            throw;
        }

        if (from != tracker || n < 8 || get32(buffer.data() + 4) != transactionId) {
            continue;
        }
        timer.cancel();
        buffer.resize(n);
        co_return buffer;
    }
}

awaitable<AnnounceResult> udpSession(udp::endpoint tracker, const MetaInfo& m,
                                     const AnnounceParams& p, const UdpSetting& settings) {
    auto ex = co_await asio::this_coro::executor;
    udp::socket sock(ex, udp::endpoint(udp::v4(), 0));

    // Step 1: obtain a BEP-15 connection ID.
    uint64_t connectionId = 0;
    bool connected = false;
    for (int attempt = 0; attempt < settings.attempts && !connected; ++attempt) {
        uint32_t tx = randomU32();
        int timeoutMs = settings.firstTimeoutMs << std::min(attempt, kMaxTimeoutShift);
        auto reply = co_await askOnce(sock, tracker, buildUdpConnectRequest(tx), timeoutMs, tx);
        if (!reply) continue;
        connectionId = parseUdpConnectResponse(*reply, tx);
        connected = true;
    }
    if (!connected) {
        throw std::runtime_error(
            "udp tracker did not answer (tried " + std::to_string(settings.attempts) + " times)");
    }

    // Step 2: send the announce request with our connection ID.
    for (int attempt = 0; attempt < settings.attempts; ++attempt) {
        uint32_t tx = randomU32();
        auto request = buildUdpAnnounceRequest(connectionId, tx, randomU32(), m, p);
        int timeoutMs = settings.firstTimeoutMs << std::min(attempt, kMaxTimeoutShift);
        auto reply = co_await askOnce(sock, tracker, request, timeoutMs, tx);
        if (!reply) continue;
        co_return parseUdpAnnounceResponse(*reply, tx);
    }

    throw std::runtime_error(
        "udp tracker did not answer the announce (tried " + std::to_string(settings.attempts) + " times)");
}

} // namespace

// ============================================================================
// Public API
// ============================================================================

std::optional<UdpTrackerAddress> parseUdpTrackerUrl(const std::string& url) {
    constexpr std::string_view kPrefix = "udp://";
    if (url.rfind(kPrefix, 0) != 0) return std::nullopt;

    std::string rest     = url.substr(kPrefix.size());
    std::string hostPort = rest.substr(0, rest.find_first_of("/?"));
    if (hostPort.empty() || hostPort.front() == '[') return std::nullopt;

    size_t colon = hostPort.rfind(':');
    if (colon == std::string::npos || colon == 0 || colon + 1 >= hostPort.size()) {
        return std::nullopt;
    }

    UdpTrackerAddress addr{ hostPort.substr(0, colon), hostPort.substr(colon + 1) };
    if (addr.port.size() > 5 ||
        !std::all_of(addr.port.begin(), addr.port.end(), [](char c) { return c >= '0' && c <= '9'; })) {
        return std::nullopt;
    }

    int port = std::stoi(addr.port);
    if (port < 1 || port > 65535) return std::nullopt;
    return addr;
}

std::vector<uint8_t> buildUdpConnectRequest(uint32_t transactionId) {
    std::vector<uint8_t> out;
    out.reserve(16);
    put64(out, kProtocolMagic);
    put32(out, kActionConnect);
    put32(out, transactionId);
    return out;
}

uint64_t parseUdpConnectResponse(std::span<const uint8_t> packet, uint32_t transactionId) {
    throwIfTrackerError(packet, transactionId);
    if (packet.size() < 16) {
        throw std::runtime_error("udp tracker connect reply is too short");
    }
    if (get32(packet.data()) != kActionConnect || get32(packet.data() + 4) != transactionId) {
        throw std::runtime_error("udp tracker connect reply is not the answer we asked for");
    }
    return get64(packet.data() + 8);
}

std::vector<uint8_t> buildUdpAnnounceRequest(uint64_t connectionId, uint32_t transactionId,
                                             uint32_t key, const MetaInfo& m,
                                             const AnnounceParams& p) {
    std::vector<uint8_t> out;
    out.reserve(98);
    put64(out, connectionId);
    put32(out, kActionAnnounce);
    put32(out, transactionId);
    out.insert(out.end(), m.infoHash.begin(), m.infoHash.end());
    out.insert(out.end(), p.peerId.begin(),   p.peerId.end());
    put64(out, p.downloaded);
    put64(out, p.left);
    put64(out, p.uploaded);
    put32(out, eventCode(p.event));
    put32(out, 0);           // ip address: 0 = use sender's IP
    put32(out, key);
    put32(out, 0xFFFFFFFFu); // num_want: -1 = tracker default
    out.push_back(uint8_t(p.port >> 8));
    out.push_back(uint8_t(p.port));
    return out;
}

AnnounceResult parseUdpAnnounceResponse(std::span<const uint8_t> packet, uint32_t transactionId) {
    throwIfTrackerError(packet, transactionId);
    if (packet.size() < 20) {
        throw std::runtime_error("udp tracker announce reply is too short");
    }
    if (get32(packet.data()) != kActionAnnounce || get32(packet.data() + 4) != transactionId) {
        throw std::runtime_error("udp tracker announce reply is not the answer we asked for");
    }

    AnnounceResult result;
    result.interval = uint32_t(std::min<uint64_t>(get32(packet.data() + 8), 86400));

    for (size_t i = 20; i + 6 <= packet.size(); i += 6) {
        const uint8_t* b = packet.data() + i;
        uint16_t port = uint16_t((uint16_t(b[4]) << 8) | b[5]);
        if (port == 0) continue;

        std::string ip = std::to_string(b[0]) + '.' + std::to_string(b[1]) + '.'
                       + std::to_string(b[2]) + '.' + std::to_string(b[3]);
        result.peers.push_back({ std::move(ip), port });
    }
    return result;
}

AnnounceResult udpAnnounce(const std::string& url, const MetaInfo& m,
                           const AnnounceParams& p, const UdpSetting& settings) {
    auto address = parseUdpTrackerUrl(url);
    if (!address) {
        throw std::runtime_error("not a usable udp:// tracker address: " + url);
    }

    asio::io_context ctx;
    udp::resolver resolver(ctx);
    asio::error_code ec;
    auto found = resolver.resolve(udp::v4(), address->host, address->port, ec);
    if (ec || found.empty()) {
        throw std::runtime_error("cannot find the udp tracker " + address->host + ": " + ec.message());
    }

    udp::endpoint tracker = *found.begin();
    AnnounceResult result;
    std::exception_ptr error;
    asio::co_spawn(ctx, udpSession(tracker, m, p, settings),
        [&](std::exception_ptr e, AnnounceResult r) {
            error  = e;
            result = std::move(r);
        });
    ctx.run();

    if (error) std::rethrow_exception(error);
    return result;
}

} // namespace wirehaul