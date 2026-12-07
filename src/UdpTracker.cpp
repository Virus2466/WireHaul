#include<algorithm>
#include<asio.hpp>
#include<chrono>
#include<cstring>
#include<random>
#include<stdexcept>

#include "UdpTracker.hpp"

namespace wirehaul {

	namespace {
		using asio::awaitable;
		using asio::use_awaitable;
		using asio::ip::udp;

		constexpr uint64_t kProtocolMagic = 0x41727101980ULL;
		constexpr uint32_t kActionConnect = 0, kActionAnnounce = 1, kActionError = 3;
		constexpr size_t kMaxPacket = 16 * 1024;

		void put32(std::vector<uint8_t>& v, uint32_t x){
			for (int shift = 24; shift >= 0; shift -= 8)
			{
				v.push_back(uint8_t(x >> shift));
			}
		}

		void put64(std::vector<uint8_t>& v, uint64_t x){
			for (int shift = 56; shift >= 0; shift -= 8)
			{
				v.push_back(uint8_t(x >> shift));
			}
		}

		uint32_t get32(const uint8_t* p){
			return uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 | uint32_t(p[3]);
		}

		uint64_t get64(const uint8_t* p){
			return uint64_t(get32(p)) << 32 | uint64_t(get32(p + 4));
		}

		uint32_t eventCode(AnnounceEvent e) {
			switch (e) {
				case AnnounceEvent::Completed: return 1;
				case AnnounceEvent::Started: return 2;
				case AnnounceEvent::Stopped: return 3;
				default: return 0;
			}
		}

		uint32_t randomNumber() {
			static std::random_device rd;
			return rd();
		}

		void throwIfError(std::span<const uint8_t> packet, uint32_t transactionId) {
			if (packet.size() >= 8 && get32(packet.data()) == kActionError && get32(packet.data() + 4) == transactionId) {
				std::string text(reinterpret_cast<const char*>(packet.data()) + 8, packet.size() - 8);
				throw std::runtime_error("tracker: " + text);

			}
		}

		// this sends one packet and waits for an answer to it. Gives back nothing if no answer comes in time.
		// Packets from somewhere else, or for a different question, are ignored
		awaitable<std::optional<std::vector<uint8_t>>> askOnce(udp::socket& sock, const udp::endpoint& tracker, const std::vector<uint8_t>& request, int timeoutMs, uint32_t transactionId) {

			auto ex = co_await asio::this_coro::executor;
			co_await sock.async_send_to(asio::buffer(request), tracker, use_awaitable);

			asio::steady_timer timer(ex);
			timer.expires_after(std::chrono::milliseconds(timeoutMs));
			timer.async_wait([&sock](const asio::error_code& ec) {
				if (!ec) { asio::error_code ignored; sock.cancel(ignored); }
			});

			std::vector<uint8_t> buffer(kMaxPacket);
			for (;;) {
				udp::endpoint from;
				size_t n = 0;
				try {
					n = co_await sock.async_receive_from(asio::buffer(buffer), from, use_awaitable);
				}
				catch (const asio::system_error& e) {
					if (e.code() == asio::error::operation_aborted) co_return std::nullopt;
					if (e.code() == asio::error::connection_reset || e.code() == asio::error::connection_refused) {
						throw std::runtime_error("udp tracker is not listening on that port");
					}
					throw;
				}

				if (from != tracker || n < 8 || get32(buffer.data() + 4) != transactionId) continue;
				timer.cancel();
				buffer.resize(n);
				co_return buffer;
			}
		}

		awaitable<AnnounceResult> udpSession(udp::endpoint tracker, const MetaInfo& m, const AnnounceParams& p, UdpSetting settings) {

			auto ex = co_await asio::this_coro::executor;
			udp::socket sock(ex, udp::endpoint(udp::v4(), 0));

			// firstly : get connection id 
			uint64_t connectionId = 0;
			bool connected = false;
			for (int attempt = 0; attempt < settings.attempts && !connected; ++attempt) {
				uint32_t tx = randomNumber();
				auto reply = co_await askOnce(sock, tracker, buildUdpConnectRequest(tx), settings.firstTimeoutMs << attempt, tx);
				if (!reply) continue;
				connectionId = parseUdpConnectResponse(*reply, tx);
				connected = true;
			}

			if (!connected) throw std::runtime_error("udp tracker did not answer (tried " + std::to_string(settings.attempts) + " times)");

			for (int attempt = 0; attempt < settings.attempts; ++attempt) {
				uint32_t tx = randomNumber();
				auto request = buildUdpAnnounceRequest(connectionId, tx, randomNumber(), m, p);
				auto reply = co_await askOnce(sock, tracker, request, settings.firstTimeoutMs << attempt, tx);
				if (!reply) continue;
				co_return parseUdpAnnounceResponse(*reply, tx);
			}
			throw std::runtime_error("udp tracker did not answer the announce (tried " + std::to_string(settings.attempts));

		}

	} // inner namespace


	std::optional<UdpTrackerAddress> parseUdpTrackerUrl(const std::string& url) {
		const std::string prefix = "udp://";
		if (url.rfind(prefix, 0) != 0) return std::nullopt;

		std::string rest = url.substr(prefix.size());
		std::string hostPort = rest.substr(0, rest.find_first_of("/?"));
		if (hostPort.empty() || hostPort.front() == '[') { return std::nullopt; }

		size_t colon = hostPort.rfind(':');
		if (colon == std::string::npos || colon == 0 || colon + 1 >= hostPort.size()) return std::nullopt;

		UdpTrackerAddress a{ hostPort.substr(0, colon), hostPort.substr(colon + 1) };
		if (a.port.size() > 5 || !std::all_of(a.port.begin(), a.port.end(), [](char c) { return c >= '0' && c <= '9'; })) return std::nullopt;
		int port = std::stoi(a.port);
		if (port < 1 || port > 65535) return std::nullopt;
		return a;


	}

	std::vector<uint8_t> buildUdpConnectRequest(uint32_t transactionId) {
		std::vector<uint8_t> out;
		put64(out, kProtocolMagic);
		put32(out, kActionConnect);
		put32(out, transactionId);
		return out;
	}

	uint64_t parseUdpConnectResponse(std::span<const uint8_t> packet, uint32_t transactionId) {
		throwIfError(packet, transactionId);
		if (packet.size() < 16) throw std::runtime_error("udp tracker connect reply is too short");
		if (get32(packet.data()) != kActionConnect || get32(packet.data() + 4) != transactionId) {
			throw std::runtime_error("udp tracker connect replyt is not the answer we asked for");
		}
		return get64(packet.data() + 8);


	}

	std::vector<uint8_t> buildUdpAnnounceRequest(uint64_t connectionId, uint32_t transactionId, uint32_t key, const MetaInfo& m, const AnnounceParams& p)
	{
		std::vector<uint8_t> out;
		put64(out, connectionId);
		put32(out, kActionAnnounce);
		put32(out, transactionId);
		out.insert(out.end(), m.infoHash.begin(), m.infoHash.end());     // which torrent
		out.insert(out.end(), p.peerId.begin(), p.peerId.end());         // who we are
		put64(out, p.downloaded);
		put64(out, p.left);
		put64(out, p.uploaded);
		put32(out, eventCode(p.event));
		put32(out, 0);                                                   // ip address: 0 = "use the one you see"
		put32(out, key);
		put32(out, 0xFFFFFFFFu);                                         // how many peers we want: -1 = the tracker's default
		out.push_back(uint8_t(p.port >> 8));
		out.push_back(uint8_t(p.port));
		return out;
	}

	AnnounceResult parseUdpAnnounceResponse(std::span<const uint8_t> packet, uint32_t transactionId) {
		throwIfError(packet, transactionId);
		if (packet.size() < 20) throw std::runtime_error("udp tracker announce reply is too short");
		if (get32(packet.data()) != kActionAnnounce || get32(packet.data() + 4) != transactionId)
			throw std::runtime_error("udp tracker announce reply is not the answer we asked for");

		AnnounceResult r;
		r.interval = uint32_t(std::min<uint64_t>(get32(packet.data() + 8), 86400));
		for (size_t i = 20; i + 6 <= packet.size(); i += 6) {            // each peer: 4 bytes ip + 2 bytes port
			const uint8_t* b = packet.data() + i;
			r.peers.push_back({ std::to_string(b[0]) + '.' + std::to_string(b[1]) + '.' + std::to_string(b[2]) + '.' + std::to_string(b[3]),
								uint16_t(b[4] << 8 | b[5]) });
		}
		return r;


	}

	AnnounceResult udpAnnounce(const std::string& url, const MetaInfo& m, const AnnounceParams& p, const UdpSetting& settings)
	{
		auto address = parseUdpTrackerUrl(url);
		if (!address) throw std::runtime_error("not a usable udp:// tracker address: " + url);

		asio::io_context ctx;
		udp::resolver resolver(ctx);
		asio::error_code ec;
		auto found = resolver.resolve(udp::v4(), address->host, address->port, ec);   // IPv4 only
		if (ec || found.empty()) throw std::runtime_error("cannot find the udp tracker " + address->host + (ec ? ": " + ec.message() : ""));
		udp::endpoint tracker = *found.begin();

		AnnounceResult result;
		std::exception_ptr error;
		asio::co_spawn(ctx, udpSession(tracker, m, p, settings),
			[&](std::exception_ptr e, AnnounceResult r) { error = e; result = std::move(r); });
		ctx.run();

		if (error) std::rethrow_exception(error);
		return result;

	}


} // namespace wirehaul