#include <algorithm>
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstring>
#include <exception>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>
#include <deque>
#include <set>

#include "PeerWire.hpp"

namespace wirehaul {
	namespace {

		using asio::awaitable;
		using asio::use_awaitable;
		using asio::ip::tcp;

		constexpr char kProtocol[] = "BitTorrent protocol";
		constexpr int kSecondsPerPeer = 10;
		constexpr int kSecondsIdle = 30;
		constexpr int kMaxHashFailures = 3;
		constexpr int kMaxChokesPerPiece = 5;
		constexpr int kMaxMessagesToRead = 10;
		constexpr uint32_t kBlockSize = 16 * 1024;
		constexpr size_t kRequestsInFlight = 40;
		constexpr uint64_t kMaxPieceSize = 64 * 1024 * 1024;
		const size_t kEndgamePieces = 8;
		constexpr int kStopCheckMilliseconds = 100;

		// Message IDs
		constexpr uint8_t kChoke = 0;
		constexpr uint8_t kUnchoke = 1;
		constexpr uint8_t kInterested = 2;
		constexpr uint8_t kHave = 4;
		constexpr uint8_t kBitfield = 5;
		constexpr uint8_t kRequest = 6;
		constexpr uint8_t kPiece = 7;

		uint32_t readU32(const uint8_t* p) {
			return (uint32_t(p[0]) << 24)
				| (uint32_t(p[1]) << 16)
				| (uint32_t(p[2]) << 8)
				| uint32_t(p[3]);
		}

		const char* bitfieldProblem(const std::vector<uint8_t>& bitfield, size_t totalPieces) {
			if (bitfield.size() != (totalPieces + 7) / 8) return "wrong size";
			size_t usedInLastByte = totalPieces % 8;                      // 0 means the last byte is full
			if (usedInLastByte != 0 && (bitfield.back() & (0xFF >> usedInLastByte))) return "unused bits are set";
			return nullptr;
		}


		void writeU32(uint8_t* p, uint32_t v) {
			p[0] = uint8_t(v >> 24);
			p[1] = uint8_t(v >> 16);
			p[2] = uint8_t(v >> 8);
			p[3] = uint8_t(v);
		}

		// Closes the socket if the peer goes silent, aborting any pending async_read/write.
		// Note: declare `watchdog` after `sock` so `watchdog` cancels before `sock` is destroyed.
		void startWatchdog(asio::steady_timer& timer, tcp::socket& sock, int seconds) {
			timer.expires_after(std::chrono::seconds(seconds));
			timer.async_wait([&sock](const asio::error_code& ec) {
				if (!ec) {
					asio::error_code ignored;
					sock.close(ignored);
				}
				});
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

		awaitable<Message> readMessage(tcp::socket& sock) {
			uint8_t lenBuf[4];
			co_await asio::async_read(sock, asio::buffer(lenBuf), use_awaitable);
			uint32_t len = readU32(lenBuf);

			Message msg;
			if (len == 0) {
				msg.keepAlive = true;
				co_return msg;
			}
			if (len > MaxMessageSize) {
				throw std::runtime_error("peer sent a message with wrong size.");
			}

			std::vector<uint8_t> body(len);
			co_await asio::async_read(sock, asio::buffer(body), use_awaitable);
			msg.id = body[0];
			msg.payload.assign(body.begin() + 1, body.end());
			co_return msg;
		}

		awaitable<void> sendMessage(tcp::socket& sock, uint8_t id, std::span<const uint8_t> payload = {}) {
			std::vector<uint8_t> out(5 + payload.size());
			writeU32(out.data(), uint32_t(1 + payload.size()));
			out[4] = id;
			std::copy(payload.begin(), payload.end(), out.begin() + 5);
			co_await asio::async_write(sock, asio::buffer(out), use_awaitable);
		}

		awaitable<PeerId> connectAndHello(tcp::socket& sock, const Peer& peer, const MetaInfo& m, const PeerId& myId) {
			auto addr = asio::ip::make_address(peer.ip);
			co_await sock.async_connect(tcp::endpoint(addr, peer.port), use_awaitable);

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

		awaitable<PeerSessionResult> talkToPeer(const Peer& peer, const MetaInfo& m, const PeerId& myId) {
			auto ex = co_await asio::this_coro::executor;
			tcp::socket sock(ex);
			asio::steady_timer watchdog(ex);
			startWatchdog(watchdog, sock, kSecondsPerPeer);

			PeerSessionResult result;
			result.remotePeerId = co_await connectAndHello(sock, peer, m, myId);

			for (int i = 0; i < kMaxMessagesToRead; ++i) {
				Message msg = co_await readMessage(sock);
				if (msg.keepAlive) continue;

				result.messageIds.push_back(msg.id);
				if (msg.id == kBitfield) {
					if (const char* why = bitfieldProblem(msg.payload, m.pieceHashes.size()))
						throw std::runtime_error(std::string("peer sent a bad bitfield: ") + why);
					result.bitfield = std::move(msg.payload);
					break;
				}
			}

			watchdog.cancel();
			co_return result;
		}

		struct PeerState {
			bool choked = true;
			bool sawBitfield = false;
			std::vector<uint8_t> bitfield;
		};

		bool peerHasPiece(const PeerState& st, size_t index) {
			return index / 8 < st.bitfield.size()
				&& (st.bitfield[index / 8] & (0x80 >> (index % 8)));
		}

		void noteMessage(PeerState& st, const Message& msg, size_t totalPieces) {
			size_t bitfieldBytes = (totalPieces + 7) / 8;
			if (msg.id == kChoke) {
				st.choked = true;
			}
			else if (msg.id == kUnchoke) {
				st.choked = false;
			}
			else if (msg.id == kBitfield) {
				if (const char* why = bitfieldProblem(msg.payload, totalPieces))
					throw std::runtime_error(std::string("peer sent a bad bitfield: ") + why);
				st.bitfield = msg.payload;
				st.sawBitfield = true;
			}
			else if (msg.id == kHave && msg.payload.size() == 4) {
				uint32_t index = readU32(msg.payload.data());
				if (index >= totalPieces) {
					throw std::runtime_error("peer sent a bad 'have' message");
				}
				if (st.bitfield.size() != bitfieldBytes) {
					st.bitfield.assign(bitfieldBytes, 0);
				}
				st.bitfield[index / 8] |= uint8_t(0x80 >> (index % 8));
			}
		}

		awaitable<void> waitForUnchoke(tcp::socket& sock, asio::steady_timer& watchdog, PeerState& st, size_t totalPieces) {
			while (st.choked) {
				Message msg = co_await readMessage(sock);
				startWatchdog(watchdog, sock, kSecondsIdle);
				if (!msg.keepAlive) noteMessage(st, msg, totalPieces);
			}
		}

		awaitable<void> openSession(tcp::socket& sock, asio::steady_timer& watchdog, const Peer& peer,
			const MetaInfo& m, const PeerId& myId, PeerState& st, std::string& stage) {
			stage = "connecting";
			startWatchdog(watchdog, sock, kSecondsIdle);
			co_await connectAndHello(sock, peer, m, myId);

			stage = "waiting for the peer to unchoke us";
			co_await sendMessage(sock, kInterested);
			co_await waitForUnchoke(sock, watchdog, st, m.pieceHashes.size());
		}

		awaitable<std::optional<std::vector<uint8_t>>> fetchPieceOn(tcp::socket& sock, asio::steady_timer& watchdog,
			PeerState& st, const MetaInfo& m, uint32_t pieceIndex, std::string& stage) {
			uint64_t start = uint64_t(pieceIndex) * m.pieceLength;
			uint64_t pieceSize = std::min<uint64_t>(m.pieceLength, m.totalLength - start);
			if (pieceSize > kMaxPieceSize) {
				throw std::runtime_error("piece is too big");
			}
			size_t numBlocks = size_t((pieceSize + kBlockSize - 1) / kBlockSize);

			co_await waitForUnchoke(sock, watchdog, st, m.pieceHashes.size());

			std::vector<uint8_t> piece(pieceSize);
			std::vector<bool> have(numBlocks, false);
			std::vector<bool> requested(numBlocks, false);
			size_t scan = 0;
			size_t inFlight = 0;
			size_t received = 0;
			int chokes = 0;

			while (received < numBlocks) {
				stage = "downloading piece " + std::to_string(pieceIndex) + " ("
					+ std::to_string(received) + " of " + std::to_string(numBlocks) + " blocks received)";

				while (inFlight < kRequestsInFlight && scan < numBlocks) {
					if (have[scan] || requested[scan]) {
						++scan;
						continue;
					}
					uint32_t reqBegin = uint32_t(scan * kBlockSize);
					uint32_t reqLength = uint32_t(std::min<uint64_t>(kBlockSize, pieceSize - reqBegin));
					std::array<uint8_t, 12> req{};
					writeU32(req.data(), pieceIndex);
					writeU32(req.data() + 4, reqBegin);
					writeU32(req.data() + 8, reqLength);
					co_await sendMessage(sock, kRequest, req);
					requested[scan] = true;
					++inFlight;
					++scan;
				}

				Message msg = co_await readMessage(sock);
				startWatchdog(watchdog, sock, kSecondsIdle);
				if (msg.keepAlive) continue;

				if (msg.id != kPiece) {
					noteMessage(st, msg, m.pieceHashes.size());
					if (st.choked) {
						if (++chokes > kMaxChokesPerPiece) {
							throw std::runtime_error("peer keeps choking us");
						}
						co_await waitForUnchoke(sock, watchdog, st, m.pieceHashes.size());
						// Keep already-received blocks; only re-request what's still missing.
						std::fill(requested.begin(), requested.end(), false);
						inFlight = 0;
						scan = 0;
					}
					continue;
				}

				if (msg.payload.size() < 8) {
					throw std::runtime_error("bad piece message");
				}
				uint32_t idx = readU32(msg.payload.data());
				uint32_t begin = readU32(msg.payload.data() + 4);
				size_t dataLen = msg.payload.size() - 8;

				// Ignore stale/duplicate blocks instead of dropping a working seeder.
				if (idx != pieceIndex || begin % kBlockSize != 0) continue;
				size_t block = begin / kBlockSize;
				if (block >= numBlocks || have[block]) continue;

				if (dataLen != std::min<uint64_t>(kBlockSize, pieceSize - begin)) {
					throw std::runtime_error("block has the wrong size");
				}

				std::memcpy(piece.data() + begin, msg.payload.data() + 8, dataLen);
				have[block] = true;
				++received;
				if (requested[block]) {
					requested[block] = false;
					--inFlight;
				}
			}

			stage = "checking the SHA-1 hash of piece " + std::to_string(pieceIndex);
			if (sha1(std::span<const uint8_t>(piece)) != m.pieceHashes[pieceIndex]) {
				co_return std::nullopt;
			}
			co_return piece;
		}




		awaitable<std::vector<uint8_t>> fetchPiece(const Peer& peer, const MetaInfo& m, const PeerId& myId, uint32_t pieceIndex) {
			if (pieceIndex >= m.pieceHashes.size()) {
				throw std::runtime_error("no such piece");
			}

			auto ex = co_await asio::this_coro::executor;
			tcp::socket sock(ex);
			asio::steady_timer watchdog(ex);
			std::string stage = "connecting";

			try {
				PeerState state;
				co_await openSession(sock, watchdog, peer, m, myId, state, stage);
				if (state.sawBitfield && !peerHasPiece(state, pieceIndex)) {
					throw std::runtime_error("peer does not have this piece");
				}

				auto piece = co_await fetchPieceOn(sock, watchdog, state, m, pieceIndex, stage);
				if (!piece) {
					throw std::runtime_error("piece failed the SHA-1 check");
				}
				watchdog.cancel();
				co_return std::move(*piece);
			}
			catch (const std::exception& e) {
				throw std::runtime_error(std::string(e.what()) + " [while " + stage + "]");
			}
		}

		
		struct Swarm {
			const MetaInfo& m;
			const PeerId& myId;
			Storage& storage;
			std::vector<bool>& have;
			const ProgressFn& progress;
			const PeerReportFn& report;
			const StopFn& shouldStop;

			std::deque<Peer> waiting;
			std::vector<uint8_t> inProgress;
			size_t haveCount = 0;
			size_t download = 0;
			size_t workersLeft = 0;

			Swarm(const MetaInfo& meta, const PeerId& id, Storage& store, std::vector<bool>& haveList, const ProgressFn& onProgress, const PeerReportFn& onReport, const StopFn& stopFn)
				: m(meta), myId(id), storage(store), have(haveList), progress(onProgress), report(onReport), shouldStop(stopFn) {
			}

			bool wantsStop() const { return shouldStop && shouldStop(); }

			bool complete() const { return haveCount == have.size(); }

		};


		struct Claim {
			Swarm& sw;
			uint32_t piece;
			Claim(Swarm& s, uint32_t p) : sw(s), piece(p) { ++sw.inProgress[piece]; }
			~Claim() { --sw.inProgress[piece]; }
			Claim(const Claim&) = delete;
			Claim& operator=(const Claim&) = delete;
		};

		std::optional<uint32_t>pickPiece(const Swarm& sw, const PeerState& st, size_t cursor) 
		{
			size_t total = sw.have.size();
			bool endgame = total - sw.haveCount <= kEndgamePieces;
			for (int pass = 0; pass < (endgame ? 2 : 1); ++pass) {
				for (size_t k = 0; k < total; k++) {
					size_t i = (cursor + k) % total;
					if (sw.have[i] || !peerHasPiece(st, i)) { continue; }
					if (pass == 0 && sw.inProgress[i] > 0) { continue; }
					return uint32_t(i);
				}
			}
			return std::nullopt;

		}

		awaitable<void> peerSession(Swarm& sw, Peer peer) {
			auto ex = co_await asio::this_coro::executor;
			tcp::socket sock(ex);
			asio::steady_timer watchdog(ex);


			PeerState state;
			std::string stage = "connecting";
			PeerReport result;
			result.peer = peer;
			size_t total = sw.have.size();

			try {
				co_await openSession(sock, watchdog, peer, sw.m, sw.myId, state, stage);
				

				size_t cursor = 0;
				while (!sw.complete() && !sw.wantsStop()) {
					auto next = pickPiece(sw, state, cursor);
					if (!next) {
						if (state.sawBitfield) break;
						stage = "waiting for the peer's bitfield";
						Message msg = co_await readMessage(sock);
						startWatchdog(watchdog, sock, kSecondsIdle);
						if (!msg.keepAlive) { noteMessage(state, msg, total); }
						continue;
					}

					Claim claim(sw, *next);
					cursor = *next + 1;
					for (int attempt = 1;; ++attempt) {
						auto piece = co_await fetchPieceOn(sock, watchdog, state, sw.m, *next, stage);
						if (piece) {
							if (!sw.have[*next]) {
								sw.storage.writePiece(*next, *piece);
								sw.have[*next] = true;
								++sw.haveCount;
								++sw.download;
								++result.pieces;
								if (sw.progress) sw.progress(*next, sw.haveCount, total);
							}
							break;
						}
						if (attempt >= kMaxHashFailures) {
							throw std::runtime_error("peer keeps sending bad data");
						}
					}


				}

				if (result.pieces == 0 && !sw.complete() && !sw.wantsStop()) {
					throw std::runtime_error("peer has nothing we need (it has " + std::to_string(countPieces(state.bitfield, total)) + " of " + std::to_string(total) + " pieces)");
				}
				watchdog.cancel();
			}
			catch (const std::exception e){
				result.error = std::string(e.what()) + " [while " + stage + "]";
			}

			if (sw.report) {
				try { sw.report(result); }catch(...){}
			}

		}

		awaitable<void> worker(Swarm& sw) {
			while (!sw.waiting.empty() && !sw.complete() && !sw.wantsStop()) {
				Peer peer = sw.waiting.front();
				sw.waiting.pop_front();
				co_await peerSession(sw,peer);
			}
			--sw.workersLeft;
		}


		awaitable<void> stopWatcher(Swarm& sw, asio::io_context& ctx) {
			auto ex = co_await asio::this_coro::executor;
			asio::steady_timer timer(ex);
			while (sw.workersLeft > 0) {
				timer.expires_after(std::chrono::milliseconds(kStopCheckMilliseconds));
				co_await timer.async_wait(use_awaitable);
				if (sw.wantsStop()) {
					ctx.stop();
					co_return;
				}
			}
		}






	} // inner namespace

	HandShake buildHandShake(const Sha1Digest& infoHash, const PeerId& myId) {
		HandShake h{};
		h[0] = 19;
		std::memcpy(h.data() + 1, kProtocol, 19);
		std::memcpy(h.data() + 28, infoHash.data(), 20);
		std::memcpy(h.data() + 48, myId.data(), 20);
		return h;
	}

	std::optional<PeerId> parseHandshake(const HandShake& hello, const Sha1Digest& expectedInfoHash) {
		if (hello[0] != 19) return std::nullopt;
		if (std::memcmp(hello.data() + 1, kProtocol, 19) != 0) return std::nullopt;
		if (std::memcmp(hello.data() + 28, expectedInfoHash.data(), 20) != 0) return std::nullopt;

		PeerId id;
		std::memcpy(id.data(), hello.data() + 48, 20);
		return id;
	}

	const char* messageName(uint8_t id) {
		switch (id) {
		case 0:  return "choke";
		case 1:  return "unchoke";
		case 2:  return "interested";
		case 3:  return "not interested";
		case 4:  return "have";
		case 5:  return "bitfield";
		case 6:  return "request";
		case 7:  return "piece";
		case 8:  return "cancel";
		case 20: return "extended";
		default: return "unknown";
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





	size_t downloadFromPeers(const std::vector<Peer>& peers, const MetaInfo& m, const PeerId& myId, Storage& storage, std::vector<bool>& have, const ProgressFn& progress, const PeerReportFn& report, const StopFn& shouldStop, size_t maxConnections) {
		
		if (have.size() != m.pieceHashes.size()) {
			throw std::runtime_error("'have' list has the wrong size");
		}

		// (the notebook is declared before the io_context, so it is still alive when unfinished connections are cleaned up)
		Swarm sw(m, myId, storage, have, progress, report, shouldStop);
		std::set<std::string>seen;
		for (const auto& p : peers) {
			if (seen.insert(p.ip + ":" + std::to_string(p.port)).second) {
				sw.waiting.push_back(p);
			}
		}
		sw.inProgress.assign(have.size(), 0);
		sw.haveCount = size_t(std::count(have.begin(), have.end(), true));

		size_t workers = std::min(std::max<size_t>(maxConnections, 1), sw.waiting.size());
		if (workers == 0 || sw.complete()) { return 0; }

		asio::io_context ctx;
		sw.workersLeft = workers;
		for (size_t i = 0; i < workers; ++i) { asio::co_spawn(ctx, worker(sw), asio::detached); }
		asio::co_spawn(ctx, stopWatcher(sw, ctx), asio::detached);
		ctx.run();
		return sw.download;

	}

	size_t downloadFromPeer(const Peer& peer, const MetaInfo& m, const PeerId& myId, Storage& storage,
		std::vector<bool>& have, const ProgressFn& progress) {

		PeerReport last;
		downloadFromPeers({ peer }, m, myId, storage, have, progress, [&](const PeerReport& r) { last = r; }, nullptr, 1);
		if (!last.error.empty()) throw std::runtime_error(last.error);
		return last.pieces;
	}

} // namespace wirehaul