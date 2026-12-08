#include <algorithm>
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstring>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "PeerWire.hpp"

namespace wirehaul {
	namespace {

		using asio::awaitable;
		using asio::use_awaitable;
		using asio::ip::tcp;

		constexpr char kProtocol[] = "BitTorrent protocol";
		constexpr int kSecondsPerPeer = 10;
		constexpr int kSecondsConnect = 5;
		constexpr int kSecondsHandshake = 8;
		constexpr int kSecondsUnchoke = 12;
		constexpr int kSecondsIdle = 15;
		constexpr int kMaxHashFailures = 3;
		constexpr int kMaxChokesPerPiece = 5;
		constexpr int kMaxMessagesToRead = 10;
		constexpr uint32_t kBlockSize = 16 * 1024;
		constexpr size_t kRequestsInFlight = 40;
		constexpr uint64_t kMaxPieceSize = 64 * 1024 * 1024;
		constexpr size_t kEndgamePieces = 16;
		constexpr int kStopCheckMilliseconds = 100;
		constexpr size_t kMaxConcurrentConnects = 20;

		// Message IDs
		constexpr uint8_t kChoke = 0;
		constexpr uint8_t kUnchoke = 1;
		constexpr uint8_t kInterested = 2;
		constexpr uint8_t kHave = 4;
		constexpr uint8_t kBitfield = 5;
		constexpr uint8_t kRequest = 6;
		constexpr uint8_t kPiece = 7;
		constexpr uint8_t kSuggestPiece = 13;
		constexpr uint8_t kHaveAll = 14;
		constexpr uint8_t kHaveNone = 15;
		constexpr uint8_t kRejectRequest = 16;
		constexpr uint8_t kAllowedFast = 17;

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

		void startWatchdogUntil(asio::steady_timer& timer, tcp::socket& sock, std::chrono::steady_clock::time_point deadline) {
			timer.expires_at(deadline);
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

		template <typename Fn>
		awaitable<void> runOnPool(asio::thread_pool& pool, Fn fn) {
			auto ex = co_await asio::this_coro::executor;
			co_await asio::async_initiate<decltype(use_awaitable), void(std::exception_ptr)>(
				[&pool, ex, fn = std::move(fn)](auto handler) mutable {
					auto sharedHandler = std::make_shared<std::decay_t<decltype(handler)>>(std::move(handler));
					auto sharedFn = std::make_shared<Fn>(std::move(fn));
					asio::post(pool, [ex, sharedFn, sharedHandler]() mutable {
						std::exception_ptr e;
						try {
							(*sharedFn)();
						}
						catch (...) {
							e = std::current_exception();
						}
						asio::post(ex, [sharedHandler, e]() mutable {
							std::move(*sharedHandler)(e);
							});
						});
				},
				use_awaitable);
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

			msg.payload.resize(len - 1);
			if (len == 1) {
				co_await asio::async_read(sock, asio::buffer(&msg.id, 1), use_awaitable);
			}
			else {
				std::array<asio::mutable_buffer, 2> bufs = {
					asio::buffer(&msg.id, 1),
					asio::buffer(msg.payload)
				};
				co_await asio::async_read(sock, bufs, use_awaitable);
			}
			co_return msg;
		}

		awaitable<void> sendMessage(tcp::socket& sock, uint8_t id, std::span<const uint8_t> payload = {}) {
			std::vector<uint8_t> out(5 + payload.size());
			writeU32(out.data(), uint32_t(1 + payload.size()));
			out[4] = id;
			std::copy(payload.begin(), payload.end(), out.begin() + 5);
			co_await asio::async_write(sock, asio::buffer(out), use_awaitable);
		}

		awaitable<PeerId> connectAndHello(tcp::socket& sock, const Peer& peer, const MetaInfo& m, const PeerId& myId, asio::steady_timer* watchdog = nullptr) {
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
			else if (msg.id == kHaveAll && msg.payload.empty()) {
				st.bitfield.assign(bitfieldBytes, 0xFF);
				size_t usedInLastByte = totalPieces % 8;
				if (usedInLastByte != 0 && !st.bitfield.empty()) {
					st.bitfield.back() &= uint8_t(0xFF << (8 - usedInLastByte));
				}
				st.sawBitfield = true;
			}
			else if (msg.id == kHaveNone && msg.payload.empty()) {
				st.bitfield.assign(bitfieldBytes, 0);
				st.sawBitfield = true;
			}
		}

		template <typename KeepWaitingFn>
		awaitable<void> waitForUnchoke(tcp::socket& sock, asio::steady_timer& watchdog, PeerState& st, size_t totalPieces,
			int timeoutSeconds, KeepWaitingFn&& keepWaiting) {
			auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(timeoutSeconds);
			while (st.choked) {
				if (st.sawBitfield && !keepWaiting()) {
					co_return;
				}
				startWatchdogUntil(watchdog, sock, deadline);
				Message msg = co_await readMessage(sock);
				if (!msg.keepAlive) noteMessage(st, msg, totalPieces);
			}
			startWatchdog(watchdog, sock, kSecondsIdle);
		}

		awaitable<void> waitForUnchoke(tcp::socket& sock, asio::steady_timer& watchdog, PeerState& st, size_t totalPieces) {
			co_await waitForUnchoke(sock, watchdog, st, totalPieces, kSecondsUnchoke, [] { return true; });
		}

		template <typename KeepWaitingFn>
		awaitable<void> openSession(tcp::socket& sock, asio::steady_timer& watchdog, const Peer& peer,
			const MetaInfo& m, const PeerId& myId, PeerState& st, std::string& stage,
			size_t* activeConnects, KeepWaitingFn&& keepWaiting) {
			stage = "connecting";
			startWatchdog(watchdog, sock, kSecondsConnect);
			struct ConnectSlot {
				size_t* count;
				explicit ConnectSlot(size_t* c) : count(c) { if (count) ++(*count); }
				~ConnectSlot() { if (count) --(*count); }
			} slot(activeConnects);
			co_await connectAndHello(sock, peer, m, myId, &watchdog);

			stage = "waiting for the peer to unchoke us";
			startWatchdog(watchdog, sock, kSecondsUnchoke);
			co_await sendMessage(sock, kInterested);
			co_await waitForUnchoke(sock, watchdog, st, m.pieceHashes.size(), kSecondsUnchoke, keepWaiting);
		}

		awaitable<std::vector<uint8_t>> fetchPieceBlocksOn(tcp::socket& sock, asio::steady_timer& watchdog,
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
			size_t peerMaxInFlight = kRequestsInFlight;
			size_t rejects = 0;
			int chokes = 0;
			std::vector<uint8_t> reqBatch;

			while (received < numBlocks) {
				stage = "downloading piece " + std::to_string(pieceIndex) + " ("
					+ std::to_string(received) + " of " + std::to_string(numBlocks) + " blocks received)";

				if (inFlight == 0 && scan >= numBlocks) {
					scan = 0;
				}
				reqBatch.clear();
				while (inFlight < peerMaxInFlight && scan < numBlocks) {
					if (have[scan] || requested[scan]) {
						++scan;
						continue;
					}
					uint32_t reqBegin = uint32_t(scan * kBlockSize);
					uint32_t reqLength = uint32_t(std::min<uint64_t>(kBlockSize, pieceSize - reqBegin));
					size_t off = reqBatch.size();
					reqBatch.resize(off + 17);
					writeU32(reqBatch.data() + off, 13);
					reqBatch[off + 4] = kRequest;
					writeU32(reqBatch.data() + off + 5, pieceIndex);
					writeU32(reqBatch.data() + off + 9, reqBegin);
					writeU32(reqBatch.data() + off + 13, reqLength);
					requested[scan] = true;
					++inFlight;
					++scan;
				}
				if (!reqBatch.empty()) {
					co_await asio::async_write(sock, asio::buffer(reqBatch), use_awaitable);
				}

				Message msg = co_await readMessage(sock);
				startWatchdog(watchdog, sock, kSecondsIdle);
				if (msg.keepAlive) continue;

				if (msg.id == kRejectRequest && msg.payload.size() == 12) {
					uint32_t idx = readU32(msg.payload.data());
					uint32_t begin = readU32(msg.payload.data() + 4);
					if (idx == pieceIndex && begin % kBlockSize == 0) {
						size_t block = begin / kBlockSize;
						if (block < numBlocks && requested[block]) {
							requested[block] = false;
							if (inFlight > 0) --inFlight;
							scan = std::min(scan, block);
							if (!st.choked && peerMaxInFlight > 4) {
								peerMaxInFlight = std::max<size_t>(4, inFlight > 0 ? inFlight : peerMaxInFlight / 2);
							}
						}
					}
					if (++rejects > numBlocks * 2 + 20) {
						throw std::runtime_error("peer rejected requests");
					}
					continue;
				}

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

			co_return piece;
		}

		awaitable<std::optional<std::vector<uint8_t>>> fetchPieceOn(tcp::socket& sock, asio::steady_timer& watchdog,
			PeerState& st, const MetaInfo& m, uint32_t pieceIndex, std::string& stage) {
			auto piece = co_await fetchPieceBlocksOn(sock, watchdog, st, m, pieceIndex, stage);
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
				co_await openSession(sock, watchdog, peer, m, myId, state, stage, nullptr, [] { return true; });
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
			std::vector<uint8_t> saved;
			std::mutex storageMutex;
			asio::thread_pool diskPool;
			std::set<tcp::socket*> activeSockets;
			std::set<asio::steady_timer*> activeTimers;
			size_t haveCount = 0;
			size_t download = 0;
			size_t workersLeft = 0;
			size_t connecting = 0;

			Swarm(const MetaInfo& meta, const PeerId& id, Storage& store, std::vector<bool>& haveList, const ProgressFn& onProgress, const PeerReportFn& onReport, const StopFn& stopFn, unsigned poolThreads)
				: m(meta), myId(id), storage(store), have(haveList), progress(onProgress), report(onReport), shouldStop(stopFn), diskPool(poolThreads) {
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

		bool peerHasAnyMissing(const Swarm& sw, const PeerState& st) {
			size_t total = sw.have.size();
			for (size_t i = 0; i < total; ++i) {
				if (!sw.have[i] && peerHasPiece(st, i)) return true;
			}
			return false;
		}

		std::optional<uint32_t> pickPiece(const Swarm& sw, const PeerState& st, size_t cursor, bool allowInProgress)
		{
			size_t total = sw.have.size();
			bool endgame = (total - sw.haveCount) <= kEndgamePieces || allowInProgress;
			for (size_t k = 0; k < total; ++k) {
				size_t i = (cursor + k) % total;
				if (!sw.have[i] && peerHasPiece(st, i) && sw.inProgress[i] == 0) {
					return uint32_t(i);
				}
			}
			if (!endgame) return std::nullopt;

			std::optional<uint32_t> best;
			uint8_t bestClaims = 255;
			for (size_t k = 0; k < total; ++k) {
				size_t i = (cursor + k) % total;
				if (sw.have[i] || !peerHasPiece(st, i)) continue;
				if (sw.inProgress[i] < bestClaims) {
					bestClaims = sw.inProgress[i];
					best = uint32_t(i);
					if (bestClaims <= 1) break;
				}
			}
			return best;
		}
	
		awaitable<void> peerSession(Swarm& sw, Peer peer) {
			auto ex = co_await asio::this_coro::executor;
			while (sw.connecting >= kMaxConcurrentConnects && !sw.complete() && !sw.wantsStop()) {
				asio::steady_timer pace(ex);
				sw.activeTimers.insert(&pace);
				pace.expires_after(std::chrono::milliseconds(20));
				asio::error_code ignored;
				co_await pace.async_wait(asio::redirect_error(use_awaitable, ignored));
				sw.activeTimers.erase(&pace);
			}
			if (sw.complete() || sw.wantsStop()) co_return;

			tcp::socket sock(ex);
			asio::steady_timer watchdog(ex);
			struct ActiveGuards {
				Swarm& sw;
				tcp::socket* sock;
				asio::steady_timer* watchdog;
				ActiveGuards(Swarm& s, tcp::socket* sk, asio::steady_timer* wd) : sw(s), sock(sk), watchdog(wd) {
					sw.activeSockets.insert(sock);
					sw.activeTimers.insert(watchdog);
				}
				~ActiveGuards() {
					sw.activeTimers.erase(watchdog);
					sw.activeSockets.erase(sock);
				}
			} activeGuards(sw, &sock, &watchdog);


			PeerState state;
			std::string stage = "connecting";
			PeerReport result;
			result.peer = peer;
			size_t total = sw.have.size();

			try {
				co_await openSession(sock, watchdog, peer, sw.m, sw.myId, state, stage, &sw.connecting,
					[&] { return peerHasAnyMissing(sw, state); });
				

				size_t cursor = 0;
				int waitTurns = 0;
				int noBitfieldMsgs = 0;
				bool allowInProgress = false;
				while (!sw.complete() && !sw.wantsStop()) {
					auto next = pickPiece(sw, state, cursor, allowInProgress);
					if (!next) {
						if (!state.sawBitfield) {
							if (++noBitfieldMsgs > kMaxMessagesToRead * 2) break;
							stage = "waiting for the peer's bitfield";
							startWatchdog(watchdog, sock, kSecondsHandshake);
							Message msg = co_await readMessage(sock);
							if (!msg.keepAlive) { noteMessage(state, msg, total); }
							continue;
						}
						if (!peerHasAnyMissing(sw, state)) break;

						if (++waitTurns >= 4) {
							allowInProgress = true;
							continue;
						}
						asio::steady_timer waitTimer(ex);
						sw.activeTimers.insert(&waitTimer);
						waitTimer.expires_after(std::chrono::milliseconds(250));
						asio::error_code ignored;
						co_await waitTimer.async_wait(asio::redirect_error(use_awaitable, ignored));
						sw.activeTimers.erase(&waitTimer);
						continue;
					}

					waitTurns = 0;
					allowInProgress = false;
					Claim claim(sw, *next);
					cursor = *next + 1;
					for (int attempt = 1;; ++attempt) {
						auto piece = co_await fetchPieceBlocksOn(sock, watchdog, state, sw.m, *next, stage);
						if (sw.have[*next]) {
							break;
						}

						stage = "checking the SHA-1 hash of piece " + std::to_string(*next);
						bool hashOk = false;
						auto sharedPiece = std::make_shared<std::vector<uint8_t>>(std::move(piece));
						uint32_t pieceIdx = *next;
						co_await runOnPool(sw.diskPool, [&sw, sharedPiece, pieceIdx, &hashOk] {
							if (sha1(std::span<const uint8_t>(*sharedPiece)) == sw.m.pieceHashes[pieceIdx]) {
								hashOk = true;
								std::lock_guard<std::mutex> lock(sw.storageMutex);
								if (!sw.saved[pieceIdx]) {
									sw.storage.writePiece(pieceIdx, *sharedPiece);
									sw.saved[pieceIdx] = 1;
								}
							}
							});
						startWatchdog(watchdog, sock, kSecondsIdle);

						if (hashOk) {
							if (!sw.have[*next]) {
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
			catch (const std::exception& e) {
				if ((!sw.complete() && !sw.wantsStop()) || result.pieces == 0) {
					result.error = std::string(e.what()) + " [while " + stage + "]";
				}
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
			int completeTicks = 0;
			bool cancelled = false;
			int postCancelTicks = 0;
			while (sw.workersLeft > 0) {
				if (!cancelled && (sw.wantsStop() || (sw.complete() && ++completeTicks >= 2))) {
					cancelled = true;
					for (auto* sock : std::vector<tcp::socket*>(sw.activeSockets.begin(), sw.activeSockets.end())) {
						asio::error_code ignored;
						sock->close(ignored);
					}
					for (auto* t : std::vector<asio::steady_timer*>(sw.activeTimers.begin(), sw.activeTimers.end())) {
						t->cancel();
					}
				}
				if (cancelled && ++postCancelTicks >= 5) {
					ctx.stop();
					co_return;
				}
				timer.expires_after(std::chrono::milliseconds(kStopCheckMilliseconds));
				co_await timer.async_wait(use_awaitable);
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
		case 13: return "suggest piece";
		case 14: return "have all";
		case 15: return "have none";
		case 16: return "reject request";
		case 17: return "allowed fast";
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
		unsigned poolThreads = std::clamp(std::thread::hardware_concurrency(), 2u, 4u);
		Swarm sw(m, myId, storage, have, progress, report, shouldStop, poolThreads);
		std::set<std::string>seen;
		for (const auto& p : peers) {
			if (seen.insert(p.ip + ":" + std::to_string(p.port)).second) {
				sw.waiting.push_back(p);
			}
		}
		sw.inProgress.assign(have.size(), 0);
		sw.saved.resize(have.size());
		for (size_t i = 0; i < have.size(); ++i) {
			sw.saved[i] = have[i] ? 1 : 0;
		}
		sw.haveCount = size_t(std::count(have.begin(), have.end(), true));

		size_t workers = std::min(std::max<size_t>(maxConnections, 1), sw.waiting.size());
		if (workers == 0 || sw.complete()) { return 0; }

		Storage::OpenGuard openGuard(storage);
		asio::io_context ctx;
		sw.workersLeft = workers;
		for (size_t i = 0; i < workers; ++i) { asio::co_spawn(ctx, worker(sw), asio::detached); }
		asio::co_spawn(ctx, stopWatcher(sw, ctx), asio::detached);
		ctx.run();
		sw.diskPool.join();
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