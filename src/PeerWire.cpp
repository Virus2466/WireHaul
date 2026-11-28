#include<asio.hpp>
#include<chrono>
#include<cstring>
#include<exception>
#include<stdexcept>
#include<span>
#include<algorithm>

#include "PeerWire.hpp"


namespace wirehaul {
	namespace {
		using asio::awaitable;
		using asio::use_awaitable;
		using asio::ip::tcp;


		constexpr char kProtocol[] = "BitTorrent protocol"; // part of every message
		constexpr int kSecondsPerPeer = 10;
		constexpr int kSecondsPerPiece = 60;
		constexpr int kMaxMessagesToRead = 10;
		constexpr uint32_t kBlockSize = 16 * 1024;
		constexpr size_t kRequestsInFlight = 8;
		constexpr uint64_t kMaxPieceSize = 64 * 1024 * 1024; // refuse crazy piece sizes


		// MSG IDS
		constexpr uint8_t kChoke = 0, kUnchoke = 1, kInterested = 2, kBitfield = 5, kRequest = 6, Kpiece = 7;




		// turns 4-bytes(big-endian as sent to the network)into normal number
		uint32_t readU32(const uint8_t* p) {

			return uint32_t(p[0] << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2] << 8 | uint32_t(p[3])));
		}

		void writeU32(uint8_t* p, uint32_t v) {
			
			p[0] = uint8_t(v >> 24); p[1] = uint8_t(v >> 16); p[2] = uint8_t(v >> 8); p[3] = uint8_t(v);
		}


		// CLOSES THE SOCKET AFTER SOME SECONDS , SO A STUCK READ STOPS INSTEAD OF WAITING.
		void startWatchdog(asio::steady_timer& timer, tcp::socket& sock, int seconds) {
			timer.expires_after(std::chrono::seconds(seconds));
			timer.async_wait([&sock](const asio::error_code& ec){
				if (!ec) { asio::error_code ignored; sock.close(ignored); }
			});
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

			std::vector<uint8_t>body(len);
			co_await asio::async_read(sock, asio::buffer(body), use_awaitable);
			msg.id = body[0];
			msg.payload.assign(body.begin() + 1, body.end());
			co_return msg;
		}


		awaitable<void> sendMessage(tcp::socket& sock, uint8_t id, std::vector<uint8_t> payload = {}) {
		
			std::vector<uint8_t> out(5 + payload.size());
			writeU32(out.data(), uint32_t(1 + payload.size()));
			out[4] = id;
			std::copy(payload.begin(), payload.end(), out.begin() + 5);
			co_await asio::async_write(sock, asio::buffer(out), use_awaitable);

		}

		awaitable<PeerId> connectAndHello(tcp::socket& sock, const Peer& peer, const MetaInfo& m, const PeerId& myId) {
			auto addr = asio::ip::make_address(peer.ip);
			co_await sock.async_connect(tcp::endpoint(addr, peer.port), use_awaitable);


			// send our hello
			HandShake hello = buildHandShake(m.infoHash, myId);
			co_await asio::async_write(sock, asio::buffer(hello), use_awaitable);

			// read the peers hello : first byte must be 19 then other 67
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



		// reads the first message the from the one peer : connect , hello 
		awaitable<PeerSessionResult> talkToPeer(const Peer& peer, const MetaInfo& m, const PeerId& myId) {

			auto ex = co_await asio::this_coro::executor;
			tcp::socket sock(ex);

		// watchdog : if this takes too long to respond , close the socket so any waiting fails
			asio::steady_timer watchdog(ex);
			startWatchdog(watchdog, sock, kSecondsPerPeer);

			PeerSessionResult result;
			result.remotePeerId = co_await connectAndHello(sock, peer, m, myId);
			
			// read a few messages , stop when we get the bitfield
			size_t expectedBitfieldBytes = (m.pieceHashes.size() + 7) / 8;
			for (int i = 0; i < kMaxMessagesToRead; ++i) {
				Message msg = co_await readMessage(sock);
				if (msg.keepAlive) { continue; }
				result.messageIds.push_back(msg.id);
				if (msg.id == kBitfield) {
					if (msg.payload.size() != expectedBitfieldBytes) {
						throw std::runtime_error("peer sent a bitfield with the wrong size");
					}
					result.bitfield = std::move(msg.payload);
					break;
				}
			}
			watchdog.cancel();
			co_return result;


		}


	} // inner namespace
	

	awaitable<std::vector<uint8_t>> fetchPiece(const Peer& peer, const MetaInfo& m, const PeerId& myId, uint32_t pieceIndex) {
		if (pieceIndex >= m.pieceHashes.size()) throw std::runtime_error("no such piece");

		// how big is this piece? (the last piece of a torrent can be smaller)
		uint64_t start = uint64_t(pieceIndex) * m.pieceLength;
		uint64_t pieceSize = std::min<uint64_t>(m.pieceLength, m.totalLength - start);
		if (pieceSize > kMaxPieceSize) throw std::runtime_error("piece is too big");
		size_t numBlocks = size_t((pieceSize + kBlockSize - 1) / kBlockSize);

		auto ex = co_await asio::this_coro::executor;
		tcp::socket sock(ex);
		asio::steady_timer watchdog(ex);
		startWatchdog(watchdog, sock, kSecondsPerPiece);

		// step 1: connect and say hello
		co_await connectAndHello(sock, peer, m, myId);

		// step 2: say we want data, then wait until the peer says "unchoke" (= ok, you may ask)
		co_await sendMessage(sock, kInterested);
		bool unchoked = false;
		while (!unchoked) {
			Message msg = co_await readMessage(sock);
			unchoked = !msg.keepAlive && msg.id == kUnchoke;
		}

		// step 3: ask for the blocks a few at a time, and collect the answers
		std::vector<uint8_t> piece(pieceSize);
		std::vector<bool> have(numBlocks, false);
		size_t nextBlock = 0, received = 0;
		while (received < numBlocks) {
			// send requests until 8 are waiting for an answer
			while (nextBlock < numBlocks && nextBlock - received < kRequestsInFlight) {
				uint32_t reqBegin = uint32_t(nextBlock * kBlockSize);
				uint32_t reqLength = uint32_t(std::min<uint64_t>(kBlockSize, pieceSize - reqBegin));
				std::vector<uint8_t> req(12);
				writeU32(req.data(), pieceIndex);
				writeU32(req.data() + 4, reqBegin);
				writeU32(req.data() + 8, reqLength);
				co_await sendMessage(sock, kRequest, req);
				++nextBlock;
			}

			// read the next message from the peer
			Message msg = co_await readMessage(sock);
			if (msg.keepAlive) continue;
			if (msg.id == kChoke) throw std::runtime_error("peer stopped sending (it choked us)");
			if (msg.id != Kpiece) continue;          // ignore other messages, like "have"

			// a piece message is: piece number (4 bytes) + start position (4 bytes) + the data
			if (msg.payload.size() < 8) throw std::runtime_error("bad piece message");
			uint32_t idx = readU32(msg.payload.data());
			uint32_t begin = readU32(msg.payload.data() + 4);
			size_t dataLen = msg.payload.size() - 8;
			if (idx != pieceIndex || begin % kBlockSize != 0) throw std::runtime_error("peer sent a block we did not ask for");

			size_t block = begin / kBlockSize;
			if (block >= nextBlock || have[block]) throw std::runtime_error("peer sent a block we did not ask for");
			if (dataLen != std::min<uint64_t>(kBlockSize, pieceSize - begin)) throw std::runtime_error("block has the wrong size");

			std::memcpy(piece.data() + begin, msg.payload.data() + 8, dataLen);
			have[block] = true;
			++received;
		}

		// step 4: check the piece against the hash from the torrent file
		if (sha1(std::span<const uint8_t>(piece)) != m.pieceHashes[pieceIndex])
			throw std::runtime_error("piece failed the SHA-1 check");

		watchdog.cancel();
		co_return piece;
	}



	HandShake buildHandShake(const Sha1Digest& infoHash, const PeerId& myId) {

		HandShake h{};
		h[0] = 19;
		std::memcpy(h.data() + 1, kProtocol, 19); // protocol name
		std::memcpy(h.data() + 28, infoHash.data(), 20); // which torrent we want
		std::memcpy(h.data() + 48, myId.data(), 20); // who we are
		return h;
	}

	std::optional<PeerId> parseHandshake(const HandShake& hello, const Sha1Digest& expectedinfoHash){

		if (hello[0] != 19) { return std::nullopt; }
		if (std::memcmp(hello.data() + 1, kProtocol, 19) != 0) { return std::nullopt; }
		if (std::memcmp(hello.data() + 28, expectedinfoHash.data(), 20) != 0) { return std::nullopt; }
		PeerId id;
		std::memcpy(id.data(), hello.data() + 48, 20);
		return id;
	}

	const char* messageName(uint8_t id)
	{
		switch (id) {
			case 0: return "choke";
			case 1: return "unchoke";
			case 2: return "interested";
			case 3: return "not interested";
			case 4: return "have";
			case 5: return "bitfield";
			case 6: return "request";
			case 7: return "piece";
			case 8: return "cancel";
			case 20: return "extended";
			default: return "unknown";
		}
	}

	size_t countPieces(const std::vector<uint8_t>& bitfield, size_t totalPieces) {

		size_t count = 0;
		for (size_t i = 0; i < totalPieces && i / 8 < bitfield.size(); ++i) {
			if (bitfield[i / 8] & (0x80 >> (i % 8))) { ++count; }
		}
		return count;
	}

	PeerSessionResult runPeerSession(const Peer& peer, const MetaInfo& m, const PeerId& myId) {
		
		asio::io_context ctx;
		PeerSessionResult result;
		std::exception_ptr error;

		asio::co_spawn(ctx, talkToPeer(peer, m, myId),
			[&](std::exception_ptr e, PeerSessionResult r) {
			error = e;
			result = std::move(r);});
		ctx.run();

		if (error) { std::rethrow_exception(error); }
		return result;
	}

	std::vector<uint8_t> downloadPiece(const Peer& peer, const MetaInfo& m, const PeerId& myId, uint32_t pieceIndex) {
		
		asio::io_context ctx;
		std::vector<uint8_t> piece;
		std::exception_ptr error;

		asio::co_spawn(ctx, fetchPiece(peer, m, myId, pieceIndex),
			[&](std::exception_ptr e, std::vector<uint8_t> p) {
				error = e;
				piece = std::move(p);
			});
		ctx.run();

		if (error) {
			std::rethrow_exception(error);
		}
		return piece;
		
	}




} // namespace wirehaul
