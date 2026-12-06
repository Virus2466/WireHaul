#pragma once
#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>
#include "PeerWire.hpp"

// helpers shared by the tests: fake peers that run on this computer, and fake torrents to download from them
namespace fake {

	using namespace wirehaul;
	using asio::ip::tcp;

	// this gives the byte that sits at a given position of the fake torrents' data
	inline uint8_t dataAt(uint64_t pos) { return uint8_t(pos * 7 + 3); }

	// this writes a number as 4 bytes (big-endian) at the end of a list
	inline void put32(std::vector<uint8_t>& v, uint32_t x) {
		v.push_back(uint8_t(x >> 24)); v.push_back(uint8_t(x >> 16)); v.push_back(uint8_t(x >> 8)); v.push_back(uint8_t(x));
	}

	// how a fake seeder should behave
	struct FakeOptions {
		int sessions = 1;                    // how many connections it will accept
		int bitfieldByte = -1;               // -1 = send no bitfield, otherwise every byte of the bitfield has this value
		std::vector<uint8_t> bitfield;       // if this is not empty it is sent as the bitfield instead (to have only some pieces)
		bool corrupt = false;                // send wrong data (so the SHA-1 check fails)
		bool chokeOnce = false;              // choke the client once (then unchoke it) during the first request
		bool bitfieldAfterUnchoke = false;   // send the unchoke first and the bitfield after it (some real peers do this)
		int delayMs = 0;                     // wait this long before answering each request (makes the peer slow)
		std::atomic<int>* served = nullptr;  // if set, counts the blocks this peer has sent
	};

	// this starts a fake peer on this computer: it answers the hello, sends a bitfield, unchokes us and answers block requests
	inline std::thread startFakeSeeder(asio::io_context& ctx, tcp::acceptor& acc, const MetaInfo& m, const FakeOptions& o) {
		return std::thread([&ctx, &acc, &m, o] {
			// this makes the bitfield message we send (empty if this peer sends none)
			auto bitfieldMessage = [&]() {
				size_t bytes = (m.pieceHashes.size() + 7) / 8;
				std::vector<uint8_t> field = o.bitfield;
				if (field.empty() && o.bitfieldByte >= 0) field.assign(bytes, uint8_t(o.bitfieldByte));
				if (field.empty()) return field;
				std::vector<uint8_t> msg = { 0, 0, 0, uint8_t(1 + field.size()), 5 };
				msg.insert(msg.end(), field.begin(), field.end());
				return msg;
				};

			for (int n = 0; n < o.sessions; ++n) {
				tcp::socket s(ctx);
				acc.accept(s);
				try {
					HandShake in{};
					asio::read(s, asio::buffer(in));
					PeerId theirId{};
					theirId.fill('P');
					asio::write(s, asio::buffer(buildHandShake(m.infoHash, theirId)));
					if (!o.bitfieldAfterUnchoke) {
						auto bf = bitfieldMessage();
						if (!bf.empty()) asio::write(s, asio::buffer(bf));
					}
					bool chokedAlready = false;
					int skipRequests = 0;                        // requests that were in flight when we choked (a real peer drops them)
					for (;;) {                                   // answer messages until the client hangs up
						uint8_t lenBuf[4];
						asio::read(s, asio::buffer(lenBuf));
						uint32_t len = uint32_t(lenBuf[0]) << 24 | uint32_t(lenBuf[1]) << 16 | uint32_t(lenBuf[2]) << 8 | lenBuf[3];
						if (len == 0) continue;
						std::vector<uint8_t> body(len);
						asio::read(s, asio::buffer(body));
						if (body[0] == 2) {                      // interested -> unchoke
							uint8_t unchoke[5] = { 0, 0, 0, 1, 1 };
							asio::write(s, asio::buffer(unchoke));
							if (o.bitfieldAfterUnchoke) {        // ...and only now the bitfield
								auto bf = bitfieldMessage();
								if (!bf.empty()) asio::write(s, asio::buffer(bf));
							}
						}
						else if (body[0] == 6) {               // request -> piece
							if (o.chokeOnce && !chokedAlready) {
								chokedAlready = true;
								uint8_t chokeThenUnchoke[10] = { 0, 0, 0, 1, 0, 0, 0, 0, 1, 1 };
								asio::write(s, asio::buffer(chokeThenUnchoke));
								skipRequests = 2;                // the 2 other requests of the first round are dropped
								continue;
							}
							if (skipRequests > 0) { --skipRequests; continue; }
							if (o.delayMs > 0) std::this_thread::sleep_for(std::chrono::milliseconds(o.delayMs));
							auto rd = [&](size_t p) { return uint32_t(body[p]) << 24 | uint32_t(body[p + 1]) << 16 | uint32_t(body[p + 2]) << 8 | body[p + 3]; };
							uint32_t index = rd(1), begin = rd(5), length = rd(9);
							std::vector<uint8_t> out;
							put32(out, 9 + length);
							out.push_back(7);
							put32(out, index);
							put32(out, begin);
							for (uint32_t i = 0; i < length; ++i)
								out.push_back(uint8_t(dataAt(uint64_t(index) * m.pieceLength + begin + i) ^ (o.corrupt ? 1 : 0)));
							asio::write(s, asio::buffer(out));
							if (o.served) ++*o.served;
						}
					}
				}
				catch (...) {}                                 // the client closed the connection
			}
			});
	}

	// this builds a fake torrent from a size and a piece length: one file, with the right piece hashes
	inline MetaInfo makeTorrentOfSize(uint64_t totalLength, uint64_t pieceLength, const std::string& fileName) {
		MetaInfo m;
		m.infoHash.fill(0x11);
		m.pieceLength = pieceLength;
		m.totalLength = totalLength;
		m.files = { { fileName, totalLength } };
		for (uint64_t start = 0; start < totalLength; start += pieceLength) {
			uint64_t size = std::min<uint64_t>(pieceLength, totalLength - start);
			std::vector<uint8_t> data(size);
			for (uint64_t i = 0; i < size; ++i) data[i] = dataAt(start + i);
			m.pieceHashes.push_back(sha1(std::span<const uint8_t>(data)));
		}
		return m;
	}

	// this builds a small fake torrent: 2 pieces (the last one is short)
	inline MetaInfo makeFakeTorrent() { return makeTorrentOfSize(50000, 40000, "x/data.bin"); }

	// this builds a bigger fake torrent: 12 pieces of 2 blocks each (the last one is short)
	inline MetaInfo makeBigFakeTorrent() { return makeTorrentOfSize(380000, 32768, "x/big.bin"); }

} // namespace fake