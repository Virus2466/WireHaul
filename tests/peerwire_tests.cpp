#include <asio.hpp>
#include <iostream>
#include <thread>
#include "PeerWire.hpp"

using namespace wirehaul;
using asio::ip::tcp;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"
static int total = 0, failed = 0;

#define CHECK(c) do { ++total; \
	if (c) std::cout << GREEN << total << " passed" << RESET << '\n'; \
	else { ++failed; std::cout << RED << total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

// this gives the byte that sits at a given position of our fake torrent's data
static uint8_t dataAt(uint64_t pos) { return uint8_t(pos * 7 + 3); }

// this writes a number as 4 bytes (big-endian) at the end of a list
static void put32(std::vector<uint8_t>& v, uint32_t x) {
	v.push_back(uint8_t(x >> 24)); v.push_back(uint8_t(x >> 16)); v.push_back(uint8_t(x >> 8)); v.push_back(uint8_t(x));
}


static std::thread startFakePeer(asio::io_context& ctx, tcp::acceptor& acc, const Sha1Digest& hash, size_t bitfieldBytes) {
	return std::thread([&ctx, &acc, hash, bitfieldBytes] {
		tcp::socket s(ctx);
		acc.accept(s);
		HandShake in{};
		asio::read(s, asio::buffer(in));
		PeerId theirId{};
		theirId.fill('P');
		asio::write(s, asio::buffer(buildHandShake(hash, theirId)));
		std::vector<uint8_t> msg = { 0, 0, 0, uint8_t(1 + bitfieldBytes), 5 };   // length, id 5 = bitfield
		msg.insert(msg.end(), bitfieldBytes, 0xFF);
		asio::write(s, asio::buffer(msg));
		});
}


static std::thread startFakeSeeder(asio::io_context& ctx, tcp::acceptor& acc, const MetaInfo& m, int sessions) {
	return std::thread([&ctx, &acc, &m, sessions] {
		for (int n = 0; n < sessions; ++n) {
			tcp::socket s(ctx);
			acc.accept(s);
			try {
				HandShake in{};
				asio::read(s, asio::buffer(in));
				PeerId theirId{};
				theirId.fill('P');
				asio::write(s, asio::buffer(buildHandShake(m.infoHash, theirId)));
				for (;;) {                                   
					uint8_t lenBuf[4];
					asio::read(s, asio::buffer(lenBuf));
					uint32_t len = uint32_t(lenBuf[0]) << 24 | uint32_t(lenBuf[1]) << 16 | uint32_t(lenBuf[2]) << 8 | lenBuf[3];
					if (len == 0) continue;
					std::vector<uint8_t> body(len);
					asio::read(s, asio::buffer(body));
					if (body[0] == 2) {                      
						uint8_t unchoke[5] = { 0, 0, 0, 1, 1 };
						asio::write(s, asio::buffer(unchoke));
					}
					else if (body[0] == 6) {               
						auto rd = [&](size_t o) { return uint32_t(body[o]) << 24 | uint32_t(body[o + 1]) << 16 | uint32_t(body[o + 2]) << 8 | body[o + 3]; };
						uint32_t index = rd(1), begin = rd(5), length = rd(9);
						std::vector<uint8_t> out;
						put32(out, 9 + length);
						out.push_back(7);
						put32(out, index);
						put32(out, begin);
						for (uint32_t i = 0; i < length; ++i) out.push_back(dataAt(uint64_t(index) * m.pieceLength + begin + i));
						asio::write(s, asio::buffer(out));
					}
				}
			}
			catch (...) {}                                 
		}
		});
}

// this builds a fake torrent: 50000 bytes, pieces of 40000 bytes (so the last piece is only 10000)
static MetaInfo makeFakeTorrent() {
	MetaInfo m;
	m.infoHash.fill(0x11);
	m.pieceLength = 40000;
	m.totalLength = 50000;
	for (uint64_t start = 0; start < m.totalLength; start += m.pieceLength) {
		uint64_t size = std::min<uint64_t>(m.pieceLength, m.totalLength - start);
		std::vector<uint8_t> data(size);
		for (uint64_t i = 0; i < size; ++i) data[i] = dataAt(start + i);
		m.pieceHashes.push_back(sha1(std::span<const uint8_t>(data)));
	}
	return m;
}

int main() {
	Sha1Digest hash{}; hash.fill(0x11);
	PeerId me{}; me.fill('M');

	// hello message layout
	HandShake h = buildHandShake(hash, me);
	CHECK(h[0] == 19);
	CHECK(h[1] == 'B' && h[19] == 'l');
	CHECK(h[28] == 0x11 && h[47] == 0x11);
	CHECK(h[48] == 'M' && h[67] == 'M');
	CHECK(parseHandshake(h, hash).has_value());
	Sha1Digest other{}; other.fill(0x22);
	CHECK(!parseHandshake(h, other).has_value());
	h[5] = 'X';
	CHECK(!parseHandshake(h, hash).has_value());

	// bitfield counting: 10 pieces, bits 1111 0000 11xx xxxx -> 6 pieces
	CHECK(countPieces({ 0xF0, 0xC0 }, 10) == 6);

	// full talk with a fake peer on this computer
	asio::io_context ctx;
	tcp::acceptor acc(ctx, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
	uint16_t port = acc.local_endpoint().port();

	MetaInfo m;
	m.infoHash = hash;
	m.pieceHashes.resize(16);                    // 16 pieces -> bitfield is 2 bytes
	auto fake = startFakePeer(ctx, acc, hash, 2);
	try {
		auto r = runPeerSession(Peer{ "127.0.0.1", port }, m, me);
		CHECK(r.remotePeerId[0] == 'P');
		CHECK(r.bitfield.size() == 2);
		CHECK(countPieces(r.bitfield, 16) == 16);
	}
	catch (const std::exception& e) { std::cout << RED << "session threw: " << e.what() << RESET << '\n'; ++failed; }
	fake.join();

	// a peer that sends the wrong size bitfield must be rejected
	asio::io_context ctx2;
	tcp::acceptor acc2(ctx2, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
	auto fake2 = startFakePeer(ctx2, acc2, hash, 5);
	bool rejected = false;
	try { runPeerSession(Peer{ "127.0.0.1", acc2.local_endpoint().port() }, m, me); }
	catch (const std::exception&) { rejected = true; }
	CHECK(rejected);
	fake2.join();

	// piece download from a fake seeder
	MetaInfo t = makeFakeTorrent();
	asio::io_context ctx3;
	tcp::acceptor acc3(ctx3, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
	Peer seeder{ "127.0.0.1", acc3.local_endpoint().port() };
	auto fake3 = startFakeSeeder(ctx3, acc3, t, 3);

	try {
		auto p0 = downloadPiece(seeder, t, me, 0);               // a full piece (3 blocks)
		CHECK(p0.size() == 40000);
		CHECK(p0[0] == dataAt(0) && p0[12345] == dataAt(12345) && p0[39999] == dataAt(39999));

		auto p1 = downloadPiece(seeder, t, me, 1);               // the short last piece (1 block)
		CHECK(p1.size() == 10000);
		CHECK(p1[0] == dataAt(40000) && p1[9999] == dataAt(49999));
	}
	catch (const std::exception& e) { std::cout << RED << "download threw: " << e.what() << RESET << '\n'; ++failed; }

	bool badIndex = false;                                       // a piece that does not exist
	try { downloadPiece(seeder, t, me, 5); }
	catch (const std::exception&) { badIndex = true; }
	CHECK(badIndex);

	MetaInfo wrong = t;                                          // a wrong hash must be caught
	wrong.pieceHashes[0][0] ^= 1;
	bool badHash = false;
	try { downloadPiece(seeder, wrong, me, 0); }
	catch (const std::exception& e) { badHash = std::string(e.what()).find("SHA-1") != std::string::npos; }
	CHECK(badHash);
	fake3.join();

	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}