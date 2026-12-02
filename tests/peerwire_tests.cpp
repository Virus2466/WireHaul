#include <asio.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include "PeerWire.hpp"

using namespace wirehaul;
using asio::ip::tcp;
namespace fs = std::filesystem;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"

static int g_total = 0, g_failed = 0;

#define CHECK(c) do { ++g_total; \
	if (c) std::cout << GREEN << g_total << " passed" << RESET << '\n'; \
	else { ++g_failed; std::cout << RED << g_total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

namespace {

	uint8_t dataAt(uint64_t pos) { return uint8_t(pos * 7 + 3); }

	void put32(std::vector<uint8_t>& v, uint32_t x) {
		v.push_back(uint8_t(x >> 24));
		v.push_back(uint8_t(x >> 16));
		v.push_back(uint8_t(x >> 8));
		v.push_back(uint8_t(x));
	}

	uint32_t read32(const uint8_t* p) {
		return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | uint32_t(p[3]);
	}

	void sendBitfield(tcp::socket& s, size_t bytes, uint8_t fillByte) {
		std::vector<uint8_t> bf = { 0, 0, 0, uint8_t(1 + bytes), 5 };
		bf.insert(bf.end(), bytes, fillByte);
		asio::write(s, asio::buffer(bf));
	}

	struct FakeOptions {
		int sessions = 1;
		int bitfieldByte = -1;            // -1 = send no bitfield
		bool corrupt = false;             // flip a bit so SHA-1 fails
		bool chokeOnce = false;
		bool bitfieldAfterUnchoke = false;
	};

	struct LocalServer {
		asio::io_context ctx;
		tcp::acceptor acc{ ctx, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0) };
		Peer peer() const { return Peer{ "127.0.0.1", acc.local_endpoint().port() }; }
	};

	std::thread startFakeSeeder(LocalServer& srv, const MetaInfo& m, FakeOptions o) {
		return std::thread([&srv, &m, o] {
			const size_t bfBytes = (m.pieceHashes.size() + 7) / 8;

			for (int n = 0; n < o.sessions; ++n) {
				tcp::socket s(srv.ctx);
				srv.acc.accept(s);
				try {
					HandShake in{};
					asio::read(s, asio::buffer(in));
					PeerId theirId{};
					theirId.fill('P');
					asio::write(s, asio::buffer(buildHandShake(m.infoHash, theirId)));

					if (o.bitfieldByte >= 0 && !o.bitfieldAfterUnchoke)
						sendBitfield(s, bfBytes, uint8_t(o.bitfieldByte));

					bool chokedAlready = false;
					int skipRequests = 0;

					for (;;) {
						uint8_t lenBuf[4];
						asio::read(s, asio::buffer(lenBuf));
						uint32_t len = read32(lenBuf);
						if (len == 0) continue;

						std::vector<uint8_t> body(len);
						asio::read(s, asio::buffer(body));

						if (body[0] == 2) { // interested
							uint8_t unchoke[5] = { 0, 0, 0, 1, 1 };
							asio::write(s, asio::buffer(unchoke));
							if (o.bitfieldByte >= 0 && o.bitfieldAfterUnchoke)
								sendBitfield(s, bfBytes, uint8_t(o.bitfieldByte));
						}
						else if (body[0] == 6) { // request -> piece
							if (o.chokeOnce && !chokedAlready) {
								chokedAlready = true;
								uint8_t chokeThenUnchoke[10] = { 0, 0, 0, 1, 0, 0, 0, 0, 1, 1 };
								asio::write(s, asio::buffer(chokeThenUnchoke));
								skipRequests = 2;
								continue;
							}
							if (skipRequests > 0) { --skipRequests; continue; }

							uint32_t index = read32(&body[1]);
							uint32_t begin = read32(&body[5]);
							uint32_t length = read32(&body[9]);

							std::vector<uint8_t> out;
							put32(out, 9 + length);
							out.push_back(7);
							put32(out, index);
							put32(out, begin);
							for (uint32_t i = 0; i < length; ++i) {
								uint8_t b = dataAt(uint64_t(index) * m.pieceLength + begin + i);
								out.push_back(o.corrupt ? uint8_t(b ^ 1) : b);
							}
							asio::write(s, asio::buffer(out));
						}
					}
				}
				catch (...) {} // client closed connection
			}
			});
	}

	std::thread startHandshakeOnlyPeer(LocalServer& srv, const Sha1Digest& hash, size_t bitfieldBytes) {
		return std::thread([&srv, hash, bitfieldBytes] {
			tcp::socket s(srv.ctx);
			srv.acc.accept(s);
			HandShake in{};
			asio::read(s, asio::buffer(in));
			PeerId theirId{};
			theirId.fill('P');
			asio::write(s, asio::buffer(buildHandShake(hash, theirId)));
			sendBitfield(s, bitfieldBytes, 0xFF);
			});
	}

	MetaInfo makeFakeTorrent() {
		MetaInfo m;
		m.infoHash.fill(0x11);
		m.pieceLength = 40000;
		m.totalLength = 50000;
		m.files = { { "x/data.bin", 50000 } };
		for (uint64_t start = 0; start < m.totalLength; start += m.pieceLength) {
			uint64_t size = std::min<uint64_t>(m.pieceLength, m.totalLength - start);
			std::vector<uint8_t> data(size);
			for (uint64_t i = 0; i < size; ++i) data[i] = dataAt(start + i);
			m.pieceHashes.push_back(sha1(std::span<const uint8_t>(data)));
		}
		return m;
	}

	struct CaseResult {
		size_t pieces = 0;
		size_t progressCalls = 0;
		std::string error;
		std::vector<bool> have;
		std::vector<uint8_t> piece0, piece1;
	};

	CaseResult runDownloadCase(const MetaInfo& t, FakeOptions opts, std::vector<bool> have) {
		static std::atomic<int> counter{ 0 };
		fs::path dir = fs::temp_directory_path() / ("wirehaul_peerwire_test_" + std::to_string(++counter));
		std::error_code ec;
		fs::remove_all(dir, ec);

		CaseResult r;
		{
			Storage st(t, dir);
			LocalServer srv;
			PeerId me{}; me.fill('M');
			auto fake = startFakeSeeder(srv, t, opts);
			try {
				r.pieces = downloadFromPeer(srv.peer(), t, me, st, have,
					[&](uint32_t, size_t, size_t) { ++r.progressCalls; });
			}
			catch (const std::exception& e) { r.error = e.what(); }
			fake.join();
			r.piece0 = st.readPiece(0);
			r.piece1 = st.readPiece(1);
		}
		r.have = have;
		fs::remove_all(dir, ec);
		return r;
	}

	void testHandshakeAndBitfield(const Sha1Digest& hash, const PeerId& me) {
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

		// 10 pieces, bits 1111 0000 11xx xxxx -> 6 pieces
		CHECK(countPieces({ 0xF0, 0xC0 }, 10) == 6);
	}

	void testPeerSession(const Sha1Digest& hash, const PeerId& me) {
		MetaInfo m;
		m.infoHash = hash;
		m.pieceHashes.resize(16); // 2-byte bitfield

		{
			LocalServer srv;
			auto fake = startHandshakeOnlyPeer(srv, hash, 2);
			try {
				auto r = runPeerSession(srv.peer(), m, me);
				CHECK(r.remotePeerId[0] == 'P');
				CHECK(r.bitfield.size() == 2);
				CHECK(countPieces(r.bitfield, 16) == 16);
			}
			catch (const std::exception& e) {
				std::cout << RED << "session threw: " << e.what() << RESET << '\n';
				++g_failed;
			}
			fake.join();
		}

		// wrong bitfield size must be rejected
		{
			LocalServer srv;
			auto fake = startHandshakeOnlyPeer(srv, hash, 5);
			bool rejected = false;
			try { runPeerSession(srv.peer(), m, me); }
			catch (const std::exception&) { rejected = true; }
			CHECK(rejected);
			fake.join();
		}
	}

	void testDownloadPiece(const MetaInfo& t, const PeerId& me) {
		{
			LocalServer srv;
			FakeOptions three; three.sessions = 3;
			auto fake = startFakeSeeder(srv, t, three);

			try {
				auto p0 = downloadPiece(srv.peer(), t, me, 0);
				CHECK(p0.size() == 40000);
				CHECK(p0[0] == dataAt(0) && p0[12345] == dataAt(12345) && p0[39999] == dataAt(39999));

				auto p1 = downloadPiece(srv.peer(), t, me, 1);
				CHECK(p1.size() == 10000);
				CHECK(p1[0] == dataAt(40000) && p1[9999] == dataAt(49999));
			}
			catch (const std::exception& e) {
				std::cout << RED << "download threw: " << e.what() << RESET << '\n';
				++g_failed;
			}

			bool badIndex = false;
			try { downloadPiece(srv.peer(), t, me, 5); }
			catch (const std::exception&) { badIndex = true; }
			CHECK(badIndex);

			MetaInfo wrong = t;
			wrong.pieceHashes[0][0] ^= 1;
			bool badHash = false;
			try { downloadPiece(srv.peer(), wrong, me, 0); }
			catch (const std::exception& e) { badHash = std::string(e.what()).find("SHA-1") != std::string::npos; }
			CHECK(badHash);

			fake.join();
		}

		// peer reports it does not have the piece
		{
			LocalServer srv;
			FakeOptions none; none.bitfieldByte = 0x00;
			auto fake = startFakeSeeder(srv, t, none);
			std::string why;
			try { downloadPiece(srv.peer(), t, me, 0); }
			catch (const std::exception& e) { why = e.what(); }
			CHECK(why.find("does not have this piece") != std::string::npos);
			CHECK(why.find("[while waiting for the peer to unchoke us]") != std::string::npos);
			fake.join();
		}
	}

	void testDownloadFromPeer(const MetaInfo& t) {
		FakeOptions all; all.bitfieldByte = 0xC0;

		// download all pieces
		auto r1 = runDownloadCase(t, all, { false, false });
		CHECK(r1.error.empty());
		CHECK(r1.pieces == 2 && r1.progressCalls == 2);
		CHECK(r1.have[0] && r1.have[1]);
		CHECK(r1.piece0[12345] == dataAt(12345) && r1.piece1[9999] == dataAt(49999));

		// peer only has piece 1 (0x40)
		FakeOptions onlyOne; onlyOne.bitfieldByte = 0x40;
		auto r2 = runDownloadCase(t, onlyOne, { false, false });
		CHECK(r2.error.empty() && r2.pieces == 1);
		CHECK(!r2.have[0] && r2.have[1]);

		// skip piece we already have
		auto r3 = runDownloadCase(t, all, { true, false });
		CHECK(r3.error.empty() && r3.pieces == 1 && r3.progressCalls == 1);

		// peer has 0 pieces
		FakeOptions empty; empty.bitfieldByte = 0x00;
		auto r4 = runDownloadCase(t, empty, { false, false });
		CHECK(r4.error.find("peer has nothing we need (it has 0 of 2 pieces)") != std::string::npos);


		// a bitfield with unused bits set (0xFF for only 2 pieces) is refused
		FakeOptions spare; spare.bitfieldByte = 0xFF;
		auto r4a = runDownloadCase(t, spare, { false, false });
		CHECK(r4a.error.find("unused bits are set") != std::string::npos);

		// peer unchokes before sending bitfield
		FakeOptions late = all; late.bitfieldAfterUnchoke = true;
		auto r4b = runDownloadCase(t, late, { false, false });
		CHECK(r4b.error.empty() && r4b.pieces == 2);

		// corrupt data dropped after retries
		FakeOptions bad = all; bad.corrupt = true;
		auto r5 = runDownloadCase(t, bad, { false, false });
		CHECK(r5.error.find("keeps sending bad data") != std::string::npos);
		CHECK(!r5.have[0] && !r5.have[1]);

		// peer chokes once mid-piece
		FakeOptions choky = all; choky.chokeOnce = true;
		auto r6 = runDownloadCase(t, choky, { false, false });
		CHECK(r6.error.empty() && r6.pieces == 2);
		CHECK(r6.piece0[39999] == dataAt(39999) && r6.piece1[0] == dataAt(40000));
	}

} // namespace

int main() {
	Sha1Digest hash{}; hash.fill(0x11);
	PeerId me{}; me.fill('M');
	MetaInfo t = makeFakeTorrent();

	testHandshakeAndBitfield(hash, me);
	testPeerSession(hash, me);
	testDownloadPiece(t, me);
	testDownloadFromPeer(t);

	if (g_failed) std::cout << RED << g_failed << " of " << g_total << " tests FAILED" << RESET << '\n';
	else          std::cout << GREEN << "all " << g_total << " tests passed" << RESET << '\n';
	return g_failed;
}