#include <asio.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <thread>
#include "FakePeers.hpp"
#include "PeerWire.hpp"

using namespace wirehaul;
using namespace fake;
using asio::ip::tcp;
namespace fs = std::filesystem;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"
static int total = 0, failed = 0;
#define CHECK(c) do { ++total; \
	if (c) std::cout << GREEN << total << " passed" << RESET << '\n'; \
	else { ++failed; std::cout << RED << total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

// this starts a fake peer on this computer: it answers the hello and then sends a bitfield (used by the first tests)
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

// what happened in one download test
struct CaseResult {
	size_t pieces = 0;               // how many pieces the peer gave us
	size_t progressCalls = 0;        // how many times the progress function was called
	std::string error;               // empty if all went well
	std::vector<bool> have;          // which pieces we have at the end
	std::vector<uint8_t> piece0, piece1;   // what is on disk for each piece
};

// this runs one whole download against a fake seeder, saving into a fresh temp folder
static CaseResult runDownloadCase(const MetaInfo& t, FakeOptions opts, std::vector<bool> have) {
	static std::atomic<int> counter{ 0 };
	fs::path dir = fs::temp_directory_path() / ("wirehaul_peerwire_test_" + std::to_string(++counter));
	std::error_code ec;
	fs::remove_all(dir, ec);

	CaseResult r;
	{
		Storage st(t, dir);
		asio::io_context ctx;
		tcp::acceptor acc(ctx, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
		Peer seeder{ "127.0.0.1", acc.local_endpoint().port() };
		PeerId me{}; me.fill('M');
		auto fake = startFakeSeeder(ctx, acc, t, opts);
		try {
			r.pieces = downloadFromPeer(seeder, t, me, st, have, [&](uint32_t, size_t, size_t) { ++r.progressCalls; });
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

	// single piece download from a fake seeder (no bitfield sent: we simply try)
	MetaInfo t = makeFakeTorrent();
	asio::io_context ctx3;
	tcp::acceptor acc3(ctx3, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
	Peer seeder{ "127.0.0.1", acc3.local_endpoint().port() };
	FakeOptions three; three.sessions = 3;
	auto fake3 = startFakeSeeder(ctx3, acc3, t, three);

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

	// a peer that says it does NOT have the piece must be refused, with a clear message
	asio::io_context ctx5;
	tcp::acceptor acc5(ctx5, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
	Peer seeder5{ "127.0.0.1", acc5.local_endpoint().port() };
	FakeOptions none; none.bitfieldByte = 0x00;
	auto fake5 = startFakeSeeder(ctx5, acc5, t, none);
	std::string why;
	try { downloadPiece(seeder5, t, me, 0); }
	catch (const std::exception& e) { why = e.what(); }
	CHECK(why.find("does not have this piece") != std::string::npos);
	CHECK(why.find("[while waiting for the peer to unchoke us]") != std::string::npos);
	fake5.join();

	// whole download: every piece from one peer, saved to disk
	FakeOptions all; all.bitfieldByte = 0xC0;     // 2 pieces: the top two bits, the unused bits stay zero
	auto r1 = runDownloadCase(t, all, { false, false });
	CHECK(r1.error.empty());
	CHECK(r1.pieces == 2 && r1.progressCalls == 2);
	CHECK(r1.have[0] && r1.have[1]);
	CHECK(r1.piece0[12345] == dataAt(12345) && r1.piece1[9999] == dataAt(49999));

	// the peer only has piece 1 (bit 0x40): we get just that one
	FakeOptions onlyOne; onlyOne.bitfieldByte = 0x40;
	auto r2 = runDownloadCase(t, onlyOne, { false, false });
	CHECK(r2.error.empty() && r2.pieces == 1);
	CHECK(!r2.have[0] && r2.have[1]);

	// we already have piece 0: it is skipped
	auto r3 = runDownloadCase(t, all, { true, false });
	CHECK(r3.error.empty() && r3.pieces == 1 && r3.progressCalls == 1);

	// a peer whose bitfield is empty has nothing for us: we say so instead of quietly returning 0
	FakeOptions empty; empty.bitfieldByte = 0x00;
	auto r4 = runDownloadCase(t, empty, { false, false });
	CHECK(r4.error.find("peer has nothing we need (it has 0 of 2 pieces)") != std::string::npos);

	// a bitfield with unused bits set (0xFF for only 2 pieces) is refused
	FakeOptions spare; spare.bitfieldByte = 0xFF;
	auto r4a = runDownloadCase(t, spare, { false, false });
	CHECK(r4a.error.find("unused bits are set") != std::string::npos);

	// a peer that unchokes us BEFORE it sends its bitfield must still work
	FakeOptions late = all; late.bitfieldAfterUnchoke = true;
	auto r4b = runDownloadCase(t, late, { false, false });
	CHECK(r4b.error.empty() && r4b.pieces == 2);

	// a peer that sends wrong data is dropped after a few tries, and nothing is marked as done
	FakeOptions bad = all; bad.corrupt = true;
	auto r5 = runDownloadCase(t, bad, { false, false });
	CHECK(r5.error.find("keeps sending bad data") != std::string::npos);
	CHECK(!r5.have[0] && !r5.have[1]);

	// a peer that chokes us once: we wait for the unchoke and ask again
	FakeOptions choky = all; choky.chokeOnce = true;
	auto r6 = runDownloadCase(t, choky, { false, false });
	CHECK(r6.error.empty() && r6.pieces == 2);
	CHECK(r6.piece0[39999] == dataAt(39999) && r6.piece1[0] == dataAt(40000));

	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}