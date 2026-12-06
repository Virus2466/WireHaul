#include <chrono>
#include <filesystem>
#include <iostream>
#include <memory>
#include "FakePeers.hpp"
#include "PeerWire.hpp"

using namespace wirehaul;
using namespace fake;
namespace fs = std::filesystem;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"
static int total = 0, failed = 0;
#define CHECK(c) do { ++total; \
	if (c) std::cout << GREEN << total << " passed" << RESET << '\n'; \
	else { ++failed; std::cout << RED << total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

// one fake peer that is running on this computer during a test
struct RunningPeer {
	std::atomic<int> served{ 0 };            // how many blocks it has sent
	FakeOptions options;
	asio::io_context ctx;
	std::unique_ptr<tcp::acceptor> acceptor;
	std::thread thread;
	Peer peer;
};

// how a swarm test should run
struct SwarmSetup {
	std::vector<FakeOptions> peers;          // the fake peers, in the order they are given to the downloader
	bool addDeadPeer = false;                // put a peer first that refuses connections
	bool addDuplicate = false;               // give the first peer twice in the list
	size_t maxConnections = 8;
	bool stopAfterFirstPiece = false;        // act like the user pressed Ctrl+C after the first saved piece
};

// what happened in a swarm test
struct SwarmResult {
	size_t pieces = 0;                       // how many pieces the call saved
	std::vector<PeerReport> reports;         // one report for every peer we finished with
	std::vector<int> served;                 // blocks sent by each fake peer
	std::vector<bool> have;                  // pieces we have at the end
	bool dataOk = false;                     // every piece we have on disk holds the right bytes
	double seconds = 0;                      // how long the download took
};

// this runs a whole multi-peer download against fake peers on this computer
static SwarmResult runSwarmCase(const MetaInfo& t, SwarmSetup setup) {
	static std::atomic<int> counter{ 0 };
	fs::path dir = fs::temp_directory_path() / ("wirehaul_swarm_test_" + std::to_string(++counter));
	std::error_code ec;
	fs::remove_all(dir, ec);

	SwarmResult r;
	{
		Storage storage(t, dir);
		PeerId me{}; me.fill('M');

		// start the fake peers
		std::vector<std::unique_ptr<RunningPeer>> fakes;
		std::vector<Peer> list;
		for (const auto& opts : setup.peers) {
			auto fp = std::make_unique<RunningPeer>();
			fp->options = opts;
			fp->options.served = &fp->served;
			fp->acceptor = std::make_unique<tcp::acceptor>(fp->ctx, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
			fp->peer = Peer{ "127.0.0.1", fp->acceptor->local_endpoint().port() };
			fp->thread = startFakeSeeder(fp->ctx, *fp->acceptor, t, fp->options);
			list.push_back(fp->peer);
			fakes.push_back(std::move(fp));
		}
		if (setup.addDuplicate) list.push_back(list.front());
		if (setup.addDeadPeer) {                             // a port where nobody is listening
			asio::io_context deadCtx;
			tcp::acceptor dead(deadCtx, tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
			Peer deadPeer{ "127.0.0.1", dead.local_endpoint().port() };
			dead.close();
			list.insert(list.begin(), deadPeer);
		}

		std::vector<bool> have(t.pieceHashes.size(), false);
		bool stop = false;
		auto start = std::chrono::steady_clock::now();
		r.pieces = downloadFromPeers(list, t, me, storage, have,
			[&](uint32_t, size_t, size_t) { if (setup.stopAfterFirstPiece) stop = true; },
			[&](const PeerReport& rep) { r.reports.push_back(rep); },
			[&]() { return stop; },
			setup.maxConnections);
		r.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
		r.have = have;

		// every piece we say we have must really be on disk, with the right bytes
		r.dataOk = true;
		for (uint32_t i = 0; i < have.size(); ++i) {
			if (!have[i]) continue;
			auto data = storage.readPiece(i);
			for (uint64_t k = 0; k < data.size(); ++k)
				if (data[k] != dataAt(uint64_t(i) * t.pieceLength + k)) r.dataOk = false;
		}

		// a fake peer that never got a visitor is still waiting for one: knock on its door so its thread can finish
		for (auto& fp : fakes) {
			r.served.push_back(fp->served);
			asio::io_context knockCtx;
			tcp::socket knock(knockCtx);
			asio::error_code ignore;
			knock.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), fp->peer.port), ignore);
		}
		for (auto& fp : fakes) fp->thread.join();
	}
	fs::remove_all(dir, ec);
	return r;
}

// this counts how many of the reports have an error text that contains `text`
static int errorsContaining(const SwarmResult& r, const std::string& text) {
	int n = 0;
	for (const auto& rep : r.reports) if (rep.error.find(text) != std::string::npos) ++n;
	return n;
}

// this says if every piece is marked as ours
static bool allHave(const SwarmResult& r) {
	for (bool b : r.have) if (!b) return false;
	return true;
}

int main() {
	MetaInfo big = makeBigFakeTorrent();                     // 12 pieces, 2 blocks each
	FakeOptions full;
	full.bitfield = { 0xFF, 0xF0 };                          // pieces 0 to 11 (the unused bits at the end stay zero)
	full.delayMs = 15;                                       // slow enough that two peers really work side by side

	// two full peers share the work: the torrent is complete, and both of them sent blocks
	SwarmSetup two; two.peers = { full, full };
	auto r1 = runSwarmCase(big, two);
	CHECK(allHave(r1) && r1.dataOk && r1.pieces == 12);
	CHECK(r1.served.size() == 2 && r1.served[0] > 0 && r1.served[1] > 0);
	CHECK(r1.reports.size() == 2 && r1.reports[0].pieces + r1.reports[1].pieces == 12);
	CHECK(r1.reports[0].error.empty() && r1.reports[1].error.empty());

	// each peer has only half of the pieces, so we need both of them
	FakeOptions firstHalf = full;  firstHalf.bitfield = { 0xFC, 0x00 };    // pieces 0 to 5
	FakeOptions secondHalf = full; secondHalf.bitfield = { 0x03, 0xF0 };   // pieces 6 to 11
	SwarmSetup halves; halves.peers = { firstHalf, secondHalf };
	auto r2 = runSwarmCase(big, halves);
	CHECK(allHave(r2) && r2.dataOk && r2.pieces == 12);
	CHECK(r2.served[0] > 0 && r2.served[1] > 0);

	// a peer that refuses connections is reported, and the good peer still finishes the job
	SwarmSetup dead; dead.peers = { full }; dead.addDeadPeer = true;
	auto r3 = runSwarmCase(big, dead);
	CHECK(allHave(r3) && r3.dataOk);
	CHECK(r3.reports.size() == 2);
	CHECK(errorsContaining(r3, "[while connecting]") == 1);

	// a peer that sends wrong data is dropped, and its pieces are fetched from the good peer
	FakeOptions liar = full; liar.corrupt = true;
	SwarmSetup withLiar; withLiar.peers = { liar, full };
	auto r4 = runSwarmCase(big, withLiar);
	CHECK(allHave(r4) && r4.dataOk && r4.pieces == 12);
	CHECK(errorsContaining(r4, "keeps sending bad data") == 1);

	// with only one connection allowed, the second peer is never needed
	SwarmSetup one; one.peers = { full, full }; one.maxConnections = 1;
	auto r5 = runSwarmCase(big, one);
	CHECK(allHave(r5) && r5.dataOk);
	CHECK(r5.reports.size() == 1 && r5.served[1] == 0);

	// the same peer twice in the list is only used once
	SwarmSetup twice; twice.peers = { full }; twice.addDuplicate = true;
	auto r6 = runSwarmCase(big, twice);
	CHECK(allHave(r6) && r6.reports.size() == 1);

	// a tiny torrent: only 2 pieces, so the "endgame" is on from the start and peers may fetch the same piece
	MetaInfo tiny = makeFakeTorrent();
	FakeOptions tinyFull; tinyFull.bitfield = { 0xC0 };
	SwarmSetup tinyTwo; tinyTwo.peers = { tinyFull, tinyFull };
	auto r7 = runSwarmCase(tiny, tinyTwo);
	CHECK(allHave(r7) && r7.dataOk);

	// Ctrl+C: after the first saved piece we stop quickly (the peers are slow, so the torrent is not finished)
	FakeOptions slow = full; slow.delayMs = 150;
	SwarmSetup stopping; stopping.peers = { slow, slow }; stopping.stopAfterFirstPiece = true;
	auto r8 = runSwarmCase(big, stopping);
	CHECK(r8.seconds < 3.0);
	CHECK(!allHave(r8) && r8.pieces >= 1 && r8.dataOk);

	// nothing to do: a torrent we already have completely does not even connect, and a wrong-sized list is refused
	{
		std::vector<bool> allDone(12, true);
		fs::path dir = fs::temp_directory_path() / "wirehaul_swarm_idle";
		std::error_code ec; fs::remove_all(dir, ec);
		Storage st(big, dir);
		PeerId me{}; me.fill('M');
		size_t saved = downloadFromPeers({ Peer{ "127.0.0.1", 1 } }, big, me, st, allDone, nullptr, nullptr, nullptr, 4);
		CHECK(saved == 0);
		bool refused = false;
		std::vector<bool> wrongSize(3, false);
		try { downloadFromPeers({}, big, me, st, wrongSize, nullptr, nullptr, nullptr, 4); }
		catch (const std::exception&) { refused = true; }
		CHECK(refused);
		fs::remove_all(dir, ec);
	}

	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}