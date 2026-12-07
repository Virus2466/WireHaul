#include <asio.hpp>
#include <atomic>
#include <iostream>
#include <string>
#include <thread>


#include "UdpTracker.hpp"

using namespace wirehaul;
using asio::ip::udp;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"
static int total = 0, failed = 0;
#define CHECK(c) do { ++total; \
	if (c) std::cout << GREEN << total << " passed" << RESET << '\n'; \
	else { ++failed; std::cout << RED << total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

// ---- small helpers to read and write the big-endian numbers of the UDP protocol ----

// this writes a number as 4 bytes (big-endian) at the end of a list
static void put32(std::vector<uint8_t>& v, uint32_t x) { for (int s = 24; s >= 0; s -= 8) v.push_back(uint8_t(x >> s)); }

// this writes a number as 8 bytes (big-endian) at the end of a list
static void put64(std::vector<uint8_t>& v, uint64_t x) { for (int s = 56; s >= 0; s -= 8) v.push_back(uint8_t(x >> s)); }

// this reads 4 bytes (big-endian) as a number
static uint32_t get32(const uint8_t* p) { return uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 | p[3]; }

// this says if parsing throws an error whose text contains `text`
template <class F> static bool throwsWith(F f, const std::string& text) {
	try { f(); }
	catch (const std::exception& e) { return std::string(e.what()).find(text) != std::string::npos; }
	return false;
}

// this builds an announce answer: action 1, transaction id, interval, leechers, seeders, then the peers (6 bytes each)
static std::vector<uint8_t> announceAnswer(uint32_t tx, uint32_t interval, int peerCount) {
	std::vector<uint8_t> a;
	put32(a, 1); put32(a, tx); put32(a, interval); put32(a, 3); put32(a, 5);
	for (int k = 0; k < peerCount; ++k) { a.push_back(10); a.push_back(0); a.push_back(0); a.push_back(uint8_t(k + 1)); a.push_back(uint8_t((6000 + k) >> 8)); a.push_back(uint8_t(6000 + k)); }
	return a;
}

// how the fake tracker should behave
struct FakeTrackerOptions {
	int dropFirstConnects = 0;       // ignore this many connect requests (like lost packets)
	bool staleReplyFirst = false;    // before the real connect answer, send one for a different question
	bool neverAnswer = false;
	bool errorReply = false;         // answer the announce with an error message
	bool shortReply = false;         // answer the announce with a packet that is too short
	int peerCount = 2;
};

// a tracker that runs on this computer, answers with the UDP protocol, and remembers what it was asked
struct FakeTracker {
	static constexpr uint64_t kConnectionId = 0x1122334455667788ULL;

	asio::io_context ctx;
	udp::socket sock{ ctx, udp::endpoint(asio::ip::make_address("127.0.0.1"), 0) };
	std::thread thread;
	std::atomic<int> connectRequests{ 0 }, announceRequests{ 0 };
	std::vector<uint8_t> lastAnnounce;          // read it only after stop()
	FakeTrackerOptions options;

	// this starts answering packets
	explicit FakeTracker(FakeTrackerOptions o) : options(o) {
		thread = std::thread([this] { run(); });
	}

	// this gives the url of this tracker
	std::string url() const { return "udp://127.0.0.1:" + std::to_string(sock.local_endpoint().port()) + "/announce"; }

	// this stops the tracker (a one-byte packet is its "goodbye")
	void stop() {
		asio::io_context c;
		udp::socket s(c, udp::v4());
		uint8_t bye = 0;
		s.send_to(asio::buffer(&bye, 1), sock.local_endpoint());
		if (thread.joinable()) thread.join();
	}

	~FakeTracker() { stop(); }

	// this reads packets and answers them, until the goodbye packet comes
	void run() {
		int toDrop = options.dropFirstConnects;
		for (;;) {
			udp::endpoint from;
			std::vector<uint8_t> buf(2048);
			size_t n = sock.receive_from(asio::buffer(buf), from);
			if (n == 1) return;
			if (options.neverAnswer || n < 16) continue;

			uint32_t action = get32(buf.data() + 8), tx = get32(buf.data() + 12);
			std::vector<uint8_t> reply;
			if (action == 0 && n == 16) {                       // connect request
				++connectRequests;
				if (toDrop > 0) { --toDrop; continue; }
				if (options.staleReplyFirst) {                  // an answer to a different question comes first
					std::vector<uint8_t> stale;
					put32(stale, 0); put32(stale, tx ^ 0xFFFF); put64(stale, 999);
					sock.send_to(asio::buffer(stale), from);
				}
				put32(reply, 0); put32(reply, tx); put64(reply, kConnectionId);
			}
			else if (action == 1 && n == 98) {                // announce request
				++announceRequests;
				lastAnnounce = std::vector<uint8_t>(buf.begin(), buf.begin() + n);
				if (options.errorReply) { put32(reply, 3); put32(reply, tx); for (char c : std::string("no such torrent")) reply.push_back(uint8_t(c)); }
				else if (options.shortReply) { put32(reply, 1); put32(reply, tx); put32(reply, 1800); }
				else reply = announceAnswer(tx, 1800, options.peerCount);
			}
			else continue;
			sock.send_to(asio::buffer(reply), from);
		}
	}
};

int main() {
	MetaInfo m;
	m.infoHash.fill(0xAB);
	AnnounceParams p;
	p.peerId.fill('P');
	p.port = 6881;
	p.left = 12345;
	p.downloaded = 11;
	p.uploaded = 22;
	p.event = AnnounceEvent::Started;
	UdpSetting fast{ 150, 3 };                                  // short waits, so the tests are quick

	// ---- addresses ----
	auto a1 = parseUdpTrackerUrl("udp://tracker.example.org:1337/announce");
	CHECK(a1 && a1->host == "tracker.example.org" && a1->port == "1337");
	auto a2 = parseUdpTrackerUrl("udp://10.0.0.5:80");
	CHECK(a2 && a2->host == "10.0.0.5" && a2->port == "80");
	CHECK(!parseUdpTrackerUrl("http://tracker.example.org:80/announce"));
	CHECK(!parseUdpTrackerUrl("udp://tracker.example.org/announce"));          // no port
	CHECK(!parseUdpTrackerUrl("udp://tracker.example.org:0/announce"));        // port 0 is not usable
	CHECK(!parseUdpTrackerUrl("udp://tracker.example.org:99999/announce"));
	CHECK(!parseUdpTrackerUrl("udp://tracker.example.org:abc/announce"));
	CHECK(!parseUdpTrackerUrl("udp://[::1]:80/announce"));                     // IPv6 is not supported
	CHECK(!parseUdpTrackerUrl("udp://:80/announce"));                          // no host

	// ---- the connect packet ----
	auto c = buildUdpConnectRequest(0xAABBCCDD);
	CHECK(c.size() == 16);
	CHECK(c[0] == 0x00 && c[1] == 0x00 && c[2] == 0x04 && c[3] == 0x17 && c[4] == 0x27 && c[5] == 0x10 && c[6] == 0x19 && c[7] == 0x80);
	CHECK(get32(c.data() + 8) == 0 && get32(c.data() + 12) == 0xAABBCCDD);

	std::vector<uint8_t> good; put32(good, 0); put32(good, 7); put64(good, 0x0102030405060708ULL);
	CHECK(parseUdpConnectResponse(good, 7) == 0x0102030405060708ULL);
	CHECK(throwsWith([&] { parseUdpConnectResponse(good, 8); }, "not the answer"));            // different transaction
	CHECK(throwsWith([&] { parseUdpConnectResponse(std::vector<uint8_t>(good.begin(), good.begin() + 10), 7); }, "too short"));
	std::vector<uint8_t> err; put32(err, 3); put32(err, 7); for (char ch : std::string("go away")) err.push_back(uint8_t(ch));
	CHECK(throwsWith([&] { parseUdpConnectResponse(err, 7); }, "go away"));

	// ---- the announce packet ----
	auto req = buildUdpAnnounceRequest(0x1122334455667788ULL, 55, 77, m, p);
	CHECK(req.size() == 98);
	CHECK(get32(req.data()) == 0x11223344 && get32(req.data() + 4) == 0x55667788);           // connection id
	CHECK(get32(req.data() + 8) == 1 && get32(req.data() + 12) == 55);                        // action announce, transaction id
	CHECK(req[16] == 0xAB && req[35] == 0xAB);                                                // info hash
	CHECK(req[36] == 'P' && req[55] == 'P');                                                  // peer id
	CHECK(get32(req.data() + 60) == 11 && get32(req.data() + 68) == 12345 && get32(req.data() + 76) == 22);   // downloaded, left, uploaded
	CHECK(get32(req.data() + 80) == 2);                                                       // event: started
	CHECK(get32(req.data() + 84) == 0 && get32(req.data() + 88) == 77);                       // ip, key
	CHECK(get32(req.data() + 92) == 0xFFFFFFFFu);                                             // want: default
	CHECK(req[96] == (6881 >> 8) && req[97] == (6881 & 0xFF));                                // port
	p.event = AnnounceEvent::None;      CHECK(get32(buildUdpAnnounceRequest(1, 1, 1, m, p).data() + 80) == 0);
	p.event = AnnounceEvent::Completed; CHECK(get32(buildUdpAnnounceRequest(1, 1, 1, m, p).data() + 80) == 1);
	p.event = AnnounceEvent::Stopped;   CHECK(get32(buildUdpAnnounceRequest(1, 1, 1, m, p).data() + 80) == 3);
	p.event = AnnounceEvent::Started;

	// ---- the announce answer ----
	auto ans = announceAnswer(9, 1800, 2);
	auto parsed = parseUdpAnnounceResponse(ans, 9);
	CHECK(parsed.interval == 1800 && parsed.peers.size() == 2);
	CHECK(parsed.peers[0].ip == "10.0.0.1" && parsed.peers[0].port == 6000 && parsed.peers[1].ip == "10.0.0.2" && parsed.peers[1].port == 6001);
	auto withTail = ans; withTail.push_back(1); withTail.push_back(2); withTail.push_back(3);   // a half peer at the end
	CHECK(parseUdpAnnounceResponse(withTail, 9).peers.size() == 2);
	CHECK(announceAnswer(9, 1800, 0).size() == 20 && parseUdpAnnounceResponse(announceAnswer(9, 1800, 0), 9).peers.empty());
	CHECK(parseUdpAnnounceResponse(announceAnswer(9, 99999999, 1), 9).interval == 86400);       // absurd intervals are capped
	CHECK(throwsWith([&] { parseUdpAnnounceResponse(ans, 10); }, "not the answer"));
	CHECK(throwsWith([&] { parseUdpAnnounceResponse(std::vector<uint8_t>(ans.begin(), ans.begin() + 12), 9); }, "too short"));
	CHECK(throwsWith([&] { parseUdpAnnounceResponse(err, 7); }, "go away"));

	// ---- a real talk with a fake tracker on this computer ----
	{
		FakeTracker t({});
		auto r = udpAnnounce(t.url(), m, p, fast);
		t.stop();
		CHECK(r.interval == 1800 && r.peers.size() == 2 && r.peers[0].ip == "10.0.0.1");
		CHECK(t.connectRequests == 1 && t.announceRequests == 1);
		auto& a = t.lastAnnounce;                                                  // what the tracker received
		CHECK(a.size() == 98 && get32(a.data()) == 0x11223344 && get32(a.data() + 4) == 0x55667788);   // our packet carried the id it gave us
		CHECK(a[16] == 0xAB && get32(a.data() + 68) == 12345 && get32(a.data() + 80) == 2);
	}
	{
		FakeTrackerOptions o; o.dropFirstConnects = 1;                             // the first packet is "lost": we ask again
		FakeTracker t(o);
		auto r = udpAnnounce(t.url(), m, p, fast);
		t.stop();
		CHECK(r.peers.size() == 2 && t.connectRequests == 2);
	}
	{
		FakeTrackerOptions o; o.staleReplyFirst = true;                            // an answer to a different question is ignored
		FakeTracker t(o);
		CHECK(udpAnnounce(t.url(), m, p, fast).peers.size() == 2);
	}
	{
		FakeTrackerOptions o; o.peerCount = 50;
		FakeTracker t(o);
		auto r = udpAnnounce(t.url(), m, p, fast);
		CHECK(r.peers.size() == 50 && r.peers[49].port == 6049);
	}
	{
		FakeTrackerOptions o; o.neverAnswer = true;
		FakeTracker t(o);
		CHECK(throwsWith([&] { udpAnnounce(t.url(), m, p, fast); }, "did not answer"));
	}
	{
		FakeTrackerOptions o; o.errorReply = true;
		FakeTracker t(o);
		CHECK(throwsWith([&] { udpAnnounce(t.url(), m, p, fast); }, "no such torrent"));
	}
	{
		FakeTrackerOptions o; o.shortReply = true;
		FakeTracker t(o);
		CHECK(throwsWith([&] { udpAnnounce(t.url(), m, p, fast); }, "too short"));
	}
	{
		// nothing is listening on this port at all
		asio::io_context c;
		udp::socket s(c, udp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
		std::string deadUrl = "udp://127.0.0.1:" + std::to_string(s.local_endpoint().port()) + "/announce";
		s.close();
		CHECK(throwsWith([&] { udpAnnounce(deadUrl, m, p, fast); }, ""));
	}
	CHECK(throwsWith([&] { udpAnnounce("http://example.org/announce", m, p, fast); }, "not a usable udp"));

	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}