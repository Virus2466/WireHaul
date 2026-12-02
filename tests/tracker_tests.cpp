#include <array>
#include <iostream>
#include <string>
#include "Bencode.hpp"
#include "Tracker.hpp"

using namespace wirehaul;
using namespace std::string_literals;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"
static int total = 0, failed = 0;
#define CHECK(c) do { ++total; \
	if (c) std::cout << GREEN << total << " passed" << RESET << '\n'; \
	else { ++failed; std::cout << RED << total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

// this says if parsing the tracker's answer throws an error that contains the given text
static bool throwsWith(const std::string& body, const std::string& text) {
	try { parseAnnounceResponse(body); }
	catch (const std::exception& e) { return std::string(e.what()).find(text) != std::string::npos; }
	return false;
}

int main() {
	// percent-encoding: letters, digits and - . _ ~ stay, every other byte becomes %XX
	std::array<uint8_t, 5> odd = { 0x00, 'a', '~', 0xFF, ' ' };
	CHECK(urlEncode(odd) == "%00a~%FF%20");
	std::array<uint8_t, 7> plain = { 'A', 'z', '0', '-', '.', '_', '~' };
	CHECK(urlEncode(plain) == "Az0-._~");

	// a normal answer with compact peers (6 bytes each: 4 for the ip, 2 for the port)
	std::string compact = "d8:intervali1800e12:min intervali120e5:peers12:"s
		+ "\x7f\x00\x00\x01\x1a\xe1"s + "\x0a\x00\x00\x02\x00\x50"s + "e"s;
	auto r = parseAnnounceResponse(compact);
	CHECK(r.interval == 1800 && r.minInterval == 120);
	CHECK(r.peers.size() == 2);
	CHECK(r.peers[0].ip == "127.0.0.1" && r.peers[0].port == 6881);
	CHECK(r.peers[1].ip == "10.0.0.2" && r.peers[1].port == 80);

	// an answer without peers or intervals is fine, it just has nothing in it
	auto empty = parseAnnounceResponse("de");
	CHECK(empty.peers.empty() && empty.interval == 0 && empty.minInterval == 0);

	// the older list-style peers
	auto list = parseAnnounceResponse("d8:intervali60e5:peersld2:ip8:10.1.2.34:porti99eeee");
	CHECK(list.peers.size() == 1 && list.peers[0].ip == "10.1.2.3" && list.peers[0].port == 99);

	// a half peer at the end of the compact data is ignored
	auto cut = parseAnnounceResponse("d5:peers7:"s + "\x01\x02\x03\x04\x00\x50\x09"s + "e"s);
	CHECK(cut.peers.size() == 1);

	// the tracker says no: its reason is in the error
	CHECK(throwsWith("d14:failure reason7:blockede", "blocked"));

	// rubbish must be refused, not crash
	CHECK(throwsWith("i5e", "not a dict"));
	CHECK(throwsWith("hello", ""));

	// our peer id starts with the client code and is different every time
	auto a = makePeerId(), b = makePeerId();
	CHECK(std::string(reinterpret_cast<const char*>(a.data()), 8) == "-WH0001-");
	CHECK(a != b);

	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}