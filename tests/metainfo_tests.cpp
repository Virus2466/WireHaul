#include <iostream>
#include <optional>
#include <string>
#include <vector>
#include "Bencode.hpp"
#include "Metainfo.hpp"

using namespace wirehaul;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"
static int total = 0, failed = 0;
#define CHECK(c) do { ++total; \
	if (c) std::cout << GREEN << total << " passed" << RESET << '\n'; \
	else { ++failed; std::cout << RED << total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

// ---- tiny helpers that write bencode text by hand, so we can build torrents of any shape ----

// this writes a string: "4:spam"
static std::string S(const std::string& s) { return std::to_string(s.size()) + ":" + s; }

// this writes a number: "i42e"
static std::string I(long long n) { return "i" + std::to_string(n) + "e"; }

// this writes a list of already-written items
static std::string L(const std::vector<std::string>& items) {
	std::string r = "l";
	for (const auto& i : items) r += i;
	return r + "e";
}

// this writes a dict from (key, already-written value) pairs; keep the keys in sorted order
static std::string D(const std::vector<std::pair<std::string, std::string>>& kv) {
	std::string r = "d";
	for (const auto& [k, v] : kv) r += S(k) + v;
	return r + "e";
}

// this makes `count` fake piece hashes of 20 bytes each (the first byte of hash number i is i + 1)
static std::string pieceBlob(size_t count) {
	std::string r;
	for (size_t i = 0; i < count; ++i) r += std::string(20, char(i + 1));
	return r;
}

// the parts of the "info" dict. An empty optional means "leave this field out"
struct InfoSpec {
	std::optional<std::string> files;
	std::optional<std::string> length = I(40000);
	std::optional<std::string> name = S("file.bin");
	std::optional<std::string> pieceLength = I(16384);
	std::optional<std::string> pieces = S(pieceBlob(3));
};

// this writes the info dict from a spec
static std::string makeInfo(const InfoSpec& s) {
	std::vector<std::pair<std::string, std::string>> kv;
	if (s.files) kv.push_back({ "files", *s.files });
	if (s.length) kv.push_back({ "length", *s.length });
	if (s.name) kv.push_back({ "name", *s.name });
	if (s.pieceLength) kv.push_back({ "piece length", *s.pieceLength });
	if (s.pieces) kv.push_back({ "pieces", *s.pieces });
	return D(kv);
}

// this writes a whole torrent file around an info dict (with an announce URL, unless it is empty)
static std::string makeTorrent(const std::string& info, const std::string& announce = "http://t.example/announce") {
	std::vector<std::pair<std::string, std::string>> kv;
	if (!announce.empty()) kv.push_back({ "announce", S(announce) });
	kv.push_back({ "info", info });
	return D(kv);
}

// this says if parsing the torrent throws an error whose text contains `text` ("" matches any error)
static bool throwsWith(const std::string& torrent, const std::string& text) {
	try { parseMetainfo(torrent); }
	catch (const std::exception& e) { return std::string(e.what()).find(text) != std::string::npos; }
	return false;
}

// this makes a file entry for a multi-file torrent: {"length": n, "path": [parts...]}
static std::string fileEntry(long long length, const std::vector<std::string>& parts) {
	std::vector<std::string> items;
	for (const auto& p : parts) items.push_back(S(p));
	return D({ { "length", I(length) }, { "path", L(items) } });
}

int main() {
	// ---- a normal single-file torrent ----
	std::string info = makeInfo({});
	std::string torrent = makeTorrent(info);
	MetaInfo m = parseMetainfo(torrent);
	CHECK(m.name == "file.bin");
	CHECK(m.pieceLength == 16384 && m.totalLength == 40000);
	CHECK(m.pieceHashes.size() == 3);
	CHECK(m.pieceHashes[0][0] == 1 && m.pieceHashes[1][0] == 2 && m.pieceHashes[2][19] == 3);
	CHECK(m.files.size() == 1 && m.files[0].path == "file.bin" && m.files[0].length == 40000);
	CHECK(m.trackers.size() == 1 && m.trackers[0] == "http://t.example/announce");

	// the info hash is the SHA-1 of the exact info bytes
	CHECK(toHex(m.infoHash) == toHex(sha1(info)));

	// ---- a multi-file torrent ----
	InfoSpec multi;
	multi.length.reset();
	multi.name = S("pack");
	multi.files = L({ fileEntry(25000, { "dir", "a.txt" }), fileEntry(15000, { "b.bin" }) });
	MetaInfo mm = parseMetainfo(makeTorrent(makeInfo(multi)));
	CHECK(mm.files.size() == 2 && mm.totalLength == 40000);
	CHECK(mm.files[0].path == "pack/dir/a.txt" && mm.files[0].length == 25000);
	CHECK(mm.files[1].path == "pack/b.bin" && mm.files[1].length == 15000);

	// a torrent with an empty file inside is fine
	InfoSpec withEmpty = multi;
	withEmpty.files = L({ fileEntry(40000, { "a" }), fileEntry(0, { "empty.txt" }) });
	CHECK(parseMetainfo(makeTorrent(makeInfo(withEmpty))).files.size() == 2);

	// non-English names are fine
	InfoSpec unicode;
	unicode.name = S("\xD1\x84\xD0\xB0\xD0\xB9\xD0\xBB.txt");
	CHECK(parseMetainfo(makeTorrent(makeInfo(unicode))).name == "\xD1\x84\xD0\xB0\xD0\xB9\xD0\xBB.txt");

	// ---- trackers ----
	std::string withList = D({ { "announce", S("http://a") },
							   { "announce-list", L({ L({ S("http://a"), S("http://b") }), L({ S("udp://c") }) }) },
							   { "info", info } });
	MetaInfo mt = parseMetainfo(withList);
	CHECK(mt.trackers.size() == 3 && mt.trackers[0] == "http://a" && mt.trackers[1] == "http://b" && mt.trackers[2] == "udp://c");
	CHECK(parseMetainfo(makeTorrent(info, "")).trackers.empty());        // no tracker at all is allowed

	// ---- unsafe names and paths ----
	for (const char* badName : { "..", ".", "a/b", "a\\b", "c:x", "" }) {
		InfoSpec s; s.name = S(badName);
		CHECK(throwsWith(makeTorrent(makeInfo(s)), "unsafe name"));
	}
	for (const char* badPart : { "..", "a/b", "x\\y", "d:e", "" }) {
		InfoSpec s = multi;
		s.files = L({ fileEntry(40000, { "ok", badPart }) });
		CHECK(throwsWith(makeTorrent(makeInfo(s)), "unsafe path component"));
	}
	InfoSpec noParts = multi;
	noParts.files = L({ fileEntry(40000, {}) });
	CHECK(throwsWith(makeTorrent(makeInfo(noParts)), "empty file path"));

	// ---- wrong sizes and counts ----
	InfoSpec oddPieces; oddPieces.pieces = S(pieceBlob(3).substr(0, 59));          // 59 bytes, not a multiple of 20
	CHECK(throwsWith(makeTorrent(makeInfo(oddPieces)), "multiple of 20"));
	InfoSpec tooFew; tooFew.pieces = S(pieceBlob(2));                              // 40000 bytes need 3 pieces
	CHECK(throwsWith(makeTorrent(makeInfo(tooFew)), "piece count"));
	InfoSpec tooMany; tooMany.pieces = S(pieceBlob(4));
	CHECK(throwsWith(makeTorrent(makeInfo(tooMany)), "piece count"));
	InfoSpec zeroPl; zeroPl.pieceLength = I(0);
	CHECK(throwsWith(makeTorrent(makeInfo(zeroPl)), "zero piece length"));
	InfoSpec negPl; negPl.pieceLength = I(-5);
	CHECK(throwsWith(makeTorrent(makeInfo(negPl)), "negative"));
	InfoSpec negLen; negLen.length = I(-1);
	CHECK(throwsWith(makeTorrent(makeInfo(negLen)), "negative"));

	// three files of the biggest possible size add up to more than 64 bits can hold
	InfoSpec huge = multi;
	huge.files = L({ fileEntry(INT64_MAX, { "a" }), fileEntry(INT64_MAX, { "b" }), fileEntry(INT64_MAX, { "c" }) });
	CHECK(throwsWith(makeTorrent(makeInfo(huge)), "overflow"));

	// ---- missing or wrong fields ----
	InfoSpec noName; noName.name.reset();
	CHECK(throwsWith(makeTorrent(makeInfo(noName)), "name"));
	InfoSpec noPl; noPl.pieceLength.reset();
	CHECK(throwsWith(makeTorrent(makeInfo(noPl)), "piece length"));
	InfoSpec noPieces; noPieces.pieces.reset();
	CHECK(throwsWith(makeTorrent(makeInfo(noPieces)), "pieces"));
	InfoSpec nameIsNumber; nameIsNumber.name = I(5);
	CHECK(throwsWith(makeTorrent(makeInfo(nameIsNumber)), "name"));
	InfoSpec both = multi; both.length = I(40000);                                 // length AND files
	CHECK(throwsWith(makeTorrent(makeInfo(both)), "exactly one"));
	InfoSpec neither; neither.length.reset();                                      // neither length nor files
	CHECK(throwsWith(makeTorrent(makeInfo(neither)), "exactly one"));
	CHECK(throwsWith(D({ { "announce", S("http://a") } }), "info"));              // no info dict
	CHECK(throwsWith(D({ { "info", S("hello") } }), "info"));                     // info is not a dict
	CHECK(throwsWith(L({ S("a") }), "not a dict"));                               // the torrent is a list

	// ---- garbage must be refused, never crash ----
	CHECK(throwsWith("", ""));
	CHECK(throwsWith("hello", ""));
	CHECK(throwsWith(torrent.substr(0, torrent.size() / 2), ""));                 // cut in half
	CHECK(throwsWith(torrent + "extra", ""));                                     // junk after the end

	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}