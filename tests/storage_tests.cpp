#include <filesystem>
#include <fstream>
#include <iostream>
#include "Storage.hpp"

using namespace wirehaul;
namespace fs = std::filesystem;

#define GREEN "\033[32m"
#define RED   "\033[31m"
#define RESET "\033[0m"
static int total = 0, failed = 0;
#define CHECK(c) do { ++total; \
	if (c) std::cout << GREEN << total << " passed" << RESET << '\n'; \
	else { ++failed; std::cout << RED << total << " FAILED (line " << __LINE__ << "): " #c << RESET << '\n'; } } while (0)

// this gives the byte that sits at a given position of the fake torrent's data
static uint8_t dataAt(uint64_t pos) { return uint8_t(pos * 13 + 5); }

// this builds a fake 3-file torrent: a.bin (25000 bytes), empty.txt (0 bytes), sub/b.bin (30000 bytes)
static MetaInfo makeFake() {
	MetaInfo m;
	m.pieceLength = 16384;
	m.files = { { "t/a.bin", 25000 }, { "t/empty.txt", 0 }, { "t/sub/b.bin", 30000 } };
	m.totalLength = 55000;                     // 4 pieces: 16384, 16384, 16384, 5848
	return m;
}

int main() {
	MetaInfo m = makeFake();

	// splitting a piece across files
	auto spans = splitIntoFileSpans(m.files, 16384, 16384);          // piece 1
	CHECK(spans.size() == 2);                                         // the empty file is skipped
	CHECK(spans[0].fileIndex == 0 && spans[0].offsetInFile == 16384 && spans[0].offsetInPiece == 0 && spans[0].length == 8616);
	CHECK(spans[1].fileIndex == 2 && spans[1].offsetInFile == 0 && spans[1].offsetInPiece == 8616 && spans[1].length == 7768);
	CHECK(splitIntoFileSpans(m.files, 0, 100).size() == 1);           // inside the first file only
	CHECK(splitIntoFileSpans(m.files, 49152, 5848).size() == 1);      // the short last piece

	// files are created with the right sizes
	fs::path dir = fs::temp_directory_path() / "wirehaul_storage_test";
	std::error_code ec;
	fs::remove_all(dir, ec);
	Storage st(m, dir);
	CHECK(fs::file_size(dir / "t/a.bin") == 25000);
	CHECK(fs::exists(dir / "t/empty.txt") && fs::file_size(dir / "t/empty.txt") == 0);
	CHECK(fs::file_size(dir / "t/sub/b.bin") == 30000);

	// write every piece (out of order), then read them back
	for (uint32_t i : { 2u, 0u, 3u, 1u }) {
		uint64_t start = uint64_t(i) * m.pieceLength;
		uint64_t size = std::min<uint64_t>(m.pieceLength, m.totalLength - start);
		std::vector<uint8_t> data(size);
		for (uint64_t k = 0; k < size; ++k) data[k] = dataAt(start + k);
		st.writePiece(i, data);
	}
	bool allMatch = true;
	for (uint32_t i = 0; i < 4; ++i) {
		auto back = st.readPiece(i);
		for (uint64_t k = 0; k < back.size(); ++k)
			if (back[k] != dataAt(uint64_t(i) * m.pieceLength + k)) allMatch = false;
	}
	CHECK(allMatch);
	{
		// check the real files on disk, byte by byte (b.bin starts at torrent position 25000)
		std::ifstream a(dir / "t/a.bin", std::ios::binary), b(dir / "t/sub/b.bin", std::ios::binary);
		bool filesOk = true;
		for (uint64_t k = 0; k < 25000; ++k) if (a.get() != dataAt(k)) filesOk = false;
		for (uint64_t k = 0; k < 30000; ++k) if (b.get() != dataAt(25000 + k)) filesOk = false;
		CHECK(filesOk);
	
	}

	// bad input must be refused
	bool wrongSize = false, noPiece = false;
	try { st.writePiece(0, std::vector<uint8_t>(100)); }
	catch (const std::exception&) { wrongSize = true; }
	try { st.readPiece(4); }
	catch (const std::exception&) { noPiece = true; }
	CHECK(wrongSize);
	CHECK(noPiece);

	// a torrent that tries to write outside the download folder must be refused
	MetaInfo evil = m;
	evil.files = { { "../evil.txt", 10 } };
	evil.totalLength = 10;
	bool escaped = true;
	try { Storage bad(evil, dir); }
	catch (const std::exception&) { escaped = false; }
	CHECK(!escaped);
	CHECK(!fs::exists(dir.parent_path() / "evil.txt"));

	// opening the same folder again keeps the files that are already there (resume)
	Storage again(m, dir);
	CHECK(again.readPiece(1) == st.readPiece(1));

	fs::remove_all(dir , ec);
	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}