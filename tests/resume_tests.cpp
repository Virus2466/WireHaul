#include <filesystem>
#include <iostream>
#include "Resume.hpp"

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

// this gives the real data of one piece of the fake torrent
static std::vector<uint8_t> pieceData(const MetaInfo& m, uint32_t index) {
	uint64_t start = uint64_t(index) * m.pieceLength;
	uint64_t size = std::min<uint64_t>(m.pieceLength, m.totalLength - start);
	std::vector<uint8_t> data(size);
	for (uint64_t k = 0; k < size; ++k) data[k] = dataAt(start + k);
	return data;
}

// this builds a fake 2-file torrent with 4 pieces (the last one is short) and the right piece hashes
static MetaInfo makeFake() {
	MetaInfo m;
	m.pieceLength = 16384;
	m.files = { { "t/a.bin", 25000 }, { "t/sub/b.bin", 30000 } };
	m.totalLength = 55000;
	for (uint32_t i = 0; i < 4; ++i) m.pieceHashes.push_back(sha1(std::span<const uint8_t>(pieceData(m, i))));
	return m;
}

int main() {
	MetaInfo m = makeFake();
	fs::path dir = fs::temp_directory_path() / "wirehaul_resume_test";
	std::error_code ec;
	fs::remove_all(dir, ec);

	{
		// a fresh folder: nothing was there before, then we save pieces 0 and 2, and a wrong piece 1
		Storage st(m, dir);
		CHECK(!st.hadExistingFiles());
		st.writePiece(0, pieceData(m, 0));
		st.writePiece(2, pieceData(m, 2));
		auto wrong = pieceData(m, 1);
		wrong[100] ^= 1;
		st.writePiece(1, wrong);
	}   // storage closed, like a program that was stopped

	{
		// open the same folder again: the old files are noticed, and the recheck finds the good pieces
		Storage st(m, dir);
		CHECK(st.hadExistingFiles());

		std::vector<bool> have(4, false);
		size_t calls = 0;
		size_t good = recheckPieces(m, st, have, [&](size_t, size_t) { ++calls; });
		CHECK(good == 2);
		CHECK(have[0] && !have[1] && have[2] && !have[3]);      // wrong piece 1 and empty piece 3 are not trusted
		CHECK(calls == 4);

		// we save the missing pieces, and now everything checks out
		st.writePiece(1, pieceData(m, 1));
		st.writePiece(3, pieceData(m, 3));
		std::vector<bool> have2(4, true);                        // old answers must be replaced, not kept
		CHECK(recheckPieces(m, st, have2, nullptr) == 4);
		CHECK(have2[0] && have2[1] && have2[2] && have2[3]);

		// a list of the wrong size is refused
		std::vector<bool> tooShort(3, false);
		bool refused = false;
		try { recheckPieces(m, st, tooShort, nullptr); }
		catch (const std::exception&) { refused = true; }
		CHECK(refused);
	}

	fs::remove_all(dir, ec);
	if (failed) std::cout << RED << failed << " of " << total << " tests FAILED" << RESET << '\n';
	else        std::cout << GREEN << "all " << total << " tests passed" << RESET << '\n';
	return failed;
}