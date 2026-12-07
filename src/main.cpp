#include <csignal>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <optional>
#include <string>

#include "Downloader.hpp"
#include "Metainfo.hpp"
#include "Storage.hpp"

extern "C" void onCtrlC(int) {
	wirehaul::requestStop();
}


std::optional<std::string> readFile(const char* path) 
{
	std::ifstream f(path, std::ios::binary);
	if (!f) return std::nullopt;
	return std::string((std::istreambuf_iterator<char>(f)), {});
}


void printTorrentInfo(const wirehaul::MetaInfo& m) 
{
	std::cout << "name:         " << m.name
		<< "\nsize:         " << m.totalLength
		<< "\npiece length: " << m.pieceLength
		<< "\npieces:       " << m.pieceHashes.size()
		<< "\nfiles:        " << m.files.size()
		<< "\ninfohash:     " << wirehaul::toHex(m.infoHash) << '\n';
	for (const auto& t : m.trackers) std::cout << "tracker:      " << t << '\n';
}


int main(int argc, char** argv) 
{
	if (argc < 2) { std::cerr << "usage: wirehaul <file.torrent> [download folder]\n"; return 1; }

	auto torrentBytes = readFile(argv[1]);
	if (!torrentBytes) { std::cerr << "cannot open " << argv[1] << '\n'; return 1; }
	std::filesystem::path downloadDir = argc > 2 ? argv[2] : "downloads";
	std::signal(SIGINT, onCtrlC);                   

	try {
		auto m = wirehaul::parseMetainfo(*torrentBytes);
		printTorrentInfo(m);

		wirehaul::Storage storage(m, downloadDir);   
		return wirehaul::runDownload(m, storage) ? 0 : 2;
	}
	catch (const std::exception& e) {
		std::cerr << "error: " << e.what() << '\n';
		return 1;
	}
}