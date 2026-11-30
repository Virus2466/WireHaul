#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <vector>

#include "Metainfo.hpp"
#include "PeerWire.hpp"
#include "Storage.hpp"
#include "Tracker.hpp"


void printTorrentInfo(const wirehaul::MetaInfo& m) {
	std::cout << "name:         " << m.name
		<< "\nsize:         " << m.totalLength
		<< "\npiece length: " << m.pieceLength
		<< "\npieces:       " << m.pieceHashes.size()
		<< "\nfiles:        " << m.files.size()
		<< "\ninfohash:     " << wirehaul::toHex(m.infoHash) << '\n';
}

bool isComplete(const std::vector<bool>& have) {
	return std::find(have.begin(), have.end(), false) == have.end();
}

void downloadFromPeers(const wirehaul::AnnounceResult& r, const wirehaul::MetaInfo& m, const wirehaul::PeerId& myId,
	wirehaul::Storage& storage, std::vector<bool>& have) {
	auto lastPrint = std::chrono::steady_clock::now();

	// this prints "pieces 120/879 (13%)" on one line, at most once per second (and always for the last piece)
	auto progress = [&](uint32_t, size_t done, size_t total) {
		auto now = std::chrono::steady_clock::now();
		if (done != total && now - lastPrint < std::chrono::seconds(1)) return;
		lastPrint = now;
		std::cout << "\rpieces " << done << '/' << total << " (" << done * 100 / total << "%)   " << std::flush;
		};

	for (const auto& p : r.peers) {
		std::cout << "connecting to " << p.ip << ':' << p.port << '\n';
		try {
			size_t n = wirehaul::downloadFromPeer(p, m, myId, storage, have, progress);
			std::cout << '\n' << p.ip << ':' << p.port << " gave us " << n << " pieces\n";
		}
		catch (const std::exception& e) {
			std::cout << '\n' << p.ip << ':' << p.port << " failed: " << e.what() << '\n';
		}
		if (isComplete(have)) return;
	}
}


int main(int argc, char** argv) {
	if (argc < 2) { std::cerr << "usage: wirehaul <file.torrent> [download folder]\n"; return 1; }

	std::ifstream f(argv[1], std::ios::binary);
	if (!f) { std::cerr << "cannot open " << argv[1] << '\n'; return 1; }
	std::string buf((std::istreambuf_iterator<char>(f)), {});
	std::filesystem::path downloadDir = argc > 2 ? argv[2] : "downloads";

	try {
		auto m = wirehaul::parseMetainfo(buf);
		printTorrentInfo(m);

		wirehaul::Storage storage(m, downloadDir);   
		std::vector<bool> have(m.pieceHashes.size(), false);

		wirehaul::AnnounceParams ap;
		ap.peerId = wirehaul::makePeerId();
		ap.left = m.totalLength;

		for (auto& t : m.trackers) {
			if (t.rfind("http", 0) != 0) continue;   // udp:// trackers are not supported yet ( TODO FOR LATER )
			try {
				auto r = wirehaul::announce(t, m, ap);
				std::cout << t << ": " << r.peers.size() << " peers, next announce in " << r.interval << "s\n";

				downloadFromPeers(r, m, ap.peerId, storage, have);

				bool complete = isComplete(have);
				if (complete) {                                  
					ap.event = wirehaul::AnnounceEvent::Completed;
					ap.left = 0;
					try { wirehaul::announce(t, m, ap); }
					catch (...) {}
				}
				ap.event = wirehaul::AnnounceEvent::Stopped;     
				try { wirehaul::announce(t, m, ap); }
				catch (...) {}

				size_t haveCount = size_t(std::count(have.begin(), have.end(), true));
				if (complete) std::cout << "download complete\n";
				else std::cout << "incomplete: " << haveCount << " of " << have.size() << " pieces, run again later\n";
				break;                                           // one working tracker is enough for now
			}
			catch (const std::exception& e) {
				std::cerr << t << ": " << e.what() << '\n';
			}
		}
	}
	catch (const std::exception& e) {
		std::cerr << "error: " << e.what() << '\n';
		return 1;
	}
}