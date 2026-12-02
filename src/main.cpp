#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "Metainfo.hpp"
#include "PeerWire.hpp"
#include "Resume.hpp"
#include "Storage.hpp"
#include "Tracker.hpp"

constexpr int kMaxRounds = 20;                
constexpr int kSecondsWhenNoTracker = 120;    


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


uint64_t bytesLeft(const wirehaul::MetaInfo& m, const std::vector<bool>& have) {
	uint64_t left = 0;
	for (size_t i = 0; i < have.size(); ++i) {
		if (have[i]) continue;
		uint64_t start = uint64_t(i) * m.pieceLength;
		left += std::min<uint64_t>(m.pieceLength, m.totalLength - start);   
	}
	return left;
}


int secondsToWait(const wirehaul::AnnounceResult& r) {
	if (r.minInterval > 0) return int(std::max<uint32_t>(r.minInterval, 60));
	return int(std::clamp<uint32_t>(r.interval, 60, 300));
}


void downloadFromPeers(const wirehaul::AnnounceResult& r, const wirehaul::MetaInfo& m, const wirehaul::PeerId& myId,
	wirehaul::Storage& storage, std::vector<bool>& have) {
	auto lastPrint = std::chrono::steady_clock::now();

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


std::optional<wirehaul::AnnounceResult> announceToAnyTracker(const wirehaul::MetaInfo& m, const wirehaul::AnnounceParams& ap,
	std::string& usedTracker) {
	for (const auto& t : m.trackers) {
		if (t.rfind("http", 0) != 0) continue;   // udp:// trackers are not supported yet
		try {
			auto r = wirehaul::announce(t, m, ap);
			usedTracker = t;
			std::cout << t << ": " << r.peers.size() << " peers\n";
			return r;
		}
		catch (const std::exception& e) {
			std::cout << t << ": " << e.what() << '\n';
		}
	}
	return std::nullopt;
}


void downloadTorrent(const wirehaul::MetaInfo& m, wirehaul::Storage& storage, std::vector<bool>& have) {
	wirehaul::AnnounceParams ap;
	ap.peerId = wirehaul::makePeerId();
	std::string tracker;                          // the tracker that answered last (we say goodbye to it at the end)

	for (int round = 1; round <= kMaxRounds && !isComplete(have); ++round) {
		ap.left = bytesLeft(m, have);
		ap.event = (round == 1) ? wirehaul::AnnounceEvent::Started : wirehaul::AnnounceEvent::None;

		int wait = kSecondsWhenNoTracker;
		std::string used;
		if (auto answer = announceToAnyTracker(m, ap, used)) {
			tracker = used;
			downloadFromPeers(*answer, m, ap.peerId, storage, have);
			wait = secondsToWait(*answer);
		}

		if (isComplete(have) || round == kMaxRounds) break;

		size_t missing = size_t(std::count(have.begin(), have.end(), false));
		std::cout << "round " << round << " of " << kMaxRounds << ": " << missing << " pieces still missing. "
			<< "Asking the tracker again in " << wait << " s (Ctrl+C to stop, you can resume later)\n";
		std::this_thread::sleep_for(std::chrono::seconds(wait));
	}

	
	bool complete = isComplete(have);
	if (!tracker.empty()) {
		if (complete) {
			ap.event = wirehaul::AnnounceEvent::Completed;
			ap.left = 0;
			try { wirehaul::announce(tracker, m, ap); }
			catch (...) {}
		}
		ap.event = wirehaul::AnnounceEvent::Stopped;
		try { wirehaul::announce(tracker, m, ap); }
		catch (...) {}
	}

	size_t haveCount = size_t(std::count(have.begin(), have.end(), true));
	if (complete) std::cout << "download complete\n";
	else std::cout << "incomplete: " << haveCount << " of " << have.size() << " pieces. Run again to continue\n";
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

		wirehaul::Storage storage(m, downloadDir);   // creates all the files at full size (checks free space first)
		std::vector<bool> have(m.pieceHashes.size(), false);

		// if files from an earlier run are already there, find out which pieces are good
		if (storage.hadExistingFiles()) {
			std::cout << "checking the files already on disk...\n";
			auto lastPrint = std::chrono::steady_clock::now();
			size_t good = wirehaul::recheckPieces(m, storage, have, [&](size_t checked, size_t total) {
				auto now = std::chrono::steady_clock::now();
				if (checked != total && now - lastPrint < std::chrono::seconds(1)) return;
				lastPrint = now;
				std::cout << "\rchecked " << checked << '/' << total << "   " << std::flush;
				});
			std::cout << "\nfound " << good << " of " << have.size() << " pieces already on disk\n";
			if (isComplete(have)) { std::cout << "download already complete\n"; return 0; }
		}

		downloadTorrent(m, storage, have);
	}
	catch (const std::exception& e) {
		std::cerr << "error: " << e.what() << '\n';
		return 1;
	}
}