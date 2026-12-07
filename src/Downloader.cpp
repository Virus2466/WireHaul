
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <optional>
#include <string>
#include <thread>
#include <vector>


#include "Downloader.hpp"
#include "PeerWire.hpp"
#include "Resume.hpp"
#include "Tracker.hpp"

namespace wirehaul {

	namespace {

		constexpr int kMaxRounds = 20;                
		constexpr int kSecondsWhenNoTracker = 120;    
		constexpr int kMaxStalledRounds = 5;
		constexpr size_t kMaxConnections = 80;

		std::atomic<bool> gStopRequested{ false };    

		// this waits for some seconds, but wakes up early if the user pressed Ctrl+C
		void sleepUnlessStopped(int seconds) {
			for (int i = 0; i < seconds && !gStopRequested; ++i) std::this_thread::sleep_for(std::chrono::seconds(1));
		}

		
		bool isComplete(const std::vector<bool>& have) {
			return std::find(have.begin(), have.end(), false) == have.end();
		}

		
		size_t countHave(const std::vector<bool>& have) {
			return size_t(std::count(have.begin(), have.end(), true));
		}

		
		uint64_t bytesLeft(const MetaInfo& m, const std::vector<bool>& have) {
			uint64_t left = 0;
			for (size_t i = 0; i < have.size(); ++i) {
				if (have[i]) continue;
				uint64_t start = uint64_t(i) * m.pieceLength;
				left += std::min<uint64_t>(m.pieceLength, m.totalLength - start);   
			}
			return left;
		}

		
		int secondsToWait(const AnnounceResult& r) {
			if (r.minInterval > 0) return int(std::max<uint32_t>(r.minInterval, 60));
			return int(std::clamp<uint32_t>(r.interval, 60, 300));
		}

		// if files from an earlier run are on disk, this checks which pieces are good and marks them in `have`
		void markPiecesAlreadyOnDisk(const MetaInfo& m, const Storage& storage, std::vector<bool>& have) {
			if (!storage.hadExistingFiles()) return;

			std::cout << "checking the files already on disk...\n";
			auto lastPrint = std::chrono::steady_clock::now();
			size_t good = recheckPieces(m, storage, have, [&](size_t checked, size_t total) {
				auto now = std::chrono::steady_clock::now();
				if (checked != total && now - lastPrint < std::chrono::seconds(1)) return;
				lastPrint = now;
				std::cout << "\rchecked " << checked << '/' << total << "   " << std::flush;
				});
			std::cout << "\nfound " << good << " of " << have.size() << " pieces already on disk\n";
		}

		
		void downloadRound(const AnnounceResult& r, const MetaInfo& m, const PeerId& myId, Storage& storage, std::vector<bool>& have) {
			auto lastPrint = std::chrono::steady_clock::now();

			
			auto progress = [&](uint32_t, size_t done, size_t total) {
				auto now = std::chrono::steady_clock::now();
				if (done != total && now - lastPrint < std::chrono::seconds(1)) return;
				lastPrint = now;
				std::cout << "\rpieces " << done << '/' << total << " (" << done * 100 / total << "%)   " << std::flush;
				};

			
			auto report = [](const PeerReport& rep) {
				std::cout << '\n' << rep.peer.ip << ':' << rep.peer.port;
				if (rep.error.empty()) std::cout << " gave us " << rep.pieces << " pieces\n";
				else std::cout << " failed: " << rep.error << '\n';
				};

			
			auto shouldStop = [] { return gStopRequested.load(); };

			std::cout << "trying " << r.peers.size() << " peers, up to " << kMaxConnections << " at a time\n";
			downloadFromPeers(r.peers, m, myId, storage, have, progress, report, shouldStop, kMaxConnections);
		}

	
		std::optional<AnnounceResult> announceToAnyTracker(const MetaInfo& m, const AnnounceParams& ap, std::string& usedTracker) {
			for (const auto& t : m.trackers) {
				bool supported = t.rfind("http", 0) == 0 || t.rfind("udp://", 0) == 0;
				if (!supported) { std::cout << t << ": skipped (not an http or udp address)\n"; continue; }
				try {
					auto r = announce(t, m, ap);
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

		
		void sayGoodbye(const std::string& tracker, const MetaInfo& m, AnnounceParams& ap, bool complete) {
			if (tracker.empty()) return;
			if (complete) {
				ap.event = AnnounceEvent::Completed;
				ap.left = 0;
				try { announce(tracker, m, ap); }
				catch (...) {}
			}
			ap.event = AnnounceEvent::Stopped;
			try { announce(tracker, m, ap); }
			catch (...) {}
		}

		
		bool downloadTorrent(const MetaInfo& m, Storage& storage, std::vector<bool>& have) {
			AnnounceParams ap;
			ap.peerId = makePeerId();
			std::string tracker;                          
			int stalledRounds = 0;                        

			for (int round = 1; round <= kMaxRounds && !isComplete(have) && !gStopRequested; ++round) {
				size_t before = countHave(have);
				ap.left = bytesLeft(m, have);
				ap.event = (round == 1) ? AnnounceEvent::Started : AnnounceEvent::None;

				int wait = kSecondsWhenNoTracker;
				std::string used;
				if (auto answer = announceToAnyTracker(m, ap, used)) {
					tracker = used;
					downloadRound(*answer, m, ap.peerId, storage, have);
					wait = secondsToWait(*answer);
				}

				size_t after = countHave(have);
				stalledRounds = (after > before) ? 0 : stalledRounds + 1;

				if (isComplete(have) || gStopRequested || round == kMaxRounds || stalledRounds >= kMaxStalledRounds) break;

				std::cout << "round " << round << " of " << kMaxRounds << ": " << (have.size() - after) << " pieces still missing. "
					<< "Asking the tracker again in " << wait << " s (Ctrl+C to stop, you can resume later)\n";
				sleepUnlessStopped(wait);
			}

			bool complete = isComplete(have);
			sayGoodbye(tracker, m, ap, complete);

			size_t haveCount = countHave(have);
			if (complete) std::cout << "download complete\n";
			else if (gStopRequested) std::cout << "stopped. " << haveCount << " of " << have.size() << " pieces are saved. Run again to continue\n";
			else if (stalledRounds >= kMaxStalledRounds) std::cout << "giving up: no new pieces in " << kMaxStalledRounds << " rounds in a row. "
				<< haveCount << " of " << have.size() << " pieces are saved. Try again later\n";
			else std::cout << "incomplete: " << haveCount << " of " << have.size() << " pieces. Run again to continue\n";
			return complete;
		}

	} // inner  namespace

	
	void requestStop() {
		gStopRequested = true;
	}

	
	bool runDownload(const MetaInfo& m, Storage& storage) {
		std::vector<bool> have(m.pieceHashes.size(), false);
		markPiecesAlreadyOnDisk(m, storage, have);
		if (isComplete(have)) {
			std::cout << "download already complete\n";
			return true;
		}
		return downloadTorrent(m, storage, have);
	}

} // namespace wirehaul