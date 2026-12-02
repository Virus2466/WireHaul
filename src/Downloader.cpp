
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

		constexpr int kMaxRounds = 20;                // how many times we ask the trackers before we give up
		constexpr int kSecondsWhenNoTracker = 120;    // how long we wait if no tracker answered
		constexpr int kMaxStalledRounds = 5;          // we give up after this many rounds in a row without a new piece

		std::atomic<bool> gStopRequested{ false };    // becomes true when the user presses Ctrl+C

		// this waits for some seconds, but wakes up early if the user pressed Ctrl+C
		void sleepUnlessStopped(int seconds) {
			for (int i = 0; i < seconds && !gStopRequested; ++i) std::this_thread::sleep_for(std::chrono::seconds(1));
		}

		// this says if we have every piece
		bool isComplete(const std::vector<bool>& have) {
			return std::find(have.begin(), have.end(), false) == have.end();
		}

		// this counts how many pieces we have
		size_t countHave(const std::vector<bool>& have) {
			return size_t(std::count(have.begin(), have.end(), true));
		}

		// this counts how many bytes we still need to download
		uint64_t bytesLeft(const MetaInfo& m, const std::vector<bool>& have) {
			uint64_t left = 0;
			for (size_t i = 0; i < have.size(); ++i) {
				if (have[i]) continue;
				uint64_t start = uint64_t(i) * m.pieceLength;
				left += std::min<uint64_t>(m.pieceLength, m.totalLength - start);   // the last piece can be smaller
			}
			return left;
		}

		// this decides how many seconds to wait before asking the tracker again:
		// its "min interval" if it gave one, otherwise its interval, but between 1 and 5 minutes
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

		// this goes through the peers one by one; each one gives us the pieces it has, until we have every piece
		void downloadFromPeers(const AnnounceResult& r, const MetaInfo& m, const PeerId& myId, Storage& storage,
			std::vector<bool>& have) {
			auto lastPrint = std::chrono::steady_clock::now();

			// this prints "pieces 120/879 (13%)" on one line, at most once per second (and always for the last piece)
			auto progress = [&](uint32_t, size_t done, size_t total) {
				if (gStopRequested) throw std::runtime_error("stopped by the user");   // the piece just saved is safe on disk
				auto now = std::chrono::steady_clock::now();
				if (done != total && now - lastPrint < std::chrono::seconds(1)) return;
				lastPrint = now;
				std::cout << "\rpieces " << done << '/' << total << " (" << done * 100 / total << "%)   " << std::flush;
				};

			for (const auto& p : r.peers) {
				std::cout << "connecting to " << p.ip << ':' << p.port << '\n';
				try {
					size_t n = downloadFromPeer(p, m, myId, storage, have, progress);
					std::cout << '\n' << p.ip << ':' << p.port << " gave us " << n << " pieces\n";
				}
				catch (const std::exception& e) {
					std::cout << '\n' << p.ip << ':' << p.port << " failed: " << e.what() << '\n';
				}
				if (isComplete(have) || gStopRequested) return;
			}
		}

		// this asks the trackers one by one until one answers. `usedTracker` tells which one answered
		std::optional<AnnounceResult> announceToAnyTracker(const MetaInfo& m, const AnnounceParams& ap, std::string& usedTracker) {
			for (const auto& t : m.trackers) {
				if (t.rfind("http", 0) != 0) continue;   // udp:// trackers are not supported yet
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

		// this tells the tracker we are done ("completed" if we finished, then "stopped")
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

		// this asks the trackers for peers, downloads from them, and asks again later until we have every piece.
		// Gives back true if we have every piece
		bool downloadTorrent(const MetaInfo& m, Storage& storage, std::vector<bool>& have) {
			AnnounceParams ap;
			ap.peerId = makePeerId();
			std::string tracker;                          // the tracker that answered last (we say goodbye to it at the end)
			int stalledRounds = 0;                        // how many rounds in a row gave us no new piece

			for (int round = 1; round <= kMaxRounds && !isComplete(have) && !gStopRequested; ++round) {
				size_t before = countHave(have);
				ap.left = bytesLeft(m, have);
				ap.event = (round == 1) ? AnnounceEvent::Started : AnnounceEvent::None;

				int wait = kSecondsWhenNoTracker;
				std::string used;
				if (auto answer = announceToAnyTracker(m, ap, used)) {
					tracker = used;
					downloadFromPeers(*answer, m, ap.peerId, storage, have);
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

	} // namespace

	// this asks the download to stop soon (it is safe to call from a Ctrl+C handler)
	void requestStop() {
		gStopRequested = true;
	}

	// this runs the whole download: checks what is already on disk, asks the trackers for peers,
	// downloads from them and asks again later. Gives back true if every piece is on disk at the end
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