#pragma once

#include<atomic>
#include<cstddef>
#include<cstdint>
#include<deque>
#include<mutex>
#include<string>
#include<thread>
#include<vector>




#include "Metainfo.hpp"
#include "Storage.hpp"

namespace wirehaul {

	
	enum class TorrentState{
		Idle,
		Checking,
		Downloading,
		Paused,
		Completed,
		Error
	};

	const char* torrentState(TorrentState state);

	struct TorrentStats{
		std::string name;
		TorrentState state      = TorrentState::Idle;
		size_t   piecesDone     = 0;
		size_t   piecesTotal    = 0;
		uint64_t totalBytes     = 0;
		uint64_t bytesDone	    = 0;
		double   downloadBps    = 0.0;
		int64_t  etaSeconds     = -1; // -1 = unknown.x	
		size_t   activePeers    = 0;
		size_t   knownPeers     = 0;
		bool 	 usedFastResume = false;	
		std::string statusText;
	};

	class TorrentSession{
		public:
			TorrentSession(MetaInfo m , Storage& stroage , size_t maxConnections = 50);
			~TorrentSession();

			TorrentSession(const TorrentSession&) = delete;
			TorrentSession& operator=(const TorrentSession&) = delete;

			void start();
			void requestStop();
			bool wait();

			TorrentStats snapshot() const;
			std::vector<std::string> takeNewLogs();

		private:
			void run();
			void pushLog(std::string line);

			MetaInfo                meta_;
			Storage&                storage_;
			size_t                  maxConnections_ = 50;
			std::atomic<bool>       stopRequested_{false};
			std::atomic<bool>       completed_{false};
			std::thread             worker_;

			mutable std::mutex      statsMutex_;
			TorrentStats            stats_;
			std::deque<std::string> pendingLogs_;

	};




	void requestStop();

	// this runs the whole download: checks what is already on disk, asks the trackers for peers,
	// downloads from them and asks again later. Gives back true if every piece is on disk at the end
	bool runDownload(const MetaInfo& m, Storage& storage);

} // namespace wirehaul