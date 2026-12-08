#include<algorithm>
#include<atomic>
#include<exception>
#include<mutex>
#include<span>
#include<stdexcept>
#include<thread>
#include<vector>


#include "Resume.hpp"

namespace wirehaul {

	size_t recheckPieces(const MetaInfo& m, const Storage& storage, std::vector<bool>& have, const RecheckProgressFn& progress)
	{
		size_t total = m.pieceHashes.size();
		if (have.size() != total) {
			throw std::runtime_error("'have' list has the wrong size");
		}

		Storage::OpenGuard openGuard(storage);
		if (total < 16) {
			size_t good = 0;
			for (uint32_t i = 0; i < total; ++i) {
				auto data = storage.readPiece(i);
				bool ok = sha1(std::span<const uint8_t>(data)) == m.pieceHashes[i];
				have[i] = ok;
				if (ok) ++good;
				if (progress) progress(i + 1, total);
			}
			return good;
		}

		unsigned numThreads = std::min<unsigned>(4, std::max(1u, std::thread::hardware_concurrency()));
		std::vector<uint8_t> results(total, 0);
		std::atomic<uint32_t> nextIndex{ 0 };
		std::atomic<bool> failed{ false };
		size_t checked = 0;
		size_t good = 0;
		std::mutex progressMutex;
		std::exception_ptr error;

		auto workerFn = [&] {
			try {
				while (!failed.load(std::memory_order_relaxed)) {
					uint32_t i = nextIndex.fetch_add(1, std::memory_order_relaxed);
					if (i >= total) break;

					auto data = storage.readPiece(i);
					bool ok = sha1(std::span<const uint8_t>(data)) == m.pieceHashes[i];
					results[i] = ok ? 1 : 0;

					std::lock_guard<std::mutex> lock(progressMutex);
					if (ok) ++good;
					++checked;
					if (progress) progress(checked, total);
				}
			}
			catch (...) {
				std::lock_guard<std::mutex> lock(progressMutex);
				if (!error) error = std::current_exception();
				failed.store(true, std::memory_order_relaxed);
			}
		};

		std::vector<std::thread> threads;
		threads.reserve(numThreads);
		for (unsigned t = 0; t < numThreads; ++t) threads.emplace_back(workerFn);
		for (auto& t : threads) t.join();
		if (error) std::rethrow_exception(error);

		for (size_t i = 0; i < total; ++i) {
			have[i] = results[i] != 0;
		}
		return good;

	}

} // namespace wirehaul