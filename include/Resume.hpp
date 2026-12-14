#pragma once
#include<vector>
#include<functional>
#include<optional>
#include<vector>
#include<cstddef>

#include "Storage.hpp"
#include "Metainfo.hpp"


namespace wirehaul {

	using RecheckProgressFn = std::function<void(size_t checked, size_t total)>;


	// this reads every piece from disk, checks it with SHA-1, and marks the good ones in `have`.
	// Gives back how many good pieces it found
	size_t recheckPieces(const MetaInfo& m, const Storage& storage, std::vector<bool>& have, const RecheckProgressFn& progress);

	std::filesystem::path resumeFilePath(const MetaInfo& m , const Storage& storage);

	// automatically saves the current 'have' bitfield and file size mtime metadat to disk.
	void saveResumeState(const MetaInfo& m , const Storage& storage, const std::vector<bool>&have);

	std::optional<size_t> loadResumeState(const MetaInfo& m , const Storage& storage, std::vector<bool>& have);

	// Fast path: tries loadResumeState() first, falling back to full SHA-1 recheckPieces()
	// if no valid resume file exists or any target file changed on disk.
	size_t restoreOrRecheck(const MetaInfo& m , const Storage& storage , std::vector<bool>& have , const RecheckProgressFn& progress, bool* usedFastResume = nullptr);


} // namespace wirehaul