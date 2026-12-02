#pragma once
#include<vector>
#include<functional>

#include "Storage.hpp"
#include "Metainfo.hpp"


namespace wirehaul {

	using RecheckProgressFn = std::function<void(size_t checked, size_t total)>;


	// this reads every piece from disk, checks it with SHA-1, and marks the good ones in `have`.
	// Gives back how many good pieces it found
	size_t recheckPieces(const MetaInfo& m, const Storage& storage, std::vector<bool>& have, const RecheckProgressFn& progress);

}