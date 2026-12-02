#include<span>
#include<stdexcept>


#include "Resume.hpp"

namespace wirehaul {



	size_t recheckPieces(const MetaInfo& m, const Storage& storage, std::vector<bool>& have, const RecheckProgressFn& progress)
	{
		size_t total = m.pieceHashes.size();
		if (have.size() != total) {
			throw std::runtime_error("'have' list has the wrong size");
		}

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

} // namespace wirehaul