#pragma once
#include "Metainfo.hpp"
#include "Storage.hpp"

namespace wirehaul {

	
	void requestStop();

	// this runs the whole download: checks what is already on disk, asks the trackers for peers,
	// downloads from them and asks again later. Gives back true if every piece is on disk at the end
	bool runDownload(const MetaInfo& m, Storage& storage);

} // namespace wirehaul