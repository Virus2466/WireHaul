#pragma once

#include<filesystem>
#include<cstdint>
#include<vector>
#include<span>

#include "Metainfo.hpp"



namespace wirehaul {

	struct FileSpan {
		size_t fileIndex;
		uint64_t offsetInFile;
		uint64_t offsetInPiece;
		uint64_t length;
	};

	std::vector<FileSpan> splitIntoFileSpans(const std::vector<FileEntry>& files, uint64_t start, uint64_t length);

	class Storage {
	public:
		Storage(const MetaInfo& m, const std::filesystem::path& downloadDir);

		bool hadExistingFiles() const { return hadExistingFiles_; }


		void writePiece(uint32_t pieceIndex, std::span<const uint8_t>data);

		std::vector<uint8_t> readPiece(uint32_t pieceIndex) const;

	private:
		uint64_t pieceSize(uint32_t pieceIndex) const;

		std::filesystem::path fullPath(const FileEntry& f) const;

		std::vector<FileEntry> files_;
		uint64_t pieceLength_;
		uint64_t totalLength_;
		std::filesystem::path root_;
		bool hadExistingFiles_ = false;



	};


} // namespace wirehaul