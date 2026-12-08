#include<algorithm>
#include<fstream>
#include<mutex>
#include<stdexcept>
#include<string>


#include "Storage.hpp"


namespace fs = std::filesystem;


namespace wirehaul{

	struct Storage::FileHandle {
		std::mutex mutex;
		std::fstream stream;
		bool open = false;
	};

	namespace {
		fs::path pathFromUtf8(const std::string& s) {
			return fs::path(std::u8string(s.begin(), s.end()));
		}

		void writeToStream(std::fstream& f, const fs::path& path, uint64_t offset, const uint8_t* data, uint64_t length) {
			f.clear();
			f.seekp(static_cast<std::streamoff>(offset));
			f.write(reinterpret_cast<const char*>(data), static_cast<std::streamsize>(length));
			if (!f) {
				throw std::runtime_error("write failed: " + path.string());
			}
		}

		void readFromStream(std::fstream& f, const fs::path& path, uint64_t offset, uint8_t* out, uint64_t length) {
			f.clear();
			f.seekg(static_cast<std::streamoff>(offset));
			f.read(reinterpret_cast<char*>(out), static_cast<std::streamsize>(length));
			if (static_cast<uint64_t>(f.gcount()) != length) {
				throw std::runtime_error("read failed: " + path.string());
			}
		}

		void writeAt(const fs::path& path, uint64_t offset, const uint8_t* data, uint64_t length) {
			std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
			if (!f) {
				throw std::runtime_error("cannot open file for writing: " + path.string());
			}
			writeToStream(f, path, offset, data, length);
			f.flush();
			if (!f) {
				throw std::runtime_error("write failed: " + path.string());
			}
		}

		void readAt(const fs::path& path, uint64_t offset, uint8_t* out, uint64_t length) {
			std::fstream f(path, std::ios::in | std::ios::binary);
			if (!f) {
				throw std::runtime_error("cannot open file for reading: " + path.string());
			}
			readFromStream(f, path, offset, out, length);
		}

	} // inner namespace

	Storage::OpenGuard::OpenGuard(const Storage& storage) : storage_(storage) {
		storage_.beginBatch();
	}

	Storage::OpenGuard::~OpenGuard() {
		storage_.endBatch();
	}

	void Storage::beginBatch() const {
		++batchDepth_;
	}

	void Storage::endBatch() const {
		if (batchDepth_ > 0 && --batchDepth_ == 0) {
			for (auto& h : handles_) {
				std::lock_guard<std::mutex> lock(h->mutex);
				if (h->open) {
					h->stream.flush();
					h->stream.close();
					h->open = false;
				}
			}
		}
	}

	
	std::vector<FileSpan> splitIntoFileSpans(const std::vector<FileEntry>& files, uint64_t start, uint64_t length) {
		
		std::vector<FileSpan> spans;
		uint64_t end = start + length;
		uint64_t fileStart = 0;
		for (size_t i = 0; i < files.size() && fileStart < end; ++i) {
			uint64_t fileEnd = fileStart + files[i].length;
			uint64_t from = std::max(start, fileStart);
			uint64_t to = std::min(end, fileEnd);
			if (from < to) {
				spans.push_back({ i , from - fileStart , from - start , to - from });
			}
			fileStart = fileEnd;

		}
			
		return spans;	
	}


	

	std::filesystem::path Storage::fullPath(const FileEntry& f) const {
		fs::path full = (root_ / pathFromUtf8(f.path)).lexically_normal();
		fs::path rel = full.lexically_relative(root_);
		if (rel.empty() || *rel.begin() == "..") {
			throw std::runtime_error("file path leaves the download folder: " + f.path);
		}

		return full;

	}

	Storage::Storage(const MetaInfo& m, const std::filesystem::path& downloadDir)
		: files_(m.files) , pieceLength_(m.pieceLength) , totalLength_(m.totalLength),
	      root_(fs::absolute(downloadDir).lexically_normal())
	{
		if (pieceLength_ == 0) {
			throw std::runtime_error("piece length is zero");
		}
		fs::create_directories(root_);

		// make sure there is enough free disk space for the parts that are not on disk yet
		uint64_t needed = 0;
		for (const auto& f : files_) {
			fs::path full = fullPath(f);
			uint64_t existing = fs::exists(full) ? fs::file_size(full) : 0;
			if (existing > 0) hadExistingFiles_ = true;
			if (f.length > existing) needed += f.length - existing;
		}
		uint64_t freeBytes = fs::space(root_).available;
		if (needed > freeBytes)
			throw std::runtime_error("not enough free disk space: need " + std::to_string(needed / (1024 * 1024)) +
				" MB, only " + std::to_string(freeBytes / (1024 * 1024)) + " MB free");


		for (const auto& f : files_) {
			fs::path full = fullPath(f);
			fs::create_directories(full.parent_path());
			if (!fs::exists(full)) {
				std::ofstream create(full, std::ios::binary);
				if (!create) {
					throw std::runtime_error("cannot create file: " + full.string());
				}
			}
			if (fs::file_size(full) != f.length) {
				fs::resize_file(full, f.length);	
			}
			handles_.push_back(std::make_unique<FileHandle>());
		}
	}

	Storage::~Storage() = default;


	uint64_t Storage::pieceSize(uint32_t pieceIndex) const {
		
		uint64_t start = uint64_t(pieceIndex) * pieceLength_;
		if (start >= totalLength_) {
			throw std::runtime_error("no such piece");

		}
		return std::min(pieceLength_, totalLength_ - start);

	}

	void Storage::writePiece(uint32_t pieceIndex, std::span<const uint8_t> data) {
		
		if (data.size() != pieceSize(pieceIndex)) {
			throw std::runtime_error("piece has wrong size");
		}
		uint64_t start = uint64_t(pieceIndex) * pieceLength_;
		for (const auto& s : splitIntoFileSpans(files_, start, data.size())) {
			fs::path path = fullPath(files_[s.fileIndex]);
			if (batchDepth_ > 0) {
				auto& h = *handles_[s.fileIndex];
				std::lock_guard<std::mutex> lock(h.mutex);
				if (!h.open) {
					h.stream.open(path, std::ios::in | std::ios::out | std::ios::binary);
					if (!h.stream) {
						throw std::runtime_error("cannot open file for writing: " + path.string());
					}
					h.open = true;
				}
				writeToStream(h.stream, path, s.offsetInFile, data.data() + s.offsetInPiece, s.length);
			}
			else {
				writeAt(path, s.offsetInFile, data.data() + s.offsetInPiece, s.length);
			}
		}

	}

	std::vector<uint8_t> Storage::readPiece(uint32_t pieceIndex) const {
		uint64_t size = pieceSize(pieceIndex);
		std::vector<uint8_t> out(size);
		uint64_t start = uint64_t(pieceIndex) * pieceLength_;
		for (const auto& s : splitIntoFileSpans(files_, start, size)) {
			fs::path path = fullPath(files_[s.fileIndex]);
			if (batchDepth_ > 0) {
				auto& h = *handles_[s.fileIndex];
				std::lock_guard<std::mutex> lock(h.mutex);
				if (!h.open) {
					h.stream.open(path, std::ios::in | std::ios::out | std::ios::binary);
					if (!h.stream) {
						throw std::runtime_error("cannot open file for reading: " + path.string());
					}
					h.open = true;
				}
				readFromStream(h.stream, path, s.offsetInFile, out.data() + s.offsetInPiece, s.length);
			}
			else {
				readAt(path, s.offsetInFile, out.data() + s.offsetInPiece, s.length);
			}
		}
		return out;

	}


} // namespace wirehaul