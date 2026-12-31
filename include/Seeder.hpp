#pragma once

#include<atomic>
#include<cstdint>
#include<memory>
#include<mutex>
#include<string>
#include<thread>
#include<thread>
#include<unordered_map>
#include<vector>

#include "Metainfo.hpp"
#include "PeerWire.hpp"
#include "Sha1.hpp"
#include "Storage.hpp"


namespace wirehaul{


class SharedHave{
    public:
        explicit SharedHave(size_t totalPieces) : bits_(totalPieces , 0){}

        void setAllFrom(const std::vector<bool>& have){
            std::lock_guard<std::mutex> lock(mutex_);
            const size_t n = std::min(bits_.size() , have.size());
            for(size_t i = 0 ; i < n ; i++){
                bits_[i] = have[i] ? 1 : 0;
            }
        }

        void markHave(uint32_t pieceIndex){
            std::lock_guard<std::mutex> lock(mutex_);
            if(pieceIndex < bits_.size()){
                bits_[pieceIndex] = 1;
            }
        }

        bool has(uint32_t pieceIndex) const {
            std::lock_guard<std::mutex> lock(mutex_);
            return pieceIndex < bits_.size() && bits_[pieceIndex] != 0;
        }

        std::vector<uint8_t> buildBitfield() const {
            std::lock_guard<std::mutex> lock(mutex_);
            std::vector<uint8_t> out((bits_.size() + 7) / 8, 0);
            for (size_t i = 0; i < bits_.size(); ++i) {
                if (bits_[i]) {
                    out[i / 8] |= uint8_t(0x80 >> (i % 8));
                }
        }
            return out;
        }

        size_t size() const { return bits_.size();}



    private:
        mutable std::mutex mutex_;
        std::vector<uint8_t> bits_;
};

// Descriptor registered per active torrent so the shared TCP listener can route
// incoming handshakes by info_hash and safely serve blocks.
struct SeedTarget{
    Sha1Digest                  infoHash{};
    PeerId                      myId{};
    uint64_t                    pieceLength = 0;
    uint64_t                    totalLength = 0;
    size_t                      pieceCount = 0;
    std::shared_ptr<SharedHave> have;
    std::atomic<uint64_t>*      uploadBytes = nullptr;
    std::atomic<size_t>*        uploadPeers = nullptr;

    // Guards `storage` lifetime during teardown so in-flight disk reads never UAF.
    mutable std::mutex          storageMutex;
    Storage*                    storage = nullptr;

};


class Seeder{
    public:
        Seeder(uint16_t listenPort , ConnectionLimiter* globalLimiter = nullptr);
        ~Seeder();

        Seeder(const Seeder&) = delete;
        Seeder& operator=(const Seeder&) = delete;

        bool start();
        void stop();

        void registerTorrent(std::shared_ptr<SeedTarget> target);
        void unregisterTorrent(const Sha1Digest& infoHash);

        uint16_t    listeningPort() const  { return actualPort_.load(std::memory_order_relaxed);}
        bool        isRunning()     const  {return running_.load(std::memory_order_relaxed);}
        std::string lastError()     const;


    private:
        struct Impl;

        uint16_t                requestedPort_ = 6881;
        std::atomic<uint16_t>   actualPort_{0};
        std::atomic<bool>       running_{false};
        ConnectionLimiter*      globalLimiter_ = nullptr;

        mutable std::mutex      errorMutex_;
        std::string             lastError_;

        mutable std::mutex      targetsMutex_;
        std::unordered_map<std::string, std::shared_ptr<SeedTarget>> targets_;

        std::unique_ptr<Impl>   impl_;
        std::thread             thread_;


};




} // namespace wirehaul