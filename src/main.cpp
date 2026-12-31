#include <atomic>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "SessionManager.hpp"

namespace {

std::atomic<bool> gStop{ false };

extern "C" void onCtrlC(int) {
    gStop.store(true, std::memory_order_relaxed);
}

struct CliOptions {
    std::vector<std::filesystem::path> torrentFiles;
    std::filesystem::path              downloadDir    = "downloads";
    size_t                             maxConnections = 60;
    uint16_t                           port           = 6881;
    bool                               seed           = false;
    bool                               quiet          = false;
    bool                               showHelp       = false;
};

void printUsage() {
    std::cout
        << "usage: wirehaul [options] <file1.torrent> [file2.torrent ...]\n"
        << "options:\n"
        << "  -o, --output <dir>            download folder (default: downloads)\n"
        << "  -c, --max-connections <N>     shared global peer limit (default: 60)\n"
        << "  -p, --port <N>                listening/announced port (default: 6881)\n"
        << "  -s, --seed                    keep seeding after download completes\n"
        << "  -q, --quiet                   hide per-tracker and per-peer log lines\n"
        << "  -h, --help                    show this help\n";
}

bool parseArgs(int argc, char** argv, CliOptions& opts) {
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "-h" || arg == "--help") {
            opts.showHelp = true;
            return true;
        }
        if (arg == "-q" || arg == "--quiet") {
            opts.quiet = true;
            continue;
        }
        if (arg == "-s" || arg == "--seed") {
            opts.seed = true;
            continue;
        }
        if ((arg == "-o" || arg == "--output") && i + 1 < argc) {
            opts.downloadDir = argv[++i];
            continue;
        }
        if ((arg == "-c" || arg == "--max-connections") && i + 1 < argc) {
            opts.maxConnections = std::stoul(argv[++i]);
            continue;
        }
        if ((arg == "-p" || arg == "--port") && i + 1 < argc) {
            unsigned long p = std::stoul(argv[++i]);
            if (p < 1 || p > 65535) {
                std::cerr << "error: port must be between 1 and 65535\n";
                return false;
            }
            opts.port = uint16_t(p);
            continue;
        }
        if (!arg.empty() && arg[0] == '-') {
            std::cerr << "unknown option: " << arg << "\n";
            return false;
        }
        opts.torrentFiles.emplace_back(arg);
    }

    // Backwards-compatible fallback: `wirehaul file.torrent output_dir`
    if (opts.torrentFiles.size() == 2 &&
        opts.torrentFiles[1].extension() != ".torrent" &&
        opts.downloadDir == "downloads") {
        opts.downloadDir = opts.torrentFiles[1];
        opts.torrentFiles.pop_back();
    }

    return !opts.torrentFiles.empty();
}

std::string formatEta(int64_t seconds) {
    if (seconds < 0) return "--:--";
    const int64_t h = seconds / 3600;
    const int64_t m = (seconds % 3600) / 60;
    const int64_t s = seconds % 60;
    std::ostringstream oss;
    if (h > 0) {
        oss << h << ':' << std::setw(2) << std::setfill('0') << m << ':' << std::setw(2) << s;
    } else {
        oss << m << ':' << std::setw(2) << std::setfill('0') << s;
    }
    return oss.str();
}

} // namespace

int main(int argc, char** argv) {
    CliOptions opts;
    try {
        if (!parseArgs(argc, argv, opts)) {
            printUsage();
            return 1;
        }
    } catch (const std::exception& e) {
        std::cerr << "argument error: " << e.what() << "\n";
        printUsage();
        return 1;
    }

    if (opts.showHelp) {
        printUsage();
        return 0;
    }

    std::signal(SIGINT, onCtrlC);

    try {
        wirehaul::SessionManagerConfig cfg;
        cfg.maxTotalConnections   = opts.maxConnections;
        cfg.maxConnectionsPerItem = std::min<size_t>(opts.maxConnections, 40);
        cfg.listenPort            = opts.port;
        cfg.enableSeeding         = true;
        cfg.seedAfterComplete     = opts.seed;

        wirehaul::SessionManager manager(cfg);
        if (manager.listeningPort() > 0) {
            std::cout << "listening for peers on port " << manager.listeningPort() << "\n";
        } else if (!manager.seederError().empty()) {
            std::cout << "note: inbound listener disabled (" << manager.seederError() << ")\n";
        }

        for (const auto& file : opts.torrentFiles) {
            const size_t id = manager.addTorrent(file, opts.downloadDir);
            std::cout << "added #" << id << ": " << file.filename().string()
                      << " -> " << opts.downloadDir.string() << "\n";
        }

        while (manager.anyRunning()) {
            if (gStop.load(std::memory_order_relaxed)) {
                manager.stopAll();
            }

            if (!opts.quiet) {
                for (const auto& line : manager.takeAllLogs()) {
                    std::cout << "\r" << line << "                    \n";
                }
            } else {
                (void)manager.takeAllLogs();
            }

            const auto snaps = manager.snapshots();
            double   totalDnBps = 0.0;
            double   totalUpBps = 0.0;
            uint64_t totalDone  = 0;
            uint64_t totalSize  = 0;
            size_t   doneCount  = 0;
            int64_t  maxEta     = -1;

            for (const auto& s : snaps) {
                totalDnBps += s.stats.downloadBps;
                totalUpBps += s.stats.uploadBps;
                totalDone  += s.stats.bytesDone;
                totalSize  += s.stats.totalBytes;
                if (s.stats.state == wirehaul::TorrentState::Completed ||
                    s.stats.state == wirehaul::TorrentState::Seeding) {
                    ++doneCount;
                }
                if (s.stats.etaSeconds > maxEta) maxEta = s.stats.etaSeconds;
            }

            const double pct    = totalSize ? (100.0 * double(totalDone) / double(totalSize)) : 0.0;
            const double dnMbps = totalDnBps / (1024.0 * 1024.0);
            const double upMbps = totalUpBps / (1024.0 * 1024.0);
            std::cout << "\r[" << doneCount << '/' << snaps.size() << " done] "
                      << std::fixed << std::setprecision(1) << pct << "% | "
                      << "DN " << dnMbps << " MB/s | UP " << upMbps << " MB/s | conns "
                      << manager.activeConnections() << '/' << manager.maxConnections()
                      << " | ETA " << formatEta(maxEta) << "   " << std::flush;

            std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }

        manager.waitAll();
        std::cout << "\n";

        if (!opts.quiet) {
            for (const auto& line : manager.takeAllLogs()) {
                std::cout << line << "\n";
            }
        }

        for (const auto& s : manager.snapshots()) {
            std::cout << "#" << s.id << " " << s.stats.name << ": "
                      << wirehaul::torrentStateName(s.stats.state)
                      << " (" << s.stats.piecesDone << '/' << s.stats.piecesTotal << " pieces)";
            if (!s.stats.statusText.empty()) {
                std::cout << " - " << s.stats.statusText;
            }
            std::cout << "\n";
        }

        return manager.allCompleted() ? 0 : 2;
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
}