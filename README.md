&lt;p align=&quot;center&quot;&gt;
  &lt;img src=&quot;assets/wirehaul-logo-dark.svg&quot; alt=&quot;WireHaul&quot; width=&quot;480&quot; /&gt;
&lt;/p&gt;

&lt;p align=&quot;center&quot;&gt;
  A BitTorrent client built from scratch in C++.
&lt;/p&gt;

WireHaul implements the core BitTorrent protocol stack from the ground up—Bencode parsing, SHA-1 hashing, HTTP/HTTPS and UDP trackers, an asynchronous C++20 Asio coroutine swarm, sparse file storage, fast resume, and multi-torrent session management—relying only on `libcurl` and standalone `Asio`.

## Features

**Implemented**
- **Metainfo & Bencode:** Full Bencode encoder/decoder, SHA-1 hashing, and `.torrent` parsing for single-file and multi-file torrents (`announce` and `announce-list`).
- **Trackers:** HTTP/HTTPS trackers via `libcurl` and BEP-15 UDP trackers with compact peer parsing and live background re-announcing.
- **Async Peer Swarm:** C++20 Asio coroutine-based peer wire engine with request pipelining, rarest-first piece selection, endgame mode, and a shared connection limiter.
- **Storage:** Piece-to-file I/O with Windows NTFS sparse file support and batched file handle management.
- **Fast Resume:** Bencoded resume state persistence with parallel SHA-1 piece verification.
- **Multi-Torrent Sessions:** Concurrent downloads managed through `SessionManager` with a shared global connection cap and CLI options.

**Planned**
- Seeding and uploading to peers (choking/unchoking)
- Magnet links, DHT, PEX, and uTP
- Bandwidth rate limiting

## Building (Windows)

### Prerequisites
- Visual Studio 2022 (MSVC with C++20 support)
- CMake
- [vcpkg](https://www.google.com/search?q=https%3A%2F%2Fgithub.com%2Fmicrosoft%2Fvcpkg)

### Dependencies
```powershell
vcpkg install curl:x64-windows asio:x64-windows
```

### Configure & Build
```powershell
cmake -B build -DCMAKE_TOOLCHAIN_FILE=<path-to-vcpkg>/scripts/buildsystems/vcpkg.cmake
cmake --build build --config Release
```

To run `wirehaul` from any terminal, add `build\Release` to your system `PATH`.

## Usage

```powershell
wirehaul [options] <file.torrent> [more.torrent ...]
```

| Option | Description |
| --- | --- |
| `-o, --output <dir>` | Download directory (default: `downloads`) |
| `-c, --max-connections <n>` | Global peer connection cap across all active torrents |
| `-p, --port <port>` | Port reported to trackers |
| `-q, --quiet` | Suppress periodic progress output |
| `-h, --help` | Show help message and exit |

### Examples

```powershell
# Download a single torrent into the default folder
wirehaul ubuntu.torrent

# Download multiple torrents into a custom directory with a 60-connection cap
wirehaul -o D:\Downloads -c 60 distro1.torrent distro2.torrent
```

## Tests

The test suite includes 9 targets (`bencode_tests`, `sha1_tests`, `metainfo_tests`, `storage_tests`, `resume_tests`, `tracker_tests`, `udptracker_tests`, `peerwire_tests`, and `swarm_tests`). Peer and swarm tests run locally over `127.0.0.1` with no internet connection required.

```powershell
ctest --test-dir build -C Release --output-on-failure
```

## Project Layout

| Component | Files | Responsibility |
| --- | --- | --- |
| Bencode | `include/Bencode.hpp`, `src/Bencode.cpp` | Bencode encoding and decoding |
| SHA-1 | `include/Sha1.hpp`, `src/Sha1.cpp` | Info hash calculation and piece verification |
| Metainfo | `include/Metainfo.hpp`, `src/Metainfo.cpp` | `.torrent` parsing (single-file, multi-file, tracker tiers) |
| HTTP Tracker | `include/Tracker.hpp`, `src/Tracker.cpp` | HTTP/HTTPS tracker announces via `libcurl` |
| UDP Tracker | `include/UdpTracker.hpp`, `src/UdpTracker.cpp` | BEP-15 UDP tracker protocol |
| Peer Wire | `include/PeerWire.hpp`, `src/PeerWire.cpp` | Async C++20 Asio peer protocol, pipelining, endgame, `ConnectionLimiter` |
| Storage | `include/Storage.hpp`, `src/Storage.cpp` | Piece-to-file mapping, Windows NTFS sparse files, batched handles |
| Resume | `include/Resume.hpp`, `src/Resume.cpp` | Bencoded fast-resume state and parallel SHA-1 recheck |
| Downloader | `include/Downloader.hpp`, `src/Downloader.cpp` | Continuous `TorrentSession` loop and background tracker re-announcing |
| Session Manager | `include/SessionManager.hpp`, `src/SessionManager.cpp` | Multi-torrent orchestration with a shared connection cap |
| CLI | `src/main.cpp` | Argument parsing, session startup, and progress reporting |
| Tests | `tests/` | Unit and local loopback swarm test suites |

## License

Licensed under the GNU General Public License v3.0. See [LICENSE](https://www.google.com/search?q=LICENSE) for details.
