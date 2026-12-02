# WireHaul

A BitTorrent client written from scratch in C++20, as a learning project. It parses
`.torrent` files, talks to trackers and peers, and downloads and verifies files.
Bencode, SHA-1, the tracker request and the peer protocol are all written by hand.

## Status

Works: v1 `.torrent` files (single and multi-file), HTTP/HTTPS trackers, peer
handshake and messages, SHA-1 checking of every piece, saving to the right files,
resuming an interrupted download, asking the tracker again when peers run out.

Not yet: UDP trackers, several peers at once, seeding (uploading), magnet links,
DHT, encryption, BitTorrent v2 (SHA-256), a UI.

## Build (Windows, Visual Studio 2022)

    git clone https://github.com/microsoft/vcpkg C:\vcpkg
    C:\vcpkg\bootstrap-vcpkg.bat
    C:\vcpkg\vcpkg install curl:x64-windows asio:x64-windows
    C:\vcpkg\vcpkg integrate install

Open the folder in Visual Studio and build. It needs C++20.

## Run

    wirehaul.exe file.torrent [download folder]

The download folder defaults to `downloads`. All files are created at full size
up front, so make sure there is enough free disk space. Run it again after a stop
and it continues from what is already on disk.

## Tests

`bencode_tests`, `sha1_tests`, `storage_tests`, `resume_tests`, `tracker_tests`,
`peerwire_tests`. The peer tests use fake peers on `127.0.0.1`, so they need no internet.

## Layout

| File | What it does |
|---|---|
| `Bencode` | reads the bencode format |
| `Sha1` | SHA-1 hashing (own implementation, for learning) |
| `Metainfo` | reads a `.torrent` file into a struct |
| `Tracker` | asks a tracker for peers |
| `PeerWire` | talks to peers and downloads pieces |
| `Storage` | writes and reads pieces in the right files |
| `Resume` | finds which pieces are already on disk |
| `main` | puts it all together |