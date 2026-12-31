cmake_minimum_required(VERSION 3.20)
project(Wirehaul CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(MSVC)
    add_compile_options(/W4 /permissive- $<$<NOT:$<CONFIG:Debug>>:/Oi> $<$<NOT:$<CONFIG:Debug>>:/Ot>)
else()
    add_compile_options(-Wall -Wextra -Wpedantic)
endif()

find_package(CURL REQUIRED)
find_package(asio CONFIG REQUIRED)

add_executable(wirehaul
    src/main.cpp
    src/Bencode.cpp
    src/Sha1.cpp
    src/Metainfo.cpp
    src/Tracker.cpp
    src/PeerWire.cpp
    src/Storage.cpp
    src/Resume.cpp
    src/Downloader.cpp
    src/UdpTracker.cpp
    src/SessionManager.cpp
    src/Seeder.hpp
)
target_include_directories(wirehaul PRIVATE include)
target_link_libraries(wirehaul PRIVATE CURL::libcurl asio::asio)
target_compile_definitions(wirehaul PRIVATE _WIN32_WINNT=0x0A00 NOMINMAX)

enable_testing()

add_executable(bencode_tests tests/bencode_tests.cpp src/Bencode.cpp)
target_include_directories(bencode_tests PRIVATE include)
add_test(NAME bencode COMMAND bencode_tests)

add_executable(sha1_tests tests/sha1_tests.cpp src/Sha1.cpp)
target_include_directories(sha1_tests PRIVATE include)
add_test(NAME sha1 COMMAND sha1_tests)


add_executable(peerwire_tests tests/peerwire_tests.cpp src/PeerWire.cpp src/Sha1.cpp src/Storage.cpp) 
target_include_directories(peerwire_tests PRIVATE include)
target_link_libraries(peerwire_tests PRIVATE asio::asio)
target_compile_definitions(peerwire_tests PRIVATE _WIN32_WINNT=0x0A00 NOMINMAX)
add_test(NAME peerwire COMMAND peerwire_tests)


add_executable(storage_tests tests/storage_tests.cpp src/Storage.cpp)
target_include_directories(storage_tests PRIVATE include)
add_test(NAME storage COMMAND storage_tests)


add_executable(resume_tests tests/resume_tests.cpp src/Resume.cpp src/Storage.cpp src/Sha1.cpp)
target_include_directories(resume_tests PRIVATE include)
add_test(NAME resume COMMAND resume_tests)


add_executable(tracker_tests tests/tracker_tests.cpp src/Tracker.cpp src/Bencode.cpp)
target_include_directories(tracker_tests PRIVATE include)
target_link_libraries(tracker_tests PRIVATE CURL::libcurl)
add_test(NAME tracker COMMAND tracker_tests)

add_executable(metainfo_tests tests/metainfo_tests.cpp src/Metainfo.cpp src/Bencode.cpp src/Sha1.cpp)
target_include_directories(metainfo_tests PRIVATE include)
add_test(NAME metainfo COMMAND metainfo_tests)


add_executable(swarm_tests tests/swarm_tests.cpp src/PeerWire.cpp src/Sha1.cpp src/Storage.cpp)
target_include_directories(swarm_tests PRIVATE include tests)
target_link_libraries(swarm_tests PRIVATE asio::asio)
target_compile_definitions(swarm_tests PRIVATE _WIN32_WINNT=0x0A00 NOMINMAX)
add_test(NAME swarm COMMAND swarm_tests)



add_executable(udptracker_tests tests/udptracker_tests.cpp src/UdpTracker.cpp)
target_include_directories(udptracker_tests PRIVATE include)
target_link_libraries(udptracker_tests PRIVATE asio::asio)
target_compile_definitions(udptracker_tests PRIVATE _WIN32_WINNT=0x0A00 NOMINMAX)
add_test(NAME udptracker COMMAND udptracker_tests)


