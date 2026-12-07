#pragma once

#include<cstdint>
#include<optional>
#include<span>
#include<vector>
#include<string>	

#include "Metainfo.hpp"
#include "Tracker.hpp"


namespace wirehaul {
	struct UdpSetting {
		int firstTimeoutMs = 3000;
		int attempts = 3;
	};

	struct UdpTrackerAddress {
		std::string host;
		std::string port;
	};

	std::optional<UdpTrackerAddress> parseUdpTrackerUrl(const std::string& url);

	std::vector<uint8_t> buildUdpConnectRequest(uint32_t transactionId);

	uint64_t parseUdpConnectResponse(std::span<const uint8_t>packet, uint32_t transactionId);

	std::vector<uint8_t> buildUdpAnnounceRequest(uint64_t connectionId, uint32_t transactionId, uint32_t key, const MetaInfo& m, const AnnounceParams& p);

	AnnounceResult parseUdpAnnounceResponse(std::span<const uint8_t> packet, uint32_t transactionId);

	AnnounceResult udpAnnounce(const std::string& url, const MetaInfo& m, const AnnounceParams& p,
		const UdpSetting& settings = {});


} // namespace wirehaul