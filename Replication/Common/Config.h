#pragma once

#include <cstddef>
#include <cstdint>

namespace Config
{
    constexpr std::uint16_t REPLICATOR_1_LOCAL_PORT = 5001;
    constexpr std::uint16_t REPLICATOR_2_LOCAL_PORT = 5002;
    constexpr std::uint16_t PEER_PORT = 6000;

    constexpr std::size_t MAX_MESSAGE_SIZE = 4096;
    constexpr std::size_t HEADER_SIZE = 48;

    constexpr std::size_t MAX_PAYLOAD_SIZE =
        MAX_MESSAGE_SIZE - HEADER_SIZE;

    constexpr std::size_t WORKER_COUNT = 4;
    constexpr std::size_t WORKER_QUEUE_CAPACITY = 1024;
    constexpr std::size_t PEER_QUEUE_CAPACITY = 1024;

    constexpr std::size_t BUFFER_POOL_CAPACITY = 4096;

    constexpr int RECONNECT_INTERVAL_MS = 2000;
    constexpr int REQUEST_TIMEOUT_MS = 5000;

    constexpr std::uint32_t PROTOCOL_MAGIC = 0x5245504C;
    constexpr std::uint16_t PROTOCOL_VERSION = 1;
}