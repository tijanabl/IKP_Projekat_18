#pragma once

#include <cstdint>

enum class StatusCode : std::uint16_t
{
    SUCCESS = 0,
    INVALID_REQUEST = 1,
    PROCESS_NOT_REGISTERED = 2,
    PROCESS_ALREADY_REGISTERED = 3,
    PROCESS_START_FAILED = 4,
    DEVICE_NOT_FOUND = 5,
    PEER_UNAVAILABLE = 6,
    TIMEOUT = 7,
    SERVER_BUSY = 8,
    INTERNAL_ERROR = 9,
    INVALID_MESSAGE = 10
};