#pragma once

#include <cstdint>

using ProcessId = std::int32_t;
using DeviceId = std::int32_t;
using MessageId = std::uint64_t;
using RequestId = std::uint64_t;
using SequenceNumber = std::uint64_t;
using ConnectionGeneration = std::uint64_t;

enum class ReplicatorId : std::uint8_t
{
    FIRST = 1,
    SECOND = 2
};