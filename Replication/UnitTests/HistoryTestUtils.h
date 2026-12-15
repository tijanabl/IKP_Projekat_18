#pragma once

#include <cstdint>
#include <cstddef>
#include <cstring>

struct HistoryTestResult
{
    std::uint64_t ids[3];
    int values[3];
    size_t count;
    bool valid;
};

inline void CollectHistoryRecord(
    std::uint64_t messageId,
    const void* data,
    size_t dataSize,
    void* context)
{
    HistoryTestResult* result =
        static_cast<HistoryTestResult*>(context);

    if (result->count >= 3 ||
        dataSize != sizeof(int))
    {
        result->valid = false;
        return;
    }

    result->ids[result->count] = messageId;

    std::memcpy(
        &result->values[result->count],
        data,
        sizeof(int));

    result->count++;
}