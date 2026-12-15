#include "BufferPool.h"

#include <cstdint>
#include <limits>
#include <stdexcept>

BufferPool::BufferPool(
    size_t blockSize,
    size_t blockCount)
    : memory(nullptr),
    freeIndices(nullptr),
    inUse(nullptr),
    blockSize(blockSize),
    blockCount(blockCount),
    freeCount(blockCount)
{
    if (blockSize == 0 || blockCount == 0)
    {
        throw std::invalid_argument(
            "Invalid buffer pool configuration");
    }

    if (blockCount >
        (std::numeric_limits<size_t>::max)() / blockSize)
    {
        throw std::overflow_error(
            "Buffer pool size overflow");
    }

    try
    {
        memory = new unsigned char[blockSize * blockCount];
        freeIndices = new size_t[blockCount];
        inUse = new bool[blockCount]();
    }
    catch (...)
    {
        delete[] memory;
        delete[] freeIndices;
        delete[] inUse;

        throw;
    }

    for (size_t i = 0; i < blockCount; i++)
    {
        freeIndices[i] = blockCount - 1 - i;
    }
}

BufferPool::~BufferPool()
{
    delete[] memory;
    delete[] freeIndices;
    delete[] inUse;
}

void* BufferPool::Acquire()
{
    std::lock_guard<std::mutex> lock(mutex);

    if (freeCount == 0)
    {
        return nullptr;
    }

    freeCount--;

    size_t index = freeIndices[freeCount];

    inUse[index] = true;

    return memory + index * blockSize;
}

bool BufferPool::Release(void* buffer)
{
    if (buffer == nullptr)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    std::uintptr_t start =
        reinterpret_cast<std::uintptr_t>(memory);

    std::uintptr_t address =
        reinterpret_cast<std::uintptr_t>(buffer);

    if (address < start)
    {
        return false;
    }

    std::uintptr_t offset = address - start;

    if (offset >= blockSize * blockCount)
    {
        return false;
    }

    if (offset % blockSize != 0)
    {
        return false;
    }

    size_t index = static_cast<size_t>(
        offset / blockSize);

    if (!inUse[index])
    {
        return false;
    }

    inUse[index] = false;

    freeIndices[freeCount] = index;
    freeCount++;

    return true;
}

size_t BufferPool::GetBlockSize() const
{
    return blockSize;
}

size_t BufferPool::GetCapacity() const
{
    return blockCount;
}

size_t BufferPool::GetAvailableCount() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return freeCount;
}

size_t BufferPool::GetUsedCount() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return blockCount - freeCount;
}
