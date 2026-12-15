#pragma once

#include <cstddef>
#include <mutex>

class BufferPool
{
private:
    unsigned char* memory;
    size_t* freeIndices;
    bool* inUse;

    size_t blockSize;
    size_t blockCount;
    size_t freeCount;

    mutable std::mutex mutex;

public:
    // Creates a pool of fixed-size memory blocks.
    BufferPool(size_t blockSize, size_t blockCount);

    // Releases the allocated pool memory.
    ~BufferPool();

    BufferPool(const BufferPool&) = delete;
    BufferPool& operator=(const BufferPool&) = delete;

    // Returns a free block or nullptr if the pool is full.
    void* Acquire();

    // Returns a previously acquired block to the pool.
    bool Release(void* block);

    // Returns the size of a single memory block.
    size_t GetBlockSize() const;

    // Returns the total number of blocks.
    size_t GetCapacity() const;

    // Returns the number of available blocks.
    size_t GetAvailableCount() const;

    // Returns the number of occupied blocks.
    size_t GetUsedCount() const;
};
