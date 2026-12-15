#include "TestUtils.h"
#include "Tests.h"
#include "../DataStructures/BufferPool.h"

#include <cstring>
#include <thread>
#include <atomic>
#include <stdexcept>


void TestBufferPool()
{
    BufferPool pool(64, 3);

    Check(pool.GetBlockSize() == 64,
        "Correct block size");

    Check(pool.GetCapacity() == 3,
        "Correct pool capacity");

    Check(pool.GetAvailableCount() == 3,
        "Initially all blocks available");

    Check(pool.GetUsedCount() == 0,
        "Initially no used blocks");

    void* first = pool.Acquire();
    void* second = pool.Acquire();
    void* third = pool.Acquire();

    Check(first != nullptr &&
        second != nullptr &&
        third != nullptr,
        "Acquire all blocks");

    Check(first != second &&
        first != third &&
        second != third,
        "All blocks are different");

    Check(pool.GetAvailableCount() == 0,
        "No available blocks");

    Check(pool.GetUsedCount() == 3,
        "All blocks occupied");

    Check(pool.Acquire() == nullptr,
        "Acquire from full pool");

    std::memset(first, 10, 64);
    std::memset(second, 20, 64);
    std::memset(third, 30, 64);

    bool dataValid = true;

    for (size_t i = 0; i < 64; i++)
    {
        if (static_cast<unsigned char*>(first)[i] != 10 ||
            static_cast<unsigned char*>(second)[i] != 20 ||
            static_cast<unsigned char*>(third)[i] != 30)
        {
            dataValid = false;
            break;
        }
    }

    Check(dataValid, "Independent block memory");

    Check(pool.Release(second),
        "Release occupied block");

    Check(pool.GetAvailableCount() == 1,
        "Available count after release");

    Check(!pool.Release(second),
        "Reject double release");

    Check(!pool.Release(nullptr),
        "Reject null pointer");

    int invalidBuffer = 0;

    Check(!pool.Release(&invalidBuffer),
        "Reject foreign pointer");

    Check(!pool.Release(
        static_cast<unsigned char*>(first) + 1),
        "Reject misaligned pointer");

    void* reused = pool.Acquire();

    Check(reused == second,
        "Reuse released block");

    Check(pool.Release(first),
        "Release first block");

    Check(pool.Release(third),
        "Release third block");

    Check(pool.Release(reused),
        "Release reused block");

    Check(pool.GetAvailableCount() == 3,
        "All blocks available again");

    Check(pool.GetUsedCount() == 0,
        "No occupied blocks remaining");

    bool invalidConfiguration = false;

    try
    {
        BufferPool invalidPool(0, 3);
    }
    catch (const std::invalid_argument&)
    {
        invalidConfiguration = true;
    }

    Check(invalidConfiguration,
        "Reject invalid configuration");
}

void TestBufferPoolConcurrency()
{
    BufferPool pool(64, 4);

    std::atomic<bool> success(true);

    auto worker = [&pool, &success](unsigned char value)
        {
            for (int i = 0; i < 10000; i++)
            {
                void* buffer = pool.Acquire();

                if (buffer == nullptr)
                {
                    success.store(false);
                    return;
                }

                unsigned char* bytes =
                    static_cast<unsigned char*>(buffer);

                std::memset(bytes, value, 64);

                std::this_thread::yield();

                for (size_t j = 0; j < 64; j++)
                {
                    if (bytes[j] != value)
                    {
                        success.store(false);
                    }
                }

                if (!pool.Release(buffer))
                {
                    success.store(false);
                    return;
                }
            }
        };

    std::thread first(worker, 10);
    std::thread second(worker, 20);
    std::thread third(worker, 30);
    std::thread fourth(worker, 40);

    first.join();
    second.join();
    third.join();
    fourth.join();

    Check(success.load(),
        "Concurrent acquire and release");

    Check(pool.GetAvailableCount() == 4,
        "All blocks returned after concurrent use");

    Check(pool.GetUsedCount() == 0,
        "No occupied blocks after concurrent use");
}