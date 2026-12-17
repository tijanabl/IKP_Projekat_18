#include "StressSupport.h"

#include <memory>
#include <cstring>
#include <iostream>

namespace
{
    struct StressReading
    {
        DeviceId deviceId;

        int value;
    };

    static_assert(
        sizeof(StressReading) ==
        sizeof(DeviceId) + sizeof(int));
}

bool StressSupport::SendMessages(
    ProcessClient& client,
    int messageCount,
    std::size_t& acceptedCount,
    std::atomic<std::size_t>* progress,
    int firstMessageIndex)
{
    acceptedCount = 0;

    if (progress != nullptr)
    {
        progress->store(0);
    }

    if (messageCount <= 0 ||
        !client.IsConnected() ||
        client.GetProcessId() <= 0)
    {
        return false;
    }

    for (int i = 0; i < messageCount; ++i)
    {
        StressReading reading = {};

        int messageIndex = firstMessageIndex + i;

        reading.deviceId =
            messageIndex / MESSAGES_PER_DEVICE + 1;

        reading.value = messageIndex + 1;

        if (!client.SendData(
            client.GetProcessId(),
            &reading,
            static_cast<int>(sizeof(reading))))
        {
            std::cerr
                << "Failed to send message "
                << i + 1
                << ". Status: "
                << static_cast<int>(
                    client.GetLastStatus())
                << std::endl;

            return false;
        }

        acceptedCount++;

        if (progress != nullptr)
        {
            progress->store(acceptedCount);
        }
    }

    return true;
}

bool StressSupport::VerifyMessages(
    ProcessClient& client,
    int messageCount,
    std::size_t& verifiedCount)
{
    verifiedCount = 0;

    if (messageCount <= 0 ||
        !client.IsConnected())
    {
        return false;
    }

    int deviceCount =
        (messageCount - 1) /
        MESSAGES_PER_DEVICE + 1;

    LinkedList<DeviceId> devices;

    if (!client.GetDeviceNumbers(devices))
    {
        return false;
    }

    if (devices.Size() !=
        static_cast<std::size_t>(deviceCount))
    {
        std::cerr
            << "Incorrect number of replicated devices."
            << std::endl;

        return false;
    }

    auto record =
        std::make_unique<ReceivedDeviceData>();

    MessageId previousMessageId = 0;

    for (int device = 1;
        device <= deviceCount;
        ++device)
    {
        if (devices.Find(device) == nullptr)
        {
            return false;
        }

        LinkedList<ReceivedDeviceData> records;

        if (!client.GetData(device, records))
        {
            std::cerr
                << "Failed to retrieve device "
                << device
                << std::endl;

            return false;
        }

        int firstValue =
            (device - 1) *
            MESSAGES_PER_DEVICE + 1;

        int expectedCount =
            messageCount - firstValue + 1;

        if (expectedCount > MESSAGES_PER_DEVICE)
        {
            expectedCount =
                MESSAGES_PER_DEVICE;
        }

        if (records.Size() !=
            static_cast<std::size_t>(expectedCount))
        {
            std::cerr
                << "Incorrect record count for device "
                << device
                << std::endl;

            return false;
        }

        for (int i = 0; i < expectedCount; ++i)
        {
            if (!records.PopFront(*record))
            {
                return false;
            }

            if (record->dataSize != sizeof(int) ||
                record->messageId == 0 ||
                record->messageId <= previousMessageId)
            {
                return false;
            }

            int value = 0;

            std::memcpy(
                &value,
                record->data,
                sizeof(value));

            if (value != firstValue + i)
            {
                std::cerr
                    << "Incorrect message value or order."
                    << std::endl;

                return false;
            }

            previousMessageId =
                record->messageId;

            verifiedCount++;
        }

        if (!records.IsEmpty())
        {
            return false;
        }
    }

    return verifiedCount ==
        static_cast<std::size_t>(messageCount);
}