#include "ProcessClient.h"

#include <iostream>
#include <limits>
#include <cstdlib>
#include <cerrno>
#include <memory>
#include <thread>
#include <cstring>
#include <Windows.h>
#include <conio.h>
#include <string>

namespace
{
    HANDLE shutdownEvent = nullptr;

    bool IsShutdownRequested()
    {
        return shutdownEvent != nullptr &&
            WaitForSingleObject(
                shutdownEvent,
                0) != WAIT_TIMEOUT;
    }

    struct DeviceReading
    {
        DeviceId deviceId;
        int value;
    };

    bool ReadManualInteger(const char* prompt, int& value)
    {
        std::cout << prompt;

        while (!(std::cin >> value))
        {
            if (std::cin.eof() || std::cin.bad())
            {
                return false;
            }

            std::cin.clear();

            std::cin.ignore(
                (std::numeric_limits<std::streamsize>::max)(),
                '\n');

            std::cout << "Invalid input. Try again: ";
        }

        return true;
    }

    bool ParseInteger(
        const char* text,
        int& value)
    {
        if (text == nullptr ||
            *text == '\0')
        {
            return false;
        }

        char* end = nullptr;

        errno = 0;

        long parsed =
            std::strtol(text, &end, 10);

        if (errno == ERANGE ||
            end == text ||
            end == nullptr ||
            *end != '\0' ||
            parsed <
            (std::numeric_limits<int>::min)() ||
            parsed >
            (std::numeric_limits<int>::max)())
        {
            return false;
        }

        value = static_cast<int>(parsed);

        return true;
    }

    bool ReadInteger(const char* prompt, int& value)
    {
        if (shutdownEvent == nullptr)
        {
            return ReadManualInteger(prompt, value);
        }

        std::string input;

        std::cout << prompt << std::flush;

        while (!IsShutdownRequested())
        {
            if (!_kbhit())
            {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(20));

                continue;
            }

            int character = _getch();

            if (character == 0 ||
                character == 224)
            {
                _getch();

                continue;
            }

            if (character == '\r')
            {
                std::cout << std::endl;

                if (ParseInteger(input.c_str(), value))
                {
                    return true;
                }

                input.clear();

                std::cout
                    << "Invalid input. Try again: "
                    << std::flush;

                continue;
            }

            if (character == '\b')
            {
                if (!input.empty())
                {
                    input.pop_back();

                    std::cout
                        << "\b \b"
                        << std::flush;
                }

                continue;
            }

            if (character == 26)
            {
                return false;
            }

            bool validCharacter =
                (character >= '0' && character <= '9') ||
                ((character == '-' || character == '+') &&
                    input.empty());

            if (validCharacter &&
                input.size() < 32)
            {
                input.push_back(
                    static_cast<char>(character));

                std::cout
                    << static_cast<char>(character)
                    << std::flush;
            }
        }

        std::cout << std::endl;

        return false;
    }

    const char* GetStatusText(StatusCode status)
    {
        switch (status)
        {
        case StatusCode::SUCCESS:
            return "Success";

        case StatusCode::INVALID_REQUEST:
            return "Invalid request";

        case StatusCode::PROCESS_NOT_REGISTERED:
            return "Process is not registered";

        case StatusCode::PROCESS_ALREADY_REGISTERED:
            return "Process is already registered";

        case StatusCode::PROCESS_START_FAILED:
            return "Process startup failed";

        case StatusCode::DEVICE_NOT_FOUND:
            return "Device not found";

        case StatusCode::PEER_UNAVAILABLE:
            return "Replicator unavailable";

        case StatusCode::TIMEOUT:
            return "Request timed out";

        case StatusCode::SERVER_BUSY:
            return "Server busy";

        case StatusCode::INTERNAL_ERROR:
            return "Internal error";

        case StatusCode::INVALID_MESSAGE:
            return "Invalid message";

        default:
            return "Unknown error";
        }
    }

    void PrintError(const ProcessClient& client)
    {
        std::cout
            << "Operation failed: "
            << GetStatusText(client.GetLastStatus())
            << std::endl;
    }

    void PrintMenu()
    {
        std::cout
            << "\n========== PROCESS MENU ==========\n"
            << "1. Send data\n"
            << "2. Get remote device numbers\n"
            << "3. Get remote device data\n"
            << "4. Show process information\n"
            << "0. Exit\n"
            << "==================================\n";
    }

    void PrintDeviceId(
        const DeviceId& deviceId,
        void*)
    {
        std::cout
            << "Device ID: "
            << deviceId
            << std::endl;
    }

    void PrintDeviceRecord(
        const ReceivedDeviceData& record,
        void*)
    {
        std::cout
            << "Message ID: "
            << record.messageId
            << " | Size: "
            << record.dataSize
            << " bytes";

        if (record.dataSize == sizeof(int))
        {
            int value = 0;

            std::memcpy(
                &value,
                record.data,
                sizeof(value));

            std::cout
                << " | Value: "
                << value;
        }
        else if (
            record.dataSize <=
            Config::MAX_PAYLOAD_SIZE)
        {
            std::cout << " | Data:";

            for (std::size_t i = 0;
                i < record.dataSize;
                i++)
            {
                std::cout
                    << " "
                    << static_cast<unsigned int>(
                        record.data[i]);
            }
        }

        std::cout << std::endl;
    }

    bool HandleSendData(
        ProcessClient& client)
    {
        DeviceReading reading = {};

        if (!ReadInteger(
            "Enter device ID: ",
            reading.deviceId))
        {
            return false;
        }

        if (!ReadInteger(
            "Enter device value: ",
            reading.value))
        {
            return false;
        }

        if (client.SendData(
            client.GetProcessId(),
            &reading,
            static_cast<int>(sizeof(reading))))
        {
            std::cout
                << "Data accepted by local replicator."
                << std::endl;
        }
        else
        {
            PrintError(client);
        }

        return true;
    }

    void HandleGetDeviceNumbers(
        ProcessClient& client)
    {
        LinkedList<DeviceId> deviceIds;

        if (!client.GetDeviceNumbers(deviceIds))
        {
            PrintError(client);

            return;
        }

        if (deviceIds.IsEmpty())
        {
            std::cout
                << "No remote devices found."
                << std::endl;

            return;
        }

        std::cout
            << "\nRemote devices: "
            << deviceIds.Size()
            << std::endl;

        deviceIds.ForEach(
            PrintDeviceId,
            nullptr);
    }

    bool HandleGetData(
        ProcessClient& client)
    {
        int deviceId = 0;

        if (!ReadInteger(
            "Enter device ID: ",
            deviceId))
        {
            return false;
        }

        LinkedList<ReceivedDeviceData> records;

        if (!client.GetData(
            deviceId,
            records))
        {
            PrintError(client);

            return true;
        }

        if (records.IsEmpty())
        {
            std::cout
                << "No data found."
                << std::endl;

            return true;
        }

        std::cout
            << "\nDevice ID: "
            << deviceId
            << "\nStored records: "
            << records.Size()
            << std::endl;

        records.ForEach(
            PrintDeviceRecord,
            nullptr);

        return true;
    }

    void RunMenu(
        ProcessClient& client,
        int replicatorId)
    {
        while (client.IsConnected() && !IsShutdownRequested())
        {
            PrintMenu();

            int choice = 0;

            if (!ReadInteger(
                "Select option: ",
                choice))
            {
                return;
            }

            switch (choice)
            {
            case 1:
                if (!HandleSendData(client))
                {
                    return;
                }
                break;

            case 2:
                HandleGetDeviceNumbers(client);
                break;

            case 3:
                if (!HandleGetData(client))
                {
                    return;
                }
                break;

            case 4:
                std::cout
                    << "Process ID: "
                    << client.GetProcessId()
                    << "\nReplicator ID: "
                    << replicatorId
                    << std::endl;
                break;

            case 0:
                return;

            default:
                std::cout
                    << "Invalid option."
                    << std::endl;
                break;
            }
        }

        if (!IsShutdownRequested())
        {
            std::cout
                << "Connection to replicator closed."
                << std::endl;
        }
    }

    int RunProcess(
        int replicatorId,
        int processId)
    {
        auto client =
            std::make_unique<ProcessClient>(
                static_cast<ReplicatorId>(
                    replicatorId));

        if (!client->RegisterProcess(processId))
        {
            PrintError(*client);

            return 1;
        }

        std::cout
            << "\nProcess successfully registered."
            << "\nProcess ID: "
            << processId
            << "\nReplicator ID: "
            << replicatorId
            << std::endl;

        RunMenu(
            *client,
            replicatorId);

        client->Disconnect();

        std::cout
            << "Process stopped."
            << std::endl;

        return 0;
    }
}

int main(int argc, char* argv[])
{
    int replicatorId = 0;

    int processId = 0;

    if (argc == 3 || argc == 4)
    {
        if (!ParseInteger(
            argv[1],
            replicatorId) ||
            !ParseInteger(
                argv[2],
                processId))
        {
            std::cout
                << "Invalid command line arguments."
                << std::endl;

            return 1;
        }
    }
    else if (argc == 1)
    {
        if (!ReadInteger(
            "Enter replicator ID (1 or 2): ",
            replicatorId) ||
            !ReadInteger(
                "Enter process ID: ",
                processId))
        {
            return 1;
        }
    }
    else
    {
        std::cout
            << "Usage: Process.exe <replicatorId> <processId>"
            << std::endl;

        return 1;
    }

    if ((replicatorId != 1 &&
        replicatorId != 2) ||
        processId <= 0)
    {
        std::cout
            << "Invalid replicator or process ID."
            << std::endl;

        return 1;
    }

    std::unique_ptr<void, decltype(&CloseHandle)>
        eventOwner(nullptr, &CloseHandle);

    if (argc == 4)
    {
        HANDLE event = OpenEventA(
            SYNCHRONIZE,
            FALSE,
            argv[3]);

        if (event == nullptr)
        {
            std::cerr
                << "Could not open shutdown event."
                << std::endl;

            return 1;
        }

        eventOwner.reset(event);

        shutdownEvent = eventOwner.get();
    }

    if (!SocketUtils::Initialize())
    {
        std::cout
            << "Winsock initialization failed."
            << std::endl;

        return 1;
    }

    int result = RunProcess(
        replicatorId,
        processId);

    SocketUtils::Cleanup();

    shutdownEvent = nullptr;

    return result;
}
