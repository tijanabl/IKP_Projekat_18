#include "ReplicatorService.h"

#include "../Networking/SocketUtils.h"

#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <chrono>
#include <atomic>
#include <exception>
#include <conio.h>

namespace
{
    std::atomic<bool> stopRequested(false);

    BOOL WINAPI ConsoleHandler(DWORD event)
    {
        if (event == CTRL_C_EVENT ||
            event == CTRL_BREAK_EVENT)
        {
            stopRequested.store(true);

            return TRUE;
        }

        return FALSE;
    }

    bool ParseReplicatorId(
        const std::wstring& value,
        ReplicatorId& replicatorId)
    {
        if (value == L"1")
        {
            replicatorId = ReplicatorId::FIRST;

            return true;
        }

        if (value == L"2")
        {
            replicatorId = ReplicatorId::SECOND;

            return true;
        }

        return false;
    }

    std::wstring GetProcessExecutablePath()
    {
        constexpr DWORD capacity = 32768;

        auto buffer =
            std::make_unique<wchar_t[]>(capacity);

        DWORD length = GetModuleFileNameW(
            nullptr,
            buffer.get(),
            capacity);

        if (length == 0 ||
            length >= capacity)
        {
            return L"";
        }

        std::wstring path(
            buffer.get(),
            length);

        std::size_t separator =
            path.find_last_of(L"\\/");

        if (separator == std::wstring::npos)
        {
            return L"";
        }

        return path.substr(0, separator + 1)
            + L"Process.exe";
    }

    void PrintCommands()
    {
        std::cout
            << "\nAvailable commands:\n"
            << "S - Show replicator status\n"
            << "R - Reconnect to peer\n"
            << "T - Interrupt peer connection for 10 seconds (R2)\n"
            << "Q - Stop replicator\n"
            << std::endl;
    }

    void PrintStatus(
        const ReplicatorService& service)
    {
        std::cout
            << "\n===== REPLICATOR STATUS =====\n"
            << "Replicator ID: "
            << static_cast<int>(
                service.GetReplicatorId())
            << "\nPeer connection: "
            << (service.IsPeerConnected()
                ? "CONNECTED"
                : "DISCONNECTED")
            << "\nLocal connections: "
            << service.GetLocalConnectionCount()
            << "\nPending messages: "
            << service.GetPendingMessageCount()
            << "\nManaged processes: "
            << service.GetManagedProcessCount()
            << "\n=============================\n"
            << std::endl;
    }

    int RunReplicator(
        ReplicatorId replicatorId,
        const std::wstring& processPath)
    {
        auto service =
            std::make_unique<ReplicatorService>(
                replicatorId,
                processPath);

        if (!service->Start())
        {
            std::cerr
                << "Failed to start replicator."
                << std::endl;

            return 1;
        }

        std::cout
            << "Replicator "
            << static_cast<int>(replicatorId)
            << " started successfully."
            << std::endl;

        PrintCommands();

        PrintStatus(*service);

        bool previousPeerState =
            service->IsPeerConnected();

        while (!stopRequested.load())
        {
            service->Tick();

            bool currentPeerState =
                service->IsPeerConnected();

            if (currentPeerState != previousPeerState)
            {
                std::cout
                    << (currentPeerState
                        ? "Peer connection established."
                        : "Peer connection lost.")
                    << std::endl;

                previousPeerState =
                    currentPeerState;
            }

            if (_kbhit())
            {
                int command = _getch();

                switch (command)
                {
                case 's':
                case 'S':
                    PrintStatus(*service);
                    break;

                case 'r':
                case 'R':
                    service->RequestPeerReconnect();

                    std::cout
                        << "Peer reconnect requested."
                        << std::endl;
                    break;

                case 't':
                case 'T':
                    if (service->PausePeerFor(10000))
                    {
                        std::cout
                            << "Peer interruption requested for 10 seconds."
                            << std::endl;
                    }
                    else
                    {
                        std::cout
                            << "This command is available on replicator 2."
                            << std::endl;
                    }

                    break;

                case 'q':
                case 'Q':
                    stopRequested.store(true);
                    break;

                default:
                    break;
                }
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(10));
        }

        std::cout
            << "Stopping replicator..."
            << std::endl;

        service->Stop();

        std::cout
            << "Replicator stopped successfully."
            << std::endl;

        return 0;
    }
}

int wmain(int argc, wchar_t* argv[])
{
    ReplicatorId replicatorId =
        ReplicatorId::FIRST;

    if (argc > 3)
    {
        std::cerr
            << "Usage: Replicator.exe "
            << "<1|2> [Process.exe path]"
            << std::endl;

        return 1;
    }

    if (argc >= 2)
    {
        if (!ParseReplicatorId(
            argv[1],
            replicatorId))
        {
            std::cerr
                << "Invalid replicator identifier."
                << std::endl;

            return 1;
        }
    }
    else
    {
        std::wstring input;

        std::wcout
            << L"Enter replicator ID (1 or 2): ";

        if (!std::getline(std::wcin, input) ||
            !ParseReplicatorId(
                input,
                replicatorId))
        {
            std::cerr
                << "Invalid replicator identifier."
                << std::endl;

            return 1;
        }
    }

    std::wstring processPath =
        argc == 3
        ? std::wstring(argv[2])
        : GetProcessExecutablePath();

    if (processPath.empty())
    {
        std::cerr
            << "Could not determine Process.exe path."
            << std::endl;

        return 1;
    }

    DWORD attributes =
        GetFileAttributesW(processPath.c_str());

    if (attributes == INVALID_FILE_ATTRIBUTES ||
        (attributes & FILE_ATTRIBUTE_DIRECTORY))
    {
        std::wcerr
            << L"Process executable not found: "
            << processPath
            << std::endl;

        return 1;
    }

    if (!SocketUtils::Initialize())
    {
        std::cerr
            << "Failed to initialize WinSock."
            << std::endl;

        return 1;
    }

    if (!SetConsoleCtrlHandler(
        ConsoleHandler,
        TRUE))
    {
        SocketUtils::Cleanup();

        std::cerr
            << "Failed to initialize console handler."
            << std::endl;

        return 1;
    }

    int result = 1;

    try
    {
        result = RunReplicator(
            replicatorId,
            processPath);
    }
    catch (const std::exception& exception)
    {
        std::cerr
            << "Replicator error: "
            << exception.what()
            << std::endl;
    }
    catch (...)
    {
        std::cerr
            << "Unexpected replicator error."
            << std::endl;
    }

    SetConsoleCtrlHandler(
        ConsoleHandler,
        FALSE);

    SocketUtils::Cleanup();

    return result;
}