#include "ReconnectStressTest.h"
#include "ThroughputStressTest.h"

#include "../Networking/SocketUtils.h"

#include <Windows.h>
#include <iostream>
#include <string>
#include <exception>

namespace
{
    std::wstring GetProcessExecutablePath()
    {
        constexpr DWORD capacity = 32768;

        std::wstring path(capacity, L'\0');

        DWORD length = GetModuleFileNameW(
            nullptr,
            &path[0],
            capacity);

        if (length == 0 ||
            length >= capacity)
        {
            return L"";
        }

        path.resize(length);

        std::size_t separator =
            path.find_last_of(L"\\/");

        if (separator == std::wstring::npos)
        {
            return L"";
        }

        return path.substr(0, separator + 1)
            + L"Process.exe";
    }
}

int wmain(int argc, wchar_t* argv[])
{
    if (argc > 3)
    {
        std::cerr
            << "Usage: StressTests.exe "
            << "reconnect|throughput1|throughput5|throughput10 "
            << "[Process.exe path]"
            << std::endl;

        return 1;
    }

    std::wstring mode =
        argc >= 2
        ? std::wstring(argv[1])
        : L"reconnect";

    if (mode != L"reconnect" &&
        mode != L"throughput1" &&
        mode != L"throughput5" &&
        mode != L"throughput10")
    {
        std::cerr
            << "Unknown stress test."
            << std::endl;

        return 1;
    }

    std::wstring processPath =
        argc == 3
        ? std::wstring(argv[2])
        : GetProcessExecutablePath();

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
            << "Could not initialize WinSock."
            << std::endl;

        return 1;
    }

    bool successful = false;

    try
    {
        if (mode == L"reconnect")
        {
            successful =
                RunReconnectStressTest(processPath);
        }
        else if (mode == L"throughput1")
        {
            successful =
                RunThroughputStressTest(processPath, 1);
        }
        else if (mode == L"throughput5")
        {
            successful =
                RunThroughputStressTest(processPath, 5);
        }
        else if (mode == L"throughput10")
        {
            successful =
                RunThroughputStressTest(processPath, 10);
        }
    }
    catch (const std::exception& exception)
    {
        std::cerr
            << "Stress test error: "
            << exception.what()
            << std::endl;
    }
    catch (...)
    {
        std::cerr
            << "Unexpected stress test error."
            << std::endl;
    }

    SocketUtils::Cleanup();

    return successful ? 0 : 1;
}