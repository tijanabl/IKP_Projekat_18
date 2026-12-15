#include "SocketUtils.h"

#include <climits>

#pragma comment(lib, "Ws2_32.lib")

bool SocketUtils::Initialize()
{
    WSADATA data = {};

    return WSAStartup(
        MAKEWORD(2, 2), &data) == 0;
}

void SocketUtils::Cleanup()
{
    WSACleanup();
}

SOCKET SocketUtils::CreateTcpSocket()
{
    return socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP);
}

SOCKET SocketUtils::CreateListener(
    const char* address,
    std::uint16_t port,
    int backlog)
{
    if (address == nullptr || backlog <= 0)
    {
        return INVALID_SOCKET;
    }

    sockaddr_in endpoint = {};

    endpoint.sin_family = AF_INET;
    endpoint.sin_port = htons(port);

    if (inet_pton(
        AF_INET,
        address,
        &endpoint.sin_addr) != 1)
    {
        return INVALID_SOCKET;
    }

    SOCKET listener = CreateTcpSocket();

    if (listener == INVALID_SOCKET)
    {
        return INVALID_SOCKET;
    }

    BOOL exclusive = TRUE;

    if (setsockopt(
        listener,
        SOL_SOCKET,
        SO_EXCLUSIVEADDRUSE,
        reinterpret_cast<const char*>(&exclusive),
        sizeof(exclusive)) == SOCKET_ERROR)
    {
        CloseSocket(listener);
        return INVALID_SOCKET;
    }

    if (bind(
        listener,
        reinterpret_cast<sockaddr*>(&endpoint),
        sizeof(endpoint)) == SOCKET_ERROR)
    {
        CloseSocket(listener);
        return INVALID_SOCKET;
    }

    if (listen(listener, backlog) == SOCKET_ERROR)
    {
        CloseSocket(listener);
        return INVALID_SOCKET;
    }

    return listener;
}

SOCKET SocketUtils::AcceptClient(SOCKET listener)
{
    if (listener == INVALID_SOCKET)
    {
        return INVALID_SOCKET;
    }

    return accept(listener, nullptr, nullptr);
}

SOCKET SocketUtils::Connect(
    const char* address,
    std::uint16_t port)
{
    if (address == nullptr || port == 0)
    {
        return INVALID_SOCKET;
    }

    sockaddr_in endpoint = {};

    endpoint.sin_family = AF_INET;
    endpoint.sin_port = htons(port);

    if (inet_pton(
        AF_INET,
        address,
        &endpoint.sin_addr) != 1)
    {
        return INVALID_SOCKET;
    }

    SOCKET connection = CreateTcpSocket();

    if (connection == INVALID_SOCKET)
    {
        return INVALID_SOCKET;
    }

    if (connect(
        connection,
        reinterpret_cast<sockaddr*>(&endpoint),
        sizeof(endpoint)) == SOCKET_ERROR)
    {
        CloseSocket(connection);
        return INVALID_SOCKET;
    }

    return connection;
}

bool SocketUtils::SetNonBlocking(
    SOCKET socket,
    bool enabled)
{
    if (socket == INVALID_SOCKET)
    {
        return false;
    }

    u_long mode = enabled ? 1 : 0;

    return ioctlsocket(
        socket, FIONBIO, &mode) != SOCKET_ERROR;
}

bool SocketUtils::SetNoDelay(
    SOCKET socket,
    bool enabled)
{
    if (socket == INVALID_SOCKET)
    {
        return false;
    }

    BOOL value = enabled ? TRUE : FALSE;

    return setsockopt(
        socket,
        IPPROTO_TCP,
        TCP_NODELAY,
        reinterpret_cast<const char*>(&value),
        sizeof(value)) != SOCKET_ERROR;
}

bool SocketUtils::SendAll(
    SOCKET socket,
    const void* data,
    std::size_t dataSize)
{
    if (socket == INVALID_SOCKET ||
        (data == nullptr && dataSize > 0))
    {
        return false;
    }

    const char* bytes =
        static_cast<const char*>(data);

    std::size_t totalSent = 0;

    while (totalSent < dataSize)
    {
        std::size_t remaining =
            dataSize - totalSent;

        int chunkSize =
            remaining > static_cast<std::size_t>(INT_MAX)
            ? INT_MAX
            : static_cast<int>(remaining);

        int sent = send(
            socket,
            bytes + totalSent,
            chunkSize,
            0);

        if (sent <= 0)
        {
            return false;
        }

        totalSent += static_cast<std::size_t>(sent);
    }

    return true;
}

bool SocketUtils::ReceiveAll(
    SOCKET socket,
    void* data,
    std::size_t dataSize)
{
    if (socket == INVALID_SOCKET ||
        (data == nullptr && dataSize > 0))
    {
        return false;
    }

    char* bytes = static_cast<char*>(data);

    std::size_t totalReceived = 0;

    while (totalReceived < dataSize)
    {
        std::size_t remaining =
            dataSize - totalReceived;

        int chunkSize =
            remaining > static_cast<std::size_t>(INT_MAX)
            ? INT_MAX
            : static_cast<int>(remaining);

        int received = recv(
            socket,
            bytes + totalReceived,
            chunkSize,
            0);

        if (received <= 0)
        {
            return false;
        }

        totalReceived +=
            static_cast<std::size_t>(received);
    }

    return true;
}

int SocketUtils::GetLastErrorCode()
{
    return WSAGetLastError();
}

bool SocketUtils::IsWouldBlock(int errorCode)
{
    return errorCode == WSAEWOULDBLOCK;
}

void SocketUtils::ShutdownSocket(SOCKET socket)
{
    if (socket != INVALID_SOCKET)
    {
        shutdown(socket, SD_BOTH);
    }
}

void SocketUtils::CloseSocket(SOCKET& socket)
{
    if (socket != INVALID_SOCKET)
    {
        closesocket(socket);
        socket = INVALID_SOCKET;
    }
}
