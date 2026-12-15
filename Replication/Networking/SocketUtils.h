#pragma once

#include <winsock2.h>
#include <ws2tcpip.h>
#include <cstddef>
#include <cstdint>

namespace SocketUtils
{
    // Initializes the WinSock library.
    bool Initialize();

    // Releases WinSock resources.
    void Cleanup();

    // Creates a TCP socket.
    SOCKET CreateTcpSocket();

    // Creates a TCP listening socket.
    SOCKET CreateListener(
        const char* address,
        std::uint16_t port,
        int backlog = SOMAXCONN);

    // Accepts an incoming TCP connection.
    SOCKET AcceptClient(SOCKET listener);

    // Connects to a remote TCP endpoint.
    SOCKET Connect(
        const char* address,
        std::uint16_t port);

    // Enables or disables non-blocking mode.
    bool SetNonBlocking(
        SOCKET socket,
        bool enabled);

    // Enables or disables the TCP_NODELAY option.
    bool SetNoDelay(
        SOCKET socket,
        bool enabled);

    // Sends all bytes using a blocking socket.
    bool SendAll(
        SOCKET socket,
        const void* data,
        std::size_t dataSize);

    // Receives the requested number of bytes.
    bool ReceiveAll(
        SOCKET socket,
        void* data,
        std::size_t dataSize);

    // Returns the last WinSock error code.
    int GetLastErrorCode();

    // Checks whether an operation would block.
    bool IsWouldBlock(int errorCode);

    // Shuts down both directions of a connection.
    void ShutdownSocket(SOCKET socket);

    // Closes a socket and invalidates its handle.
    void CloseSocket(SOCKET& socket);
}
