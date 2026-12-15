#include "../Networking/SocketUtils.h"
#include "TestUtils.h"
#include "Tests.h"

#include <cstring>

void TestSocketUtils()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize WinSock");

    SOCKET socket = SocketUtils::CreateTcpSocket();

    Check(
        socket != INVALID_SOCKET,
        "Create TCP socket");

    SocketUtils::CloseSocket(socket);

    Check(
        socket == INVALID_SOCKET,
        "Close and invalidate socket");

    SocketUtils::CloseSocket(socket);

    Check(
        socket == INVALID_SOCKET,
        "Repeated socket close is safe");

    Check(
        SocketUtils::CreateListener(
            "invalid-address", 5000) == INVALID_SOCKET,
        "Reject invalid listener address");

    Check(
        SocketUtils::Connect(
            "invalid-address", 5000) == INVALID_SOCKET,
        "Reject invalid connection address");

    Check(
        !SocketUtils::SetNonBlocking(
            INVALID_SOCKET, true),
        "Reject invalid socket mode change");

    Check(
        !SocketUtils::SendAll(
            INVALID_SOCKET, nullptr, 0),
        "Reject send on invalid socket");

    Check(
        !SocketUtils::ReceiveAll(
            INVALID_SOCKET, nullptr, 0),
        "Reject receive on invalid socket");

    Check(
        SocketUtils::IsWouldBlock(WSAEWOULDBLOCK),
        "Recognize would-block error");

    Check(
        !SocketUtils::IsWouldBlock(WSAECONNRESET),
        "Distinguish connection reset error");

    SocketUtils::Cleanup();
}

void TestSocketUtilsCommunication()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize WinSock for communication");

    SOCKET listener =
        SocketUtils::CreateListener("127.0.0.1", 0);

    Check(
        listener != INVALID_SOCKET,
        "Create local TCP listener");

    sockaddr_in endpoint = {};
    int endpointSize = sizeof(endpoint);

    Check(
        getsockname(
            listener,
            reinterpret_cast<sockaddr*>(&endpoint),
            &endpointSize) == 0,
        "Get assigned listener port");

    std::uint16_t port = ntohs(endpoint.sin_port);

    Check(
        port != 0,
        "Listener has a valid port");

    SOCKET client =
        SocketUtils::Connect("127.0.0.1", port);

    Check(
        client != INVALID_SOCKET,
        "Connect TCP client");

    SOCKET server =
        SocketUtils::AcceptClient(listener);

    Check(
        server != INVALID_SOCKET,
        "Accept TCP client");

    DWORD timeout = 3000;

    Check(
        setsockopt(
            client,
            SOL_SOCKET,
            SO_RCVTIMEO,
            reinterpret_cast<const char*>(&timeout),
            sizeof(timeout)) == 0 &&
        setsockopt(
            server,
            SOL_SOCKET,
            SO_RCVTIMEO,
            reinterpret_cast<const char*>(&timeout),
            sizeof(timeout)) == 0,
        "Configure receive timeouts");

    Check(
        setsockopt(
            client,
            SOL_SOCKET,
            SO_SNDTIMEO,
            reinterpret_cast<const char*>(&timeout),
            sizeof(timeout)) == 0 &&
        setsockopt(
            server,
            SOL_SOCKET,
            SO_SNDTIMEO,
            reinterpret_cast<const char*>(&timeout),
            sizeof(timeout)) == 0,
        "Configure send timeouts");

    Check(
        SocketUtils::SetNoDelay(client, true),
        "Enable TCP_NODELAY on client");

    Check(
        SocketUtils::SetNoDelay(server, true),
        "Enable TCP_NODELAY on server");

    unsigned char sentData[4096];

    for (std::size_t i = 0; i < sizeof(sentData); i++)
    {
        sentData[i] =
            static_cast<unsigned char>(i % 256);
    }

    unsigned char receivedData[4096] = {};

    Check(
        SocketUtils::SendAll(
            client, sentData, sizeof(sentData)),
        "Send data from client to server");

    Check(
        SocketUtils::ReceiveAll(
            server, receivedData, sizeof(receivedData)),
        "Receive data on server");

    Check(
        std::memcmp(
            sentData,
            receivedData,
            sizeof(sentData)) == 0,
        "Preserve client payload");

    const char response[] = "ACK";

    char receivedResponse[sizeof(response)] = {};

    Check(
        SocketUtils::SendAll(
            server, response, sizeof(response)),
        "Send response from server to client");

    Check(
        SocketUtils::ReceiveAll(
            client,
            receivedResponse,
            sizeof(receivedResponse)),
        "Receive response on client");

    Check(
        std::memcmp(
            response,
            receivedResponse,
            sizeof(response)) == 0,
        "Preserve server response");

    Check(
        SocketUtils::SetNonBlocking(server, true),
        "Enable non-blocking mode");

    char value = 0;

    int result = recv(server, &value, 1, 0);

    Check(
        result == SOCKET_ERROR &&
        SocketUtils::IsWouldBlock(
            SocketUtils::GetLastErrorCode()),
        "Empty non-blocking socket does not wait");

    Check(
        SocketUtils::SetNonBlocking(server, false),
        "Restore blocking mode");

    SocketUtils::ShutdownSocket(client);
    SocketUtils::CloseSocket(client);

    Check(
        !SocketUtils::ReceiveAll(server, &value, 1),
        "Detect closed peer connection");

    SocketUtils::ShutdownSocket(server);
    SocketUtils::CloseSocket(server);
    SocketUtils::CloseSocket(listener);

    Check(
        client == INVALID_SOCKET &&
        server == INVALID_SOCKET &&
        listener == INVALID_SOCKET,
        "Close all communication sockets");

    SocketUtils::Cleanup();
}
