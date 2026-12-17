#include <iostream>
#include "Tests.h"

int main()
{
    std::cout << "=== HASH MAP TESTS ===" << std::endl;
    TestHashMap();

    std::cout << "\n=== LINKED LIST TESTS ===" << std::endl;
    TestLinkedList();

    std::cout << "\n=== BUFFER POOL TESTS ===" << std::endl;
    TestBufferPool();

    std::cout << "\n=== BUFFER POOL CONCURRENCY TESTS ==="
        << std::endl;
    TestBufferPoolConcurrency();

    std::cout << "\n=== SEEN INDEX TESTS ===" << std::endl;
    TestSeenIndex();

    std::cout << "\n=== SEEN INDEX CONCURRENCY TESTS ==="
        << std::endl;
    TestSeenIndexConcurrency();

    std::cout << "\n=== PENDING INDEX TESTS ===" << std::endl;
    TestPendingIndex();

    std::cout << "\n=== PENDING INDEX CONCURRENCY TESTS ==="
        << std::endl;
    TestPendingIndexConcurrency();

    std::cout << "\n=== HOLDBACK INDEX TESTS ===" << std::endl;
    TestHoldbackIndex();

    std::cout << "\n=== HOLDBACK INDEX CONCURRENCY TESTS ==="
        << std::endl;
    TestHoldbackIndexConcurrency();

    std::cout << "\n=== DEVICE HISTORY TESTS ===" << std::endl;
    TestDeviceHistory();

    std::cout << "\n=== DEVICE HISTORY CONCURRENCY TESTS ==="
        << std::endl;
    TestDeviceHistoryConcurrency();

    std::cout << "\n=== DEVICE INDEX TESTS ===" << std::endl;
    TestDeviceIndex();

    std::cout << "\n=== DEVICE INDEX CONCURRENCY TESTS ==="
        << std::endl;
    TestDeviceIndexConcurrency();

    std::cout << "\n=== REQUEST INDEX TESTS ===" << std::endl;
    TestRequestIndex();

    std::cout << "\n=== REQUEST INDEX TIMEOUT TESTS ==="
        << std::endl;
    TestRequestIndexTimeout();

    std::cout << "\n=== REQUEST INDEX CONCURRENCY TESTS ==="
        << std::endl;
    TestRequestIndexConcurrency();

    std::cout << "\n=== PROTOCOL TESTS ===" << std::endl;
    TestProtocol();

    std::cout << "\n=== PROTOCOL MAXIMUM PAYLOAD TESTS ==="
        << std::endl;
    TestProtocolMaximumPayload();

    std::cout << "\n=== RING BUFFER TESTS ===" << std::endl;
    TestRingBuffer();

    std::cout << "\n=== RING BUFFER CONCURRENCY TESTS ==="
        << std::endl;
    TestRingBufferConcurrency();

    std::cout << "\n=== SOCKET UTILS TESTS ===" << std::endl;
    TestSocketUtils();

    std::cout << "\n=== SOCKET COMMUNICATION TESTS ==="
        << std::endl;
    TestSocketUtilsCommunication();

    std::cout << "\n=== MESSAGE FRAMING TESTS ==="
        << std::endl;
    TestMessageFraming();

    std::cout << "\n=== MESSAGE FRAMING COMMUNICATION TESTS ==="
        << std::endl;
    TestMessageFramingCommunication();

    std::cout << "\n=== PROCESS REGISTRY TESTS ==="
        << std::endl;
    TestProcessRegistry();

    std::cout << "\n=== PROCESS REGISTRY CONCURRENCY TESTS ==="
        << std::endl;
    TestProcessRegistryConcurrency();

    std::cout << "\n=== WORKER POOL TESTS ==="
        << std::endl;
    TestWorkerPool();

    std::cout << "\n=== WORKER POOL FULL QUEUE TESTS ==="
        << std::endl;
    TestWorkerPoolFullQueue();

    std::cout << "\n=== WORKER POOL CONCURRENCY TESTS ==="
        << std::endl;
    TestWorkerPoolConcurrency();

    std::cout << "\n=== REGISTRATION HANDLER TESTS ==="
        << std::endl;
    TestRegistrationHandler();

    std::cout << "\n=== REMOTE PROCESS START TESTS ==="
        << std::endl;
    TestRegistrationHandlerRemoteStart();

    std::cout << "\n=== REGISTRATION PEER OUTAGE TESTS ==="
        << std::endl;
    TestRegistrationHandlerPeerUnavailable();

    std::cout << "\n=== REPLICATION SEND DATA TESTS ==="
        << std::endl;
    TestReplicationHandlerSendData();

    std::cout << "\n=== REPLICATION RECEIVE DATA TESTS ==="
        << std::endl;
    TestReplicationHandlerReceiveData();

    std::cout << "\n=== REPLICATION ORDERING TESTS ==="
        << std::endl;
    TestReplicationHandlerOrdering();

    std::cout << "\n=== LOST ACKNOWLEDGMENT TESTS ==="
        << std::endl;
    TestReplicationHandlerLostAcknowledgment();

    std::cout << "\n=== QUERY LOCAL REQUEST TESTS ==="
        << std::endl;
    TestQueryHandlerLocalRequest();

    std::cout << "\n=== QUERY DEVICE NUMBERS TESTS ==="
        << std::endl;
    TestQueryHandlerDeviceNumbers();

    std::cout << "\n=== QUERY DEVICE DATA TESTS ==="
        << std::endl;
    TestQueryHandlerDeviceData();

    std::cout << "\n=== QUERY MULTIPART RESPONSE TESTS ==="
        << std::endl;
    TestQueryHandlerMultipartResponse();

    std::cout << "\n=== QUERY TIMEOUT TESTS ==="
        << std::endl;
    TestQueryHandlerUnavailableAndTimeout();

    std::cout << "\n=== QUERY LARGE DEVICE LIST TESTS ==="
        << std::endl;
    TestQueryHandlerLargeDeviceList();

    std::cout << "\n=== PROCESS DEVICE INDEX TESTS ==="
        << std::endl;

    TestProcessDeviceIndex();

    std::cout << "\n=== REPLICATION PROCESS ISOLATION TESTS ==="
        << std::endl;

    TestReplicationHandlerProcessIsolation();

    std::cout << "\n=== QUERY PROCESS ISOLATION TESTS ==="
        << std::endl;

    TestQueryHandlerProcessIsolation();

    std::cout << "\n=== QUERY RESPONSE ORDERING TESTS ==="
        << std::endl;

    TestQueryHandlerResponseOrdering();

    std::cout << "\n=== LOCAL IO COMMUNICATION TESTS ==="
        << std::endl;

    TestLocalIOCommunication();

    std::cout << "\n=== LOCAL IO MULTIPLE CONNECTION TESTS ==="
        << std::endl;

    TestLocalIOMultipleConnections();

    std::cout << "\n=== LOCAL IO CONNECTION GENERATION TESTS ==="
        << std::endl;

    TestLocalIOConnectionGeneration();

    std::cout << "\n=== PEER IO COMMUNICATION TESTS ==="
        << std::endl;

    TestPeerIOCommunication();

    std::cout << "\n=== PEER IO BIDIRECTIONAL DATA TESTS ==="
        << std::endl;

    TestPeerIOBidirectionalData();

    std::cout << "\n=== PEER IO RECONNECTION TESTS ==="
        << std::endl;

    TestPeerIOReconnect();

    std::cout << "\n=== SUPERVISOR LIFECYCLE TESTS ==="
        << std::endl;

    TestSupervisorLifecycle();

    std::cout << "\n=== SUPERVISOR INVALID EXECUTABLE TESTS ==="
        << std::endl;

    TestSupervisorInvalidExecutable();

    std::cout << "\n=== SUPERVISOR REGISTERED PROCESS TESTS ==="
        << std::endl;

    TestSupervisorRegisteredProcess();

    std::cout << "\n=== SUPERVISOR PROCESS STARTUP TESTS ==="
        << std::endl;

    TestSupervisorProcessStartup();

    std::cout << "\n=== SUPERVISOR PROCESS EXIT TESTS ==="
        << std::endl;

    TestSupervisorProcessExit();

    std::cout << "\n=== PROCESS CLIENT REGISTRATION TESTS ==="
        << std::endl;

    TestProcessClientRegistration();

    std::cout << "\n=== PROCESS CLIENT SEND DATA TESTS ==="
        << std::endl;

    TestProcessClientSendData();

    std::cout << "\n=== PROCESS CLIENT DEVICE NUMBERS TESTS ==="
        << std::endl;

    TestProcessClientDeviceNumbers();

    std::cout << "\n=== PROCESS CLIENT DEVICE DATA TESTS ==="
        << std::endl;

    TestProcessClientDeviceData();

    std::cout
        << "\n=== VALIDATED ACK CONCURRENCY TESTS ==="
        << std::endl;

    TestPendingIndexValidatedAckConcurrency();

    std::cout
        << "\n=== ACKNOWLEDGMENT QUEUE OVERFLOW TESTS ==="
        << std::endl;

    TestPeerAcknowledgmentQueueOverflow();

    std::cout
        << "\n=== STALE LOCAL REGISTRATION TESTS ==="
        << std::endl;

    TestLocalIOStaleRegistration();

    std::cout
        << "\n=== OVERFLOW QUEUE TESTS ==="
        << std::endl;

    TestOverflowQueue();

    std::cout << "\nAll tests passed!" << std::endl;

    return 0;
}
