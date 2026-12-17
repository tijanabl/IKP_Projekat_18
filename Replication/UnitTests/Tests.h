#pragma once

void TestHashMap();

void TestLinkedList();

void TestBufferPool();
void TestBufferPoolConcurrency();

void TestSeenIndex();
void TestSeenIndexConcurrency();

void TestPendingIndex();
void TestPendingIndexConcurrency();

void TestHoldbackIndex();
void TestHoldbackIndexConcurrency();

void TestDeviceHistory();
void TestDeviceHistoryConcurrency();

void TestDeviceIndex();
void TestDeviceIndexConcurrency();

void TestRequestIndex();
void TestRequestIndexTimeout();
void TestRequestIndexConcurrency();

void TestProtocol();
void TestProtocolMaximumPayload();

void TestRingBuffer();
void TestRingBufferConcurrency();

void TestSocketUtils();
void TestSocketUtilsCommunication();

void TestMessageFraming();
void TestMessageFramingCommunication();

void TestProcessRegistry();
void TestProcessRegistryConcurrency();

void TestWorkerPool();
void TestWorkerPoolFullQueue();
void TestWorkerPoolConcurrency();

void TestRegistrationHandler();
void TestRegistrationHandlerRemoteStart();
void TestRegistrationHandlerPeerUnavailable();

void TestReplicationHandlerSendData();
void TestReplicationHandlerReceiveData();
void TestReplicationHandlerOrdering();
void TestReplicationHandlerLostAcknowledgment();

void TestQueryHandlerLocalRequest();
void TestQueryHandlerDeviceNumbers();
void TestQueryHandlerDeviceData();
void TestQueryHandlerMultipartResponse();
void TestQueryHandlerUnavailableAndTimeout();
void TestQueryHandlerLargeDeviceList();

void TestProcessDeviceIndex();

void TestReplicationHandlerProcessIsolation();

void TestQueryHandlerProcessIsolation();
void TestQueryHandlerResponseOrdering();

void TestLocalIOCommunication();
void TestLocalIOMultipleConnections();
void TestLocalIOConnectionGeneration();

void TestPeerIOCommunication();
void TestPeerIOBidirectionalData();
void TestPeerIOReconnect();

void TestSupervisorLifecycle();
void TestSupervisorInvalidExecutable();
void TestSupervisorRegisteredProcess();
void TestSupervisorProcessStartup();
void TestSupervisorProcessExit();

void TestProcessClientRegistration();
void TestProcessClientSendData();
void TestProcessClientDeviceNumbers();
void TestProcessClientDeviceData();

void TestPendingIndexValidatedAckConcurrency();

void TestPeerAcknowledgmentQueueOverflow();

void TestLocalIOStaleRegistration();

void TestOverflowQueue();