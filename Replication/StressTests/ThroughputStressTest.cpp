#include "ThroughputStressTest.h"
#include "StressEnvironment.h"
#include "StressSupport.h"

#include <iostream>
#include <iomanip>
#include <memory>
#include <thread>
#include <future>
#include <atomic>
#include <chrono>

namespace
{
    using Clock = std::chrono::steady_clock;

    struct ClientState
    {
        std::unique_ptr<ProcessClient> client;

        std::size_t accepted = 0;

        std::size_t verified = 0;

        std::atomic<std::size_t> progress{ 0 };

        std::future<bool> task;
    };

    template <typename Predicate>
    bool WaitUntil(
        StressEnvironment& environment,
        Predicate predicate,
        int timeoutMs)
    {
        auto deadline =
            Clock::now() +
            std::chrono::milliseconds(timeoutMs);

        while (Clock::now() < deadline)
        {
            environment.Tick();

            if (predicate())
            {
                return true;
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(5));
        }

        return false;
    }

    bool Fail(const char* message)
    {
        std::cerr
            << "\n[FAILED] "
            << message
            << std::endl;

        return false;
    }
}

bool RunThroughputStressTest(
    const std::wstring& processPath,
    int pairCount)
{
    if (pairCount != 1 &&
        pairCount != 5 &&
        pairCount != 10)
    {
        return Fail("Invalid number of process pairs");
    }

    constexpr int totalMessages = 10000;

    int clientCount = pairCount * 2;

    int messagesPerClient =
        totalMessages / clientCount;

    std::cout
        << "\n====================================\n"
        << " THROUGHPUT STRESS TEST\n"
        << "====================================\n"
        << "Process pairs: " << pairCount
        << "\nClients: " << clientCount
        << "\nMessages per client: "
        << messagesPerClient
        << "\nTotal messages: " << totalMessages
        << std::endl;

    auto environment =
        std::make_unique<StressEnvironment>(
            processPath);

    if (!environment->Start())
    {
        return Fail(
            "Could not start replicator services");
    }

    auto clients =
        std::make_unique<ClientState[]>(
            clientCount);

    for (int i = 0; i < pairCount; ++i)
    {
        ProcessId processId = 100 + i;

        int firstIndex = i * 2;

        int secondIndex = firstIndex + 1;

        clients[firstIndex].client =
            std::make_unique<ProcessClient>(
                ReplicatorId::FIRST);

        clients[secondIndex].client =
            std::make_unique<ProcessClient>(
                ReplicatorId::SECOND);

        if (!environment->IsDisconnected())
        {
            return Fail(
                "Peer connected before registration completed");
        }

        if (!clients[firstIndex].client
            ->RegisterProcess(processId) ||
            !clients[secondIndex].client
            ->RegisterProcess(processId))
        {
            return Fail(
                "Could not register stress clients");
        }
    }

    if (!WaitUntil(
        *environment,
        [&]()
        {
            return environment->IsConnected();
        },
        30000))
    {
        return Fail(
            "Initial peer connection unavailable");
    }

    if (environment->First()
        .GetManagedProcessCount() != 0 ||
        environment->Second()
        .GetManagedProcessCount() != 0)
    {
        return Fail(
            "Unexpected automatically started process");
    }

    if (environment->First()
        .GetLocalConnectionCount() !=
        static_cast<std::size_t>(pairCount) ||
        environment->Second()
        .GetLocalConnectionCount() !=
        static_cast<std::size_t>(pairCount))
    {
        return Fail(
            "Incorrect number of local connections");
    }

    std::cout
        << "[PASSED] All stress clients registered"
        << "\n[PASSED] Peer connection established"
        << "\n\nSending messages..."
        << std::endl;

    auto startedAt = Clock::now();

    for (int i = 0; i < clientCount; ++i)
    {
        ClientState* state = &clients[i];

        state->task = std::async(
            std::launch::async,
            [state, messagesPerClient]()
            {
                return StressSupport::SendMessages(
                    *state->client,
                    messagesPerClient,
                    state->accepted,
                    &state->progress);
            });
    }

    auto nextReport = Clock::now();

    std::size_t peakPending = 0;

    bool connectionLost = false;

    while (true)
    {
        environment->Tick();

        if (!environment->IsConnected())
        {
            connectionLost = true;
        }

        std::size_t pending =
            environment->GetPendingCount();

        if (pending > peakPending)
        {
            peakPending = pending;
        }

        std::size_t accepted = 0;

        int completedClients = 0;

        for (int i = 0; i < clientCount; ++i)
        {
            accepted += clients[i].progress.load();

            if (clients[i].task.wait_for(
                std::chrono::milliseconds(0)) ==
                std::future_status::ready)
            {
                completedClients++;
            }
        }

        auto now = Clock::now();

        if (now >= nextReport)
        {
            std::cout
                << "Accepted: "
                << accepted
                << "/" << totalMessages
                << " | Pending: "
                << pending
                << " | Completed clients: "
                << completedClients
                << "/" << clientCount
                << std::endl;

            nextReport =
                now + std::chrono::seconds(1);
        }

        if (completedClients == clientCount)
        {
            break;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(5));
    }

    std::size_t totalAccepted = 0;

    bool allSuccessful = true;

    for (int i = 0; i < clientCount; ++i)
    {
        bool successful =
            clients[i].task.get();

        if (!successful ||
            clients[i].accepted !=
            static_cast<std::size_t>(
                messagesPerClient))
        {
            allSuccessful = false;
        }

        totalAccepted += clients[i].accepted;
    }

    if (!allSuccessful ||
        totalAccepted != totalMessages)
    {
        return Fail(
            "Not all messages were accepted");
    }

    std::cout
        << "[PASSED] All messages accepted"
        << "\nWaiting for remaining acknowledgments..."
        << std::endl;

    auto acknowledgmentDeadline =
        Clock::now() + std::chrono::minutes(10);

    auto lastProgress = Clock::now();

    auto nextPendingReport = Clock::now();

    std::size_t previousPending =
        environment->GetPendingCount();

    while (true)
    {
        environment->Tick();

        auto now = Clock::now();

        if (!environment->IsConnected())
        {
            return Fail(
                "Peer connection lost while waiting for acknowledgments");
        }

        std::size_t pending =
            environment->GetPendingCount();

        if (pending == 0)
        {
            break;
        }

        if (pending < previousPending)
        {
            previousPending = pending;

            lastProgress = now;
        }

        if (now >= nextPendingReport)
        {
            std::cout
                << "Remaining pending messages: "
                << pending
                << std::endl;

            nextPendingReport =
                now + std::chrono::seconds(5);
        }

        if (now - lastProgress >=
            std::chrono::seconds(60))
        {
            return Fail(
                "Acknowledgment processing stalled");
        }

        if (now >= acknowledgmentDeadline)
        {
            return Fail(
                "Acknowledgment deadline exceeded");
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(5));
    }

    auto finishedAt = Clock::now();

    double deliverySeconds =
        std::chrono::duration<double>(
            finishedAt - startedAt).count();

    if (connectionLost)
    {
        return Fail(
            "Unexpected peer interruption detected");
    }

    std::cout
        << "[PASSED] All messages acknowledged"
        << "\n\nVerifying replicated data..."
        << std::endl;

    std::size_t totalVerified = 0;

    for (int i = 0; i < clientCount; ++i)
    {
        ClientState* state = &clients[i];

        auto verification = std::async(
            std::launch::async,
            [state, messagesPerClient]()
            {
                return StressSupport::VerifyMessages(
                    *state->client,
                    messagesPerClient,
                    state->verified);
            });

        while (verification.wait_for(
            std::chrono::milliseconds(0)) !=
            std::future_status::ready)
        {
            environment->Tick();

            if (!environment->IsConnected())
            {
                connectionLost = true;
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(5));
        }

        if (!verification.get())
        {
            std::cerr
                << "Client: " << i + 1
                << " | Status: "
                << static_cast<int>(
                    state->client->GetLastStatus())
                << " | Verified: "
                << state->verified
                << std::endl;

            return Fail(
                "Replicated data verification failed");
        }

        totalVerified += state->verified;

        std::cout
            << "[PASSED] Client "
            << i + 1
            << "/" << clientCount
            << " verified"
            << std::endl;
    }

    if (totalVerified != totalMessages ||
        environment->GetPendingCount() != 0 ||
        connectionLost ||
        !environment->IsConnected())
    {
        return Fail(
            "Final integrity verification failed");
    }

    std::cout
        << std::fixed
        << std::setprecision(2)
        << "\n====================================\n"
        << " THROUGHPUT STRESS TEST RESULTS\n"
        << "====================================\n"
        << "Process pairs: "
        << pairCount
        << "\nClients: "
        << clientCount
        << "\nExpected messages: "
        << totalMessages
        << "\nAccepted messages: "
        << totalAccepted
        << "\nVerified messages: "
        << totalVerified
        << "\nPeak pending messages (sampled): "
        << peakPending
        << "\nRemaining pending messages: "
        << environment->GetPendingCount()
        << "\nDelivery time (seconds): "
        << deliverySeconds
        << "\nThroughput (messages/sec): "
        << (deliverySeconds > 0
            ? totalMessages / deliverySeconds
            : 0.0)
        << "\nLost messages: 0"
        << "\nDuplicate messages: 0"
        << "\nData ordering: CORRECT"
        << "\nData integrity: CORRECT"
        << "\n====================================\n"
        << " THROUGHPUT STRESS TEST PASSED\n"
        << "===================================="
        << std::endl;

    for (int i = 0; i < clientCount; ++i)
    {
        clients[i].client->Disconnect();
    }

    environment->Stop();

    return true;
}