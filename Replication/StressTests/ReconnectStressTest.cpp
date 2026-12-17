#include "ReconnectStressTest.h"
#include "StressEnvironment.h"
#include "StressSupport.h"

#include <iostream>
#include <iomanip>
#include <thread>
#include <future>
#include <atomic>
#include <chrono>
#include <memory>

namespace
{
    using Clock = std::chrono::steady_clock;

    struct OutageStatistics
    {
        Clock::time_point disconnectedAt;

        Clock::time_point reconnectedAt;

        bool reconnected = false;

        std::size_t peakPending = 0;

        std::size_t acceptedFirst = 0;

        std::size_t acceptedSecond = 0;

        void Sample(
            StressEnvironment& environment,
            std::size_t firstProgress,
            std::size_t secondProgress)
        {
            if (environment.IsDisconnected())
            {
                std::size_t pending =
                    environment.GetPendingCount();

                if (pending > peakPending)
                {
                    peakPending = pending;
                }

                if (firstProgress > acceptedFirst)
                {
                    acceptedFirst = firstProgress;
                }

                if (secondProgress > acceptedSecond)
                {
                    acceptedSecond = secondProgress;
                }
            }

            if (!reconnected &&
                environment.IsConnected())
            {
                reconnectedAt = Clock::now();

                reconnected = true;
            }
        }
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

    bool RunBatch(
        StressEnvironment& environment,
        ProcessClient& firstClient,
        ProcessClient& secondClient,
        int firstMessageIndex,
        int messageCount,
        std::size_t& totalFirst,
        std::size_t& totalSecond,
        OutageStatistics* outage = nullptr)
    {
        std::size_t acceptedFirst = 0;

        std::size_t acceptedSecond = 0;

        std::atomic<std::size_t> firstProgress{ 0 };

        std::atomic<std::size_t> secondProgress{ 0 };

        auto firstTask = std::async(
            std::launch::async,
            [&]()
            {
                return StressSupport::SendMessages(
                    firstClient,
                    messageCount,
                    acceptedFirst,
                    &firstProgress,
                    firstMessageIndex);
            });

        auto secondTask = std::async(
            std::launch::async,
            [&]()
            {
                return StressSupport::SendMessages(
                    secondClient,
                    messageCount,
                    acceptedSecond,
                    &secondProgress,
                    firstMessageIndex);
            });

        auto nextReport = Clock::now();

        while (true)
        {
            environment.Tick();

            if (outage != nullptr)
            {
                outage->Sample(
                    environment,
                    firstProgress.load(),
                    secondProgress.load());
            }

            auto now = Clock::now();

            if (now >= nextReport)
            {
                std::cout
                    << "Accepted: "
                    << totalFirst + totalSecond +
                    firstProgress.load() +
                    secondProgress.load()
                    << "/10000"
                    << " | Pending: "
                    << environment.GetPendingCount()
                    << " | Peer: "
                    << (environment.IsConnected()
                        ? "CONNECTED"
                        : "DISCONNECTED")
                    << std::endl;

                nextReport =
                    now + std::chrono::seconds(1);
            }

            bool firstReady =
                firstTask.wait_for(
                    std::chrono::milliseconds(0)) ==
                std::future_status::ready;

            bool secondReady =
                secondTask.wait_for(
                    std::chrono::milliseconds(0)) ==
                std::future_status::ready;

            if (firstReady && secondReady)
            {
                break;
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(5));
        }

        bool firstSuccessful = firstTask.get();

        bool secondSuccessful = secondTask.get();

        totalFirst += acceptedFirst;

        totalSecond += acceptedSecond;

        return firstSuccessful &&
            secondSuccessful &&
            acceptedFirst ==
            static_cast<std::size_t>(messageCount) &&
            acceptedSecond ==
            static_cast<std::size_t>(messageCount);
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

bool RunReconnectStressTest(
    const std::wstring& processPath)
{
    constexpr int processId = 100;

    constexpr int messagesPerSide = 5000;

    constexpr int totalMessages = 10000;

    constexpr int interruptionMs = 10000;

    std::cout
        << "\n====================================\n"
        << " RECONNECT STRESS TEST\n"
        << "====================================\n"
        << "Process pairs: 1\n"
        << "Total messages: 10000\n"
        << "Requested interruption: 10 seconds\n"
        << std::endl;

    auto environment =
        std::make_unique<StressEnvironment>(
            processPath);

    if (!environment->Start())
    {
        return Fail(
            "Could not start replicator services");
    }

    auto firstClient =
        std::make_unique<ProcessClient>(
            ReplicatorId::FIRST);

    auto secondClient =
        std::make_unique<ProcessClient>(
            ReplicatorId::SECOND);

    if (!firstClient->RegisterProcess(processId) ||
        !secondClient->RegisterProcess(processId))
    {
        return Fail(
            "Could not register stress clients");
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

    std::cout
        << "[PASSED] Both stress clients registered"
        << std::endl;

    std::size_t totalFirst = 0;

    std::size_t totalSecond = 0;

    auto testStarted = Clock::now();

    std::cout
        << "\nPHASE 1: Sending before interruption"
        << std::endl;

    if (!RunBatch(
        *environment,
        *firstClient,
        *secondClient,
        0,
        1000,
        totalFirst,
        totalSecond))
    {
        return Fail(
            "Initial message transmission failed");
    }

    std::cout
        << "\nPHASE 2: Interrupting peer connection"
        << std::endl;

    if (!environment->InterruptConnection(
        interruptionMs))
    {
        return Fail(
            "Could not request peer interruption");
    }

    if (!WaitUntil(
        *environment,
        [&]()
        {
            return environment->IsDisconnected();
        },
        5000))
    {
        return Fail(
            "Both peers did not disconnect");
    }

    OutageStatistics outage = {};

    outage.disconnectedAt = Clock::now();

    std::cout
        << "[PASSED] Peer connection interrupted"
        << std::endl;

    if (!RunBatch(
        *environment,
        *firstClient,
        *secondClient,
        1000,
        3000,
        totalFirst,
        totalSecond,
        &outage))
    {
        return Fail(
            "Message acceptance during recovery failed");
    }

    if (!WaitUntil(
        *environment,
        [&]()
        {
            outage.Sample(
                *environment,
                0,
                0);

            return environment->IsConnected();
        },
        30000))
    {
        return Fail(
            "Peer connection was not restored");
    }

    if (!outage.reconnected)
    {
        return Fail(
            "Reconnect was not observed");
    }

    if (outage.acceptedFirst == 0 ||
        outage.acceptedSecond == 0 ||
        outage.peakPending == 0)
    {
        return Fail(
            "No bidirectional traffic observed during outage");
    }

    double interruptionSeconds =
        std::chrono::duration<double>(
            outage.reconnectedAt -
            outage.disconnectedAt).count();

    std::cout
        << "[PASSED] Both clients accepted data during outage"
        << "\n[PASSED] Peer connection restored"
        << std::endl;

    std::cout
        << "\nPHASE 3: Sending after reconnection"
        << std::endl;

    if (!RunBatch(
        *environment,
        *firstClient,
        *secondClient,
        4000,
        1000,
        totalFirst,
        totalSecond))
    {
        return Fail(
            "Message transmission after reconnect failed");
    }

    std::cout
        << "\nWaiting for remaining acknowledgments..."
        << std::endl;

    if (!WaitUntil(
        *environment,
        [&]()
        {
            return environment->IsConnected() &&
                environment->GetPendingCount() == 0;
        },
        180000))
    {
        return Fail(
            "Pending messages were not acknowledged");
    }

    auto deliveryFinished = Clock::now();

    double deliverySeconds =
        std::chrono::duration<double>(
            deliveryFinished -
            testStarted).count();

    if (totalFirst != messagesPerSide ||
        totalSecond != messagesPerSide)
    {
        return Fail(
            "Incorrect number of accepted messages");
    }

    std::cout
        << "[PASSED] All 10000 messages acknowledged"
        << std::endl;

    std::cout
        << "\nPHASE 4: Verifying replicated data"
        << std::endl;

    std::size_t verifiedFirst = 0;

    std::size_t verifiedSecond = 0;

    bool firstValid =
        StressSupport::VerifyMessages(
            *firstClient,
            messagesPerSide,
            verifiedFirst);

    bool secondValid =
        StressSupport::VerifyMessages(
            *secondClient,
            messagesPerSide,
            verifiedSecond);

    std::size_t totalVerified =
        verifiedFirst + verifiedSecond;

    std::cout
        << std::fixed
        << std::setprecision(2)
        << "\n====================================\n"
        << " RECONNECT STRESS TEST RESULTS\n"
        << "====================================\n"
        << "Expected messages: "
        << totalMessages
        << "\nAccepted messages: "
        << totalFirst + totalSecond
        << "\nVerified messages: "
        << totalVerified
        << "\nObserved outage (seconds): "
        << interruptionSeconds
        << "\nR1 accepted during outage (sampled): "
        << outage.acceptedFirst
        << "\nR2 accepted during outage (sampled): "
        << outage.acceptedSecond
        << "\nPeak pending during outage (sampled): "
        << outage.peakPending
        << "\nRemaining pending messages: "
        << environment->GetPendingCount()
        << "\nDelivery time (seconds): "
        << deliverySeconds
        << "\nEffective throughput (messages/sec): "
        << (deliverySeconds > 0
            ? totalMessages / deliverySeconds
            : 0.0)
        << std::endl;

    if (!firstValid ||
        !secondValid ||
        totalVerified != totalMessages ||
        environment->GetPendingCount() != 0)
    {
        return Fail(
            "Replicated data integrity verification failed");
    }

    std::cout
        << "Lost messages: 0"
        << "\nDuplicate messages: 0"
        << "\nData ordering: CORRECT"
        << "\nData integrity: CORRECT"
        << "\n====================================\n"
        << " RECONNECT STRESS TEST PASSED\n"
        << "===================================="
        << std::endl;

    firstClient->Disconnect();

    secondClient->Disconnect();

    environment->Stop();

    return true;
}