#include "StressEnvironment.h"

#include <thread>
#include <chrono>

StressEnvironment::StressEnvironment(
    const std::wstring& processPath)
    : first(
        std::make_unique<ReplicatorService>(
            ReplicatorId::FIRST,
            processPath)),
    second(
        std::make_unique<ReplicatorService>(
            ReplicatorId::SECOND,
            processPath))
{
}

StressEnvironment::~StressEnvironment()
{
    Stop();
}

bool StressEnvironment::Start()
{
    if (!second->Start())
    {
        return false;
    }

    if (!second->PausePeerFor(10000))
    {
        Stop();

        return false;
    }

    std::this_thread::sleep_for(
        std::chrono::milliseconds(100));

    if (!first->Start())
    {
        Stop();

        return false;
    }

    return true;
}

void StressEnvironment::Stop()
{
    first->Stop();

    second->Stop();
}

void StressEnvironment::Tick()
{
    first->Tick();

    second->Tick();
}

bool StressEnvironment::IsConnected() const
{
    return first->IsPeerConnected() &&
        second->IsPeerConnected();
}

bool StressEnvironment::IsDisconnected() const
{
    return !first->IsPeerConnected() &&
        !second->IsPeerConnected();
}

std::size_t StressEnvironment::GetPendingCount() const
{
    return first->GetPendingMessageCount() +
        second->GetPendingMessageCount();
}

bool StressEnvironment::InterruptConnection(
    int durationMs)
{
    return second->PausePeerFor(durationMs);
}

ReplicatorService& StressEnvironment::First()
{
    return *first;
}

ReplicatorService& StressEnvironment::Second()
{
    return *second;
}