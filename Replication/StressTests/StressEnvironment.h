#pragma once

#include "../Replicator/ReplicatorService.h"

#include <memory>
#include <string>

class StressEnvironment
{
private:
    std::unique_ptr<ReplicatorService> first;

    std::unique_ptr<ReplicatorService> second;

public:
    // Creates the stress testing environment.
    explicit StressEnvironment(
        const std::wstring& processPath);

    // Stops both replicator services.
    ~StressEnvironment();

    // Starts both replicator services.
    bool Start();

    // Stops both replicator services.
    void Stop();

    // Processes periodic service operations.
    void Tick();

    // Returns whether both peers are connected.
    bool IsConnected() const;

    // Returns whether both peers are disconnected.
    bool IsDisconnected() const;

    // Returns the combined pending message count.
    std::size_t GetPendingCount() const;

    // Temporarily interrupts the peer connection.
    bool InterruptConnection(int durationMs);

    // Returns the first replicator service.
    ReplicatorService& First();

    // Returns the second replicator service.
    ReplicatorService& Second();
};