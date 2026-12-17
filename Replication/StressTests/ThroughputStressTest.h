#pragma once

#include <string>

// Measures replication throughput for the requested number of process pairs.
bool RunThroughputStressTest(
    const std::wstring& processPath,
    int pairCount);