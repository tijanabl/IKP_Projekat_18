#pragma once

#include <iostream>
#include <cstdlib>

inline void Check(bool condition, const char* testName)
{
    if (!condition)
    {
        std::cout << "[FAILED] " << testName << std::endl;
        std::exit(EXIT_FAILURE);
    }

    std::cout << "[PASSED] " << testName << std::endl;
}