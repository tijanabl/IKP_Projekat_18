#include "TestUtils.h"
#include "Tests.h"
#include "../DataStructures/HashMap.h"

size_t HashInt(const int& key)
{
    return static_cast<size_t>(key);
}

void TestHashMap()
{
    HashMap<int, int> map(5, HashInt);

    Check(map.Size() == 0, "Empty map");

    Check(map.Insert(1, 100), "Insert first element");
    Check(map.Insert(2, 200), "Insert second element");

    Check(map.Size() == 2, "Map size");

    int* value = map.Find(1);

    Check(value != nullptr && *value == 100,
        "Find existing key");

    Check(map.Find(99) == nullptr,
        "Find nonexistent key");

    Check(!map.Insert(1, 500),
        "Reject duplicate key");

    Check(map.Size() == 2,
        "Size after duplicate insertion");

    Check(map.Contains(2), "Contains existing key");
    Check(!map.Contains(99), "Contains nonexistent key");

    Check(map.Insert(6, 600), "Insert collision");
    Check(map.Insert(11, 1100), "Insert second collision");

    value = map.Find(6);

    Check(value != nullptr && *value == 600,
        "Find element after collision");

    Check(map.Remove(6), "Remove middle node");
    Check(!map.Contains(6), "Removed key does not exist");

    Check(map.Contains(1) && map.Contains(11),
        "Other collision elements preserved");

    Check(map.Remove(11), "Remove first node");
    Check(map.Remove(1), "Remove last node");

    Check(!map.Remove(99), "Remove nonexistent key");

    Check(map.Size() == 1, "Size after removal");

    map.Clear();

    Check(map.Size() == 0, "Clear map");
    Check(!map.Contains(2), "Map is empty after clear");

    Check(map.Insert(3, 300), "Reuse map after clear");

    const HashMap<int, int>& constMap = map;
    const int* constValue = constMap.Find(3);

    Check(constValue != nullptr && *constValue == 300,
        "Const Find");
}