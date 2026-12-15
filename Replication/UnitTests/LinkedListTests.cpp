#include "TestUtils.h"
#include "Tests.h"
#include "../DataStructures/LinkedList.h"

struct VisitResult
{
    int values[3];
    size_t count;
};

void CollectValue(const int& value, void* context)
{
    VisitResult* result =
        static_cast<VisitResult*>(context);

    if (result->count < 3)
    {
        result->values[result->count] = value;
    }

    result->count++;
}

void TestLinkedList()
{
    LinkedList<int> list;

    Check(list.IsEmpty(), "Empty list");
    Check(list.Size() == 0, "Initial list size");

    Check(list.Front() == nullptr, "Empty front");
    Check(list.Back() == nullptr, "Empty back");

    int value = 0;

    Check(!list.PopFront(value), "Pop empty list");

    Check(list.PushBack(20), "Push back");
    Check(list.PushFront(10), "Push front");
    Check(list.PushBack(30), "Push another element");

    Check(list.Size() == 3, "List size");

    Check(list.Front() != nullptr &&
        *list.Front() == 10, "First element");

    Check(list.Back() != nullptr &&
        *list.Back() == 30, "Last element");

    Check(list.Find(20) != nullptr,
        "Find existing element");

    Check(list.Find(99) == nullptr,
        "Find nonexistent element");

    VisitResult result = {};

    list.ForEach(CollectValue, &result);

    Check(result.count == 3 &&
        result.values[0] == 10 &&
        result.values[1] == 20 &&
        result.values[2] == 30,
        "Traverse list in order");

    Check(list.Remove(20), "Remove middle element");

    Check(list.Find(20) == nullptr,
        "Removed element does not exist");

    Check(list.Remove(30), "Remove last element");

    Check(list.Back() != nullptr &&
        *list.Back() == 10, "Updated tail");

    Check(list.PopFront(value) && value == 10,
        "Pop first element");

    Check(list.IsEmpty(), "List empty after removal");

    Check(list.Front() == nullptr &&
        list.Back() == nullptr,
        "Head and tail reset");

    Check(!list.Remove(99),
        "Remove nonexistent element");

    Check(list.PushBack(40), "Reuse empty list");
    Check(list.PushBack(50), "Add second element");

    Check(list.Remove(40), "Remove head");

    Check(list.Front() != nullptr &&
        *list.Front() == 50, "Updated head");

    Check(list.Remove(50), "Remove only element");

    Check(list.IsEmpty() &&
        list.Front() == nullptr &&
        list.Back() == nullptr,
        "Empty list after removing only element");

    Check(list.PushFront(60), "Push into empty list");
    Check(list.PushBack(70), "Push after reuse");

    list.Clear();

    Check(list.Size() == 0, "Clear list");
    Check(list.IsEmpty(), "List empty after clear");

    Check(list.PushBack(80), "Reuse list after clear");
}