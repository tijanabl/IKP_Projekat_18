#pragma once

#include <cstddef>

template <typename T>
class LinkedList
{
private:
    struct Node
    {
        T value;
        Node* next;
    };

    Node* head;
    Node* tail;
    size_t count;

public:
public:
    // Creates an empty linked list.
    LinkedList();

    // Releases all list nodes.
    ~LinkedList();

    LinkedList(const LinkedList&) = delete;
    LinkedList& operator=(const LinkedList&) = delete;

    // Inserts an element at the beginning of the list.
    bool PushFront(const T& value);

    // Inserts an element at the end of the list.
    bool PushBack(const T& value);

    // Removes and returns the first element.
    bool PopFront(T& value);

    // Returns a pointer to the first element.
    T* Front();

    // Returns a pointer to the last element.
    T* Back();

    // Finds the first matching element.
    T* Find(const T& value);

    // Removes the first matching element.
    bool Remove(const T& value);

    // Executes the given function for each element.
    void ForEach(
        void (*visitor)(const T&, void*),
        void* context) const;

    // Removes all elements from the list.
    void Clear();

    // Returns the number of elements.
    size_t Size() const;

    // Checks whether the list is empty.
    bool IsEmpty() const;
};

#include "LinkedList.tpp"
