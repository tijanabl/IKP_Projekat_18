#pragma once

#include <new>

template <typename T>
LinkedList<T>::LinkedList()
    : head(nullptr), tail(nullptr), count(0)
{
}

template <typename T>
LinkedList<T>::~LinkedList()
{
    Clear();
}

template <typename T>
bool LinkedList<T>::PushFront(const T& value)
{
    Node* newNode = new (std::nothrow) Node{
        value, head
    };

    if (newNode == nullptr)
    {
        return false;
    }

    head = newNode;

    if (tail == nullptr)
    {
        tail = newNode;
    }

    count++;

    return true;
}

template <typename T>
bool LinkedList<T>::PushBack(const T& value)
{
    Node* newNode = new (std::nothrow) Node;

    if (newNode == nullptr)
    {
        return false;
    }

    newNode->value = value;
    newNode->next = nullptr;

    if (tail == nullptr)
    {
        head = newNode;
    }
    else
    {
        tail->next = newNode;
    }

    tail = newNode;
    count++;

    return true;
}

template <typename T>
bool LinkedList<T>::PopFront(T& value)
{
    if (head == nullptr)
    {
        return false;
    }

    Node* current = head;

    value = current->value;
    head = current->next;

    if (head == nullptr)
    {
        tail = nullptr;
    }

    delete current;
    count--;

    return true;
}

template <typename T>
T* LinkedList<T>::Front()
{
    if (head == nullptr)
    {
        return nullptr;
    }

    return &head->value;
}

template <typename T>
T* LinkedList<T>::Back()
{
    if (tail == nullptr)
    {
        return nullptr;
    }

    return &tail->value;
}

template <typename T>
T* LinkedList<T>::Find(const T& value)
{
    Node* current = head;

    while (current != nullptr)
    {
        if (current->value == value)
        {
            return &current->value;
        }

        current = current->next;
    }

    return nullptr;
}

template <typename T>
bool LinkedList<T>::Remove(const T& value)
{
    Node* current = head;
    Node* previous = nullptr;

    while (current != nullptr)
    {
        if (current->value == value)
        {
            if (previous == nullptr)
            {
                head = current->next;
            }
            else
            {
                previous->next = current->next;
            }

            if (current == tail)
            {
                tail = previous;
            }

            delete current;
            count--;

            return true;
        }

        previous = current;
        current = current->next;
    }

    return false;
}

template <typename T>
void LinkedList<T>::ForEach(
    void (*visitor)(const T&, void*),
    void* context) const
{
    if (visitor == nullptr)
    {
        return;
    }

    const Node* current = head;

    while (current != nullptr)
    {
        visitor(current->value, context);
        current = current->next;
    }
}

template <typename T>
void LinkedList<T>::Clear()
{
    Node* current = head;

    while (current != nullptr)
    {
        Node* next = current->next;

        delete current;

        current = next;
    }

    head = nullptr;
    tail = nullptr;
    count = 0;
}

template <typename T>
size_t LinkedList<T>::Size() const
{
    return count;
}

template <typename T>
bool LinkedList<T>::IsEmpty() const
{
    return count == 0;
}
