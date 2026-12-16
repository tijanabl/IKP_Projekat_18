
#pragma once

#include <new>
#include <stdexcept>

template <typename K, typename V>
HashMap<K, V>::HashMap(
    size_t capacity,
    size_t (*hashFunction)(const K&))
    : buckets(nullptr),
      capacity(capacity),
      count(0),
      hashFunction(hashFunction)
{
    if (capacity == 0 || hashFunction == nullptr)
    {
        throw std::invalid_argument("Invalid hash map configuration");
    }

    buckets = new Node*[capacity]();
}

template <typename K, typename V>
HashMap<K, V>::~HashMap()
{
    Clear();
    delete[] buckets;
}

template <typename K, typename V>
size_t HashMap<K, V>::GetIndex(const K& key) const
{
    return hashFunction(key) % capacity;
}

template <typename K, typename V>
bool HashMap<K, V>::Insert(const K& key, const V& value)
{
    size_t index = GetIndex(key);

    Node* current = buckets[index];

    while (current != nullptr)
    {
        if (current->key == key)
        {
            return false;
        }

        current = current->next;
    }

    Node* newNode = new (std::nothrow) Node;

    if (newNode == nullptr)
    {
        return false;
    }

    newNode->key = key;
    newNode->value = value;
    newNode->next = buckets[index];

    buckets[index] = newNode;
    count++;

    return true;
}

template <typename K, typename V>
V* HashMap<K, V>::Find(const K& key)
{
    size_t index = GetIndex(key);

    Node* current = buckets[index];

    while (current != nullptr)
    {
        if (current->key == key)
        {
            return &current->value;
        }

        current = current->next;
    }

    return nullptr;
}

template <typename K, typename V>
const V* HashMap<K, V>::Find(const K& key) const
{
    size_t index = GetIndex(key);

    const Node* current = buckets[index];

    while (current != nullptr)
    {
        if (current->key == key)
        {
            return &current->value;
        }

        current = current->next;
    }

    return nullptr;
}

template <typename K, typename V>
bool HashMap<K, V>::Remove(const K& key)
{
    size_t index = GetIndex(key);

    Node* current = buckets[index];
    Node* previous = nullptr;

    while (current != nullptr)
    {
        if (current->key == key)
        {
            if (previous == nullptr)
            {
                buckets[index] = current->next;
            }
            else
            {
                previous->next = current->next;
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

template <typename K, typename V>
bool HashMap<K, V>::Contains(const K& key) const
{
    return Find(key) != nullptr;
}

template <typename K, typename V>
void HashMap<K, V>::Clear()
{
    for (size_t i = 0; i < capacity; i++)
    {
        Node* current = buckets[i];

        while (current != nullptr)
        {
            Node* next = current->next;

            delete current;

            current = next;
        }

        buckets[i] = nullptr;
    }

    count = 0;
}

template <typename K, typename V>
size_t HashMap<K, V>::Size() const
{
    return count;
}
