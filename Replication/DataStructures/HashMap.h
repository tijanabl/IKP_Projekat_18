#pragma once

#include <cstddef>

template <typename K, typename V>
class HashMap
{
private:
    struct Node
    {
        K key;
        V value;
        Node* next;
    };

    Node** buckets;
    size_t capacity;
    size_t count;

    size_t(*hashFunction)(const K&);

    size_t GetIndex(const K& key) const;

public:
    // Creates a hash map with the specified bucket capacity.
    HashMap(size_t capacity, size_t(*hashFunction)(const K&));

    // Releases all allocated memory.
    ~HashMap();

    HashMap(const HashMap&) = delete;
    HashMap& operator=(const HashMap&) = delete;

    // Inserts a new key-value pair.
    bool Insert(const K& key, const V& value);

    // Finds the value associated with the given key.
    V* Find(const K& key);

    // Finds a value without allowing modification.
    const V* Find(const K& key) const;

    // Removes the element with the given key.
    bool Remove(const K& key);

    // Checks whether the given key exists.
    bool Contains(const K& key) const;

    // Removes all elements from the map.
    void Clear();

    // Returns the number of stored elements.
    size_t Size() const;
};

#include "HashMap.tpp"
