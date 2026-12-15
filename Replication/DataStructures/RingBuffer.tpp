#include <stdexcept>

template <typename T>
RingBuffer<T>::RingBuffer(std::size_t capacity)
    : buffer(nullptr),
      capacity(capacity),
      head(0),
      tail(0),
      count(0)
{
    if (capacity == 0)
    {
        throw std::invalid_argument(
            "Ring buffer capacity must be greater than zero.");
    }

    buffer = new T[capacity]();
}

template <typename T>
RingBuffer<T>::~RingBuffer()
{
    delete[] buffer;
}

template <typename T>
bool RingBuffer<T>::TryPush(const T& value)
{
    std::lock_guard<std::mutex> lock(mutex);

    if (count == capacity)
    {
        return false;
    }

    buffer[tail] = value;

    tail = (tail + 1) % capacity;

    count++;

    return true;
}

template <typename T>
bool RingBuffer<T>::TryPop(T& value)
{
    std::lock_guard<std::mutex> lock(mutex);

    if (count == 0)
    {
        return false;
    }

    value = buffer[head];

    buffer[head] = T{};

    head = (head + 1) % capacity;

    count--;

    return true;
}

template <typename T>
bool RingBuffer<T>::TryPeek(T& value) const
{
    std::lock_guard<std::mutex> lock(mutex);

    if (count == 0)
    {
        return false;
    }

    value = buffer[head];

    return true;
}

template <typename T>
std::size_t RingBuffer<T>::Size() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return count;
}

template <typename T>
std::size_t RingBuffer<T>::GetCapacity() const
{
    return capacity;
}

template <typename T>
bool RingBuffer<T>::IsEmpty() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return count == 0;
}

template <typename T>
bool RingBuffer<T>::IsFull() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return count == capacity;
}

template <typename T>
void RingBuffer<T>::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    while (count > 0)
    {
        buffer[head] = T{};

        head = (head + 1) % capacity;

        count--;
    }

    head = 0;
    tail = 0;
}
