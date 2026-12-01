#pragma once
// Fixed-capacity object pool with an intrusive free list.
//
// All storage is reserved (and every page touched) in the constructor, so the
// hot path never calls malloc/free: allocate() pops the free-list head and
// deallocate() pushes it back -- a couple of pointer writes, O(1), no locks,
// no syscalls, no page faults.
//
// Single-threaded by design: in Meridian only the matching thread owns it.

#include <cstddef>
#include <memory>
#include <new>
#include <utility>

namespace meridian {

template <class T>
class ObjectPool {
    union Slot {
        Slot* next;
        alignas(T) std::byte storage[sizeof(T)];
    };

public:
    explicit ObjectPool(std::size_t capacity)
        : capacity_(capacity), slots_(std::make_unique<Slot[]>(capacity)) {
        // Thread the free list through every slot. Writing each slot also
        // pre-faults the pages, so the first allocations at runtime do not
        // take minor page faults.
        for (std::size_t i = 0; i < capacity_; ++i) {
            slots_[i].next = (i + 1 < capacity_) ? &slots_[i + 1] : nullptr;
        }
        free_ = capacity_ ? &slots_[0] : nullptr;
    }

    ObjectPool(const ObjectPool&) = delete;
    ObjectPool& operator=(const ObjectPool&) = delete;

    // Returns nullptr when the pool is exhausted (caller decides the policy).
    template <class... Args>
    [[nodiscard]] T* allocate(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args...>) {
        Slot* s = free_;
        if (s == nullptr) [[unlikely]] {
            return nullptr;
        }
        free_ = s->next;
        ++in_use_;
        return ::new (static_cast<void*>(s->storage)) T(std::forward<Args>(args)...);
    }

    void deallocate(T* p) noexcept {
        p->~T();
        Slot* s = reinterpret_cast<Slot*>(p);  // storage is at offset 0 of Slot
        s->next = free_;
        free_ = s;
        --in_use_;
    }

    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] std::size_t in_use() const noexcept { return in_use_; }
    [[nodiscard]] std::size_t available() const noexcept { return capacity_ - in_use_; }

private:
    std::size_t capacity_;
    std::unique_ptr<Slot[]> slots_;
    Slot* free_ = nullptr;
    std::size_t in_use_ = 0;
};

}  // namespace meridian
