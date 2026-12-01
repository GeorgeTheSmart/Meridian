#pragma once
// Durable file I/O primitives for the journal and snapshots.
//
//   MappedFile         : a fixed-size, shared, read-write memory mapping of a file.
//                        POSIX: open + posix_fallocate + mmap(MAP_SHARED) + msync(MS_SYNC).
//                        Win32: CreateFile + CreateFileMapping + MapViewOfFile + FlushViewOfFile.
//   write_file_atomic  : write-temp, fsync, rename-over, fsync(dir). A reader sees the old
//                        file or the complete new one, never a partial one.
//   read_file          : whole file into memory (recovery path only).
//
// Why mmap for the journal: an append is a memcpy into the page cache -- no write()
// syscall per record. The data survives a *process* crash as soon as the memcpy
// completes (the dirty pages belong to the kernel, not the process). Surviving a
// *machine* crash needs msync(MS_SYNC), which the journal batches (group commit).
//
// Not on the hot path except MappedFile::data() (a pointer) and sync() (only under
// FsyncPolicy::Batch).

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace meridian::io {

[[noreturn]] inline void throw_os_error(const char* what, const std::filesystem::path& p) {
#ifdef _WIN32
    const int code = static_cast<int>(::GetLastError());
#else
    const int code = errno;
#endif
    throw std::system_error(code, std::system_category(), std::string(what) + ": " + p.string());
}

class MappedFile {
public:
    MappedFile() = default;
    ~MappedFile() { close(); }

    MappedFile(const MappedFile&) = delete;
    MappedFile& operator=(const MappedFile&) = delete;
    MappedFile(MappedFile&& o) noexcept { swap(o); }
    MappedFile& operator=(MappedFile&& o) noexcept {
        if (this != &o) {
            close();
            swap(o);
        }
        return *this;
    }

    // Open `path` (created if missing) and map its first `size` bytes read-write.
    // A new or shorter file is extended to `size` with zeros, and the blocks are
    // reserved up front so a later store into the mapping cannot fail with ENOSPC
    // (which would arrive as SIGBUS in the matching thread).
    static MappedFile open(const std::filesystem::path& path, std::size_t size) {
        MappedFile m;
        m.size_ = size;
#ifdef _WIN32
        m.file_ = ::CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE,
                                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_ALWAYS,
                                FILE_ATTRIBUTE_NORMAL, nullptr);
        if (m.file_ == INVALID_HANDLE_VALUE) throw_os_error("CreateFile", path);
        const auto sz = static_cast<std::uint64_t>(size);
        // A mapping larger than the file extends the file (zero-filled).
        m.map_ = ::CreateFileMappingW(m.file_, nullptr, PAGE_READWRITE, static_cast<DWORD>(sz >> 32),
                                      static_cast<DWORD>(sz & 0xFFFFFFFFu), nullptr);
        if (m.map_ == nullptr) throw_os_error("CreateFileMapping", path);
        void* p = ::MapViewOfFile(m.map_, FILE_MAP_WRITE | FILE_MAP_READ, 0, 0, size);
        if (p == nullptr) throw_os_error("MapViewOfFile", path);
        m.data_ = static_cast<std::byte*>(p);
#else
        m.fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (m.fd_ < 0) throw_os_error("open", path);
        struct stat st {};
        if (::fstat(m.fd_, &st) != 0) throw_os_error("fstat", path);
        if (static_cast<std::uint64_t>(st.st_size) < size) {
#ifdef __linux__
            const int rc = ::posix_fallocate(m.fd_, 0, static_cast<off_t>(size));
            if (rc != 0 && ::ftruncate(m.fd_, static_cast<off_t>(size)) != 0) throw_os_error("fallocate", path);
#else
            if (::ftruncate(m.fd_, static_cast<off_t>(size)) != 0) throw_os_error("ftruncate", path);
#endif
        }
        void* p = ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, m.fd_, 0);
        if (p == MAP_FAILED) throw_os_error("mmap", path);
        m.data_ = static_cast<std::byte*>(p);
#endif
        return m;
    }

    [[nodiscard]] std::byte* data() noexcept { return data_; }
    [[nodiscard]] const std::byte* data() const noexcept { return data_; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool is_open() const noexcept { return data_ != nullptr; }

    // Write back the dirty pages covering [off, off+len) and wait until the device
    // has them. The file is preallocated, so no metadata needs flushing (this is
    // the fdatasync-style cost, not fsync).
    void sync(std::size_t off, std::size_t len) {
        if (data_ == nullptr || len == 0) return;
        const std::size_t page = page_size();
        const std::size_t begin = off / page * page;
        const std::size_t end = std::min(size_, off + len);
#ifdef _WIN32
        if (!::FlushViewOfFile(data_ + begin, end - begin)) throw_os_error("FlushViewOfFile", {});
        if (!::FlushFileBuffers(file_)) throw_os_error("FlushFileBuffers", {});
#else
        if (::msync(data_ + begin, end - begin, MS_SYNC) != 0) throw_os_error("msync", {});
#endif
    }

    void close() noexcept {
#ifdef _WIN32
        if (data_) ::UnmapViewOfFile(data_);
        if (map_) ::CloseHandle(map_);
        if (file_ != INVALID_HANDLE_VALUE) ::CloseHandle(file_);
        map_ = nullptr;
        file_ = INVALID_HANDLE_VALUE;
#else
        if (data_) ::munmap(data_, size_);
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
#endif
        data_ = nullptr;
        size_ = 0;
    }

    static std::size_t page_size() noexcept {
#ifdef _WIN32
        SYSTEM_INFO si;
        ::GetSystemInfo(&si);
        return si.dwPageSize;
#else
        return static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
#endif
    }

private:
    void swap(MappedFile& o) noexcept {
        std::swap(data_, o.data_);
        std::swap(size_, o.size_);
#ifdef _WIN32
        std::swap(file_, o.file_);
        std::swap(map_, o.map_);
#else
        std::swap(fd_, o.fd_);
#endif
    }

    std::byte* data_ = nullptr;
    std::size_t size_ = 0;
#ifdef _WIN32
    HANDLE file_ = INVALID_HANDLE_VALUE;
    HANDLE map_ = nullptr;
#else
    int fd_ = -1;
#endif
};

// Make a directory entry change (create/rename/unlink) durable. POSIX requires an
// fsync of the directory itself; NTFS journals metadata, and MoveFileEx is given
// MOVEFILE_WRITE_THROUGH instead.
inline void fsync_dir([[maybe_unused]] const std::filesystem::path& dir) {
#ifndef _WIN32
    const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) throw_os_error("open(dir)", dir);
    const int rc = ::fsync(fd);
    ::close(fd);
    if (rc != 0) throw_os_error("fsync(dir)", dir);
#endif
}

// Replace `path` with `n` bytes, atomically and durably.
inline void write_file_atomic(const std::filesystem::path& path, const void* data, std::size_t n) {
    std::filesystem::path tmp = path;
    tmp += ".tmp";
    const auto* p = static_cast<const char*>(data);
#ifdef _WIN32
    HANDLE h = ::CreateFileW(tmp.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (h == INVALID_HANDLE_VALUE) throw_os_error("CreateFile", tmp);
    while (n > 0) {
        const DWORD chunk = n > (1u << 30) ? (1u << 30) : static_cast<DWORD>(n);
        DWORD wrote = 0;
        if (!::WriteFile(h, p, chunk, &wrote, nullptr)) {
            ::CloseHandle(h);
            throw_os_error("WriteFile", tmp);
        }
        p += wrote;
        n -= wrote;
    }
    const bool flushed = ::FlushFileBuffers(h) != 0;
    ::CloseHandle(h);
    if (!flushed) throw_os_error("FlushFileBuffers", tmp);
    if (!::MoveFileExW(tmp.c_str(), path.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH))
        throw_os_error("MoveFileEx", path);
#else
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) throw_os_error("open", tmp);
    while (n > 0) {
        const ssize_t w = ::write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            ::close(fd);
            throw_os_error("write", tmp);
        }
        p += w;
        n -= static_cast<std::size_t>(w);
    }
    if (::fsync(fd) != 0) {
        ::close(fd);
        throw_os_error("fsync", tmp);
    }
    ::close(fd);
    if (::rename(tmp.c_str(), path.c_str()) != 0) throw_os_error("rename", path);
    fsync_dir(path.parent_path().empty() ? std::filesystem::path(".") : path.parent_path());
#endif
}

[[nodiscard]] inline std::optional<std::vector<std::byte>> read_file(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary | std::ios::ate);
    if (!in) return std::nullopt;
    const auto len = static_cast<std::size_t>(in.tellg());
    std::vector<std::byte> buf(len);
    in.seekg(0);
    if (len > 0 && !in.read(reinterpret_cast<char*>(buf.data()), static_cast<std::streamsize>(len))) return std::nullopt;
    return buf;
}

}  // namespace meridian::io
