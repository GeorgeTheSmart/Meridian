#pragma once
// Minimal portable socket layer for the order gateway and market-data feed.
//
//   Linux    : BSD sockets + epoll (level-triggered). epoll_wait is O(ready sessions).
//   POSIX    : BSD sockets + poll().
//   Windows  : Winsock2 + WSAPoll() (so the project builds and its network tests run
//              there too; the production target is Linux).
//
// Everything is non-blocking. The gateway busy-polls with a zero timeout, like the
// matching thread, so a message is picked up as soon as the kernel has it (no wake-up
// latency) at the cost of a spinning core. Kernel-bypass stacks (DPDK, AF_XDP,
// Onload/ef_vi) remove the syscall + copy as well; io_uring cuts the syscall count by
// batching submissions. Both slot in behind the same Poller/recv interface.

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/epoll.h>
#endif
#endif

namespace meridian::net {

#ifdef _WIN32
using socket_t = SOCKET;
inline constexpr socket_t kInvalidSocket = INVALID_SOCKET;
#else
using socket_t = int;
inline constexpr socket_t kInvalidSocket = -1;
#endif

// Winsock must be initialised once per process; a no-op elsewhere.
inline void init() {
#ifdef _WIN32
    static const bool ok = [] {
        WSADATA d;
        return ::WSAStartup(MAKEWORD(2, 2), &d) == 0;
    }();
    if (!ok) throw std::runtime_error("WSAStartup failed");
#endif
}

[[nodiscard]] inline int last_error() noexcept {
#ifdef _WIN32
    return ::WSAGetLastError();
#else
    return errno;
#endif
}

[[nodiscard]] inline bool would_block(int e) noexcept {
#ifdef _WIN32
    return e == WSAEWOULDBLOCK;
#else
    return e == EAGAIN || e == EWOULDBLOCK || e == EINTR;
#endif
}

[[noreturn]] inline void throw_net(const std::string& what) {
    throw std::runtime_error(what + " failed (error " + std::to_string(last_error()) + ")");
}

inline void close_socket(socket_t s) noexcept {
    if (s == kInvalidSocket) return;
#ifdef _WIN32
    ::closesocket(s);
#else
    ::close(s);
#endif
}

// RAII owner of one socket.
class Socket {
public:
    Socket() = default;
    explicit Socket(socket_t s) noexcept : s_(s) {}
    ~Socket() { close_socket(s_); }
    Socket(Socket&& o) noexcept : s_(std::exchange(o.s_, kInvalidSocket)) {}
    Socket& operator=(Socket&& o) noexcept {
        if (this != &o) {
            close_socket(s_);
            s_ = std::exchange(o.s_, kInvalidSocket);
        }
        return *this;
    }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;

    [[nodiscard]] socket_t get() const noexcept { return s_; }
    [[nodiscard]] explicit operator bool() const noexcept { return s_ != kInvalidSocket; }
    void reset() noexcept {
        close_socket(s_);
        s_ = kInvalidSocket;
    }

private:
    socket_t s_ = kInvalidSocket;
};

inline void set_nonblocking(socket_t s) {
#ifdef _WIN32
    u_long on = 1;
    if (::ioctlsocket(s, FIONBIO, &on) != 0) throw_net("ioctlsocket(FIONBIO)");
#else
    const int fl = ::fcntl(s, F_GETFL, 0);
    if (fl < 0 || ::fcntl(s, F_SETFL, fl | O_NONBLOCK) != 0) throw_net("fcntl(O_NONBLOCK)");
#endif
}

template <class T>
inline void set_opt(socket_t s, int level, int name, T v, const char* what) {
    if (::setsockopt(s, level, name, reinterpret_cast<const char*>(&v), static_cast<int>(sizeof v)) != 0) throw_net(what);
}

// Nagle off: an execution report must leave now, not when the next one fills a segment.
inline void set_nodelay(socket_t s) { set_opt<int>(s, IPPROTO_TCP, TCP_NODELAY, 1, "TCP_NODELAY"); }

[[nodiscard]] inline sockaddr_in make_addr(const char* ip, std::uint16_t port) {
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    if (ip == nullptr || *ip == '\0' || std::strcmp(ip, "0.0.0.0") == 0) {
        a.sin_addr.s_addr = htonl(INADDR_ANY);
    } else if (::inet_pton(AF_INET, ip, &a.sin_addr) != 1) {
        throw std::invalid_argument(std::string("bad IPv4 address: ") + ip);
    }
    return a;
}

[[nodiscard]] inline bool is_multicast(const sockaddr_in& a) noexcept {
    return (ntohl(a.sin_addr.s_addr) & 0xF0000000u) == 0xE0000000u;  // 224.0.0.0/4
}

[[nodiscard]] inline std::uint16_t local_port(socket_t s) {
    sockaddr_in a{};
#ifdef _WIN32
    int len = sizeof a;
#else
    socklen_t len = sizeof a;
#endif
    if (::getsockname(s, reinterpret_cast<sockaddr*>(&a), &len) != 0) throw_net("getsockname");
    return ntohs(a.sin_port);
}

// Listening TCP socket (non-blocking). port 0 = ephemeral; read it back with local_port().
[[nodiscard]] inline Socket tcp_listen(const char* ip, std::uint16_t port, int backlog = 128) {
    init();
    Socket s(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (!s) throw_net("socket");
#ifndef _WIN32
    set_opt<int>(s.get(), SOL_SOCKET, SO_REUSEADDR, 1, "SO_REUSEADDR");  // restart without TIME_WAIT trouble
#endif
    const sockaddr_in a = make_addr(ip, port);
    if (::bind(s.get(), reinterpret_cast<const sockaddr*>(&a), sizeof a) != 0) throw_net("bind");
    if (::listen(s.get(), backlog) != 0) throw_net("listen");
    set_nonblocking(s.get());
    return s;
}

// Blocking TCP connect (clients, tests).
[[nodiscard]] inline Socket tcp_connect(const char* ip, std::uint16_t port) {
    init();
    Socket s(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (!s) throw_net("socket");
    const sockaddr_in a = make_addr(ip, port);
    if (::connect(s.get(), reinterpret_cast<const sockaddr*>(&a), sizeof a) != 0) throw_net("connect");
    set_nodelay(s.get());
    return s;
}

// send()/recv() with the platform differences hidden. Return bytes, 0 = peer closed
// (recv only), -1 = error (check would_block(last_error())).
inline long send_some(socket_t s, const void* p, std::size_t n) noexcept {
#ifdef _WIN32
    return ::send(s, static_cast<const char*>(p), static_cast<int>(n), 0);
#elif defined(MSG_NOSIGNAL)
    return static_cast<long>(::send(s, p, n, MSG_NOSIGNAL));  // a dead peer must not SIGPIPE the gateway
#else
    return static_cast<long>(::send(s, p, n, 0));
#endif
}

inline long recv_some(socket_t s, void* p, std::size_t n) noexcept {
#ifdef _WIN32
    return ::recv(s, static_cast<char*>(p), static_cast<int>(n), 0);
#else
    return static_cast<long>(::recv(s, p, n, 0));
#endif
}

// Blocking helper for clients: send everything or fail.
inline bool send_all(socket_t s, const void* p, std::size_t n) noexcept {
    const auto* b = static_cast<const char*>(p);
    while (n > 0) {
        const long w = send_some(s, b, n);
        if (w <= 0) {
            if (w < 0 && would_block(last_error())) continue;
            return false;
        }
        b += w;
        n -= static_cast<std::size_t>(w);
    }
    return true;
}

// Readiness notification over a set of sockets, each tagged with a caller token.
class Poller {
public:
    struct Event {
        std::uint64_t token;
        bool readable;
        bool hangup;  // error / peer closed: reading will tell which
    };

    Poller() {
#ifdef __linux__
        ep_ = ::epoll_create1(EPOLL_CLOEXEC);
        if (ep_ < 0) throw_net("epoll_create1");
#endif
    }
    ~Poller() {
#ifdef __linux__
        if (ep_ >= 0) ::close(ep_);
#endif
    }
    Poller(const Poller&) = delete;
    Poller& operator=(const Poller&) = delete;

    void add(socket_t s, std::uint64_t token) {
#ifdef __linux__
        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLRDHUP;
        ev.data.u64 = token;
        if (::epoll_ctl(ep_, EPOLL_CTL_ADD, s, &ev) != 0) throw_net("epoll_ctl(ADD)");
#else
        pollfd p{};
        p.fd = s;
        p.events = POLLIN;
        fds_.push_back(p);
        tokens_.push_back(token);
#endif
    }

    void remove(socket_t s) noexcept {
#ifdef __linux__
        epoll_event ev{};
        ::epoll_ctl(ep_, EPOLL_CTL_DEL, s, &ev);
#else
        for (std::size_t i = 0; i < fds_.size(); ++i) {
            if (fds_[i].fd != s) continue;
            fds_[i] = fds_.back();
            tokens_[i] = tokens_.back();
            fds_.pop_back();
            tokens_.pop_back();
            return;
        }
#endif
    }

    // Wait up to timeout_ms (0 = just check) and append ready sockets to `out`.
    std::size_t wait(int timeout_ms, std::vector<Event>& out) {
        out.clear();
#ifdef __linux__
        epoll_event evs[64];
        const int n = ::epoll_wait(ep_, evs, 64, timeout_ms);
        if (n < 0) {
            if (errno == EINTR) return 0;
            throw_net("epoll_wait");
        }
        for (int i = 0; i < n; ++i) {
            const std::uint32_t e = evs[i].events;
            out.push_back({evs[i].data.u64, (e & EPOLLIN) != 0, (e & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0});
        }
#else
        if (fds_.empty()) return 0;
#ifdef _WIN32
        const int n = ::WSAPoll(fds_.data(), static_cast<ULONG>(fds_.size()), timeout_ms);
#else
        const int n = ::poll(fds_.data(), static_cast<nfds_t>(fds_.size()), timeout_ms);
#endif
        if (n < 0) {
            if (would_block(last_error())) return 0;
            throw_net("poll");
        }
        for (std::size_t i = 0; i < fds_.size() && n > 0; ++i) {
            const auto re = fds_[i].revents;
            if (re == 0) continue;
            out.push_back({tokens_[i], (re & POLLIN) != 0, (re & (POLLERR | POLLHUP | POLLNVAL)) != 0});
        }
#endif
        return out.size();
    }

private:
#ifdef __linux__
    int ep_ = -1;
#else
    std::vector<pollfd> fds_;
    std::vector<std::uint64_t> tokens_;
#endif
};

}  // namespace meridian::net
