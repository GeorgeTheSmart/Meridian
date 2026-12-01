#pragma once
// Minimal dependency-free test harness (keeps the repo buildable offline and in CI
// without fetching GoogleTest). TEST registers a case; CHECK/CHECK_EQ record failures.

#include <cstdio>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace meridian::test {

struct Case {
    const char* name;
    std::function<void()> fn;
};

inline std::vector<Case>& registry() {
    static std::vector<Case> r;
    return r;
}
inline int& failures() {
    static int f = 0;
    return f;
}

struct Registrar {
    Registrar(const char* n, std::function<void()> f) { registry().push_back({n, std::move(f)}); }
};

template <class T>
std::string show(const T& v) {
    if constexpr (requires(std::ostream& os, const T& x) { os << x; }) {
        std::ostringstream os;
        os << v;
        return os.str();
    } else {
        return "<unprintable>";
    }
}

inline int run_all(const char* filter) {
    std::setvbuf(stdout, nullptr, _IONBF, 0);  // a crashing test must not take the log with it
    int ran = 0;
    for (auto& c : registry()) {
        if (filter && std::string(c.name).find(filter) == std::string::npos) continue;
        const int before = failures();
        std::printf("[ RUN  ] %s\n", c.name);
        c.fn();
        std::printf("%s %s\n", failures() == before ? "[  OK  ]" : "[ FAIL ]", c.name);
        ++ran;
    }
    std::printf("\n%d test(s) run, %d check failure(s)\n", ran, failures());
    return failures() == 0 ? 0 : 1;
}

}  // namespace meridian::test

#define MERIDIAN_CAT2(a, b) a##b
#define MERIDIAN_CAT(a, b) MERIDIAN_CAT2(a, b)
#define TEST(name)                                                                      \
    static void MERIDIAN_CAT(test_fn_, name)();                                             \
    static ::meridian::test::Registrar MERIDIAN_CAT(test_reg_, name)(#name, MERIDIAN_CAT(test_fn_, name)); \
    static void MERIDIAN_CAT(test_fn_, name)()

#define CHECK(cond)                                                                 \
    do {                                                                            \
        if (!(cond)) {                                                              \
            ++::meridian::test::failures();                                             \
            std::printf("  %s:%d: CHECK(%s) failed\n", __FILE__, __LINE__, #cond);  \
        }                                                                           \
    } while (0)

#define CHECK_EQ(a, b)                                                                              \
    do {                                                                                            \
        const auto va_ = (a);                                                                       \
        const auto vb_ = (b);                                                                       \
        if (!(va_ == vb_)) {                                                                        \
            ++::meridian::test::failures();                                                             \
            std::printf("  %s:%d: CHECK_EQ(%s, %s) failed: %s vs %s\n", __FILE__, __LINE__, #a, #b, \
                        ::meridian::test::show(va_).c_str(), ::meridian::test::show(vb_).c_str());          \
        }                                                                                           \
    } while (0)
