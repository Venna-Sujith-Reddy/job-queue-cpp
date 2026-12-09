#pragma once
// Tiny self-contained test harness (no external dependencies).

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <string>
#include <vector>

namespace testing {

struct TestCase {
  const char* name;
  std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
  static std::vector<TestCase> r;
  return r;
}

inline int& failures() {
  static int f = 0;
  return f;
}

struct Registrar {
  Registrar(const char* name, std::function<void()> fn) { registry().push_back({name, std::move(fn)}); }
};

inline int run_all(const std::string& filter = "") {
  int ran = 0, failed_tests = 0;
  for (auto& t : registry()) {
    if (!filter.empty() && std::string(t.name).find(filter) == std::string::npos) continue;
    int before = failures();
    t.fn();
    ++ran;
    bool ok = failures() == before;
    if (!ok) ++failed_tests;
    std::printf("[%s] %s\n", ok ? " OK " : "FAIL", t.name);
  }
  std::printf("\n%d tests, %d failed\n", ran, failed_tests);
  return failed_tests == 0 ? 0 : 1;
}

}  // namespace testing

#define TEST(name)                                                      \
  static void test_##name();                                            \
  static ::testing::Registrar reg_##name(#name, test_##name);           \
  static void test_##name()

#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) {                                                               \
      ++::testing::failures();                                                   \
      std::printf("    %s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);   \
    }                                                                            \
  } while (0)

#define CHECK_EQ(a, b)                                                                     \
  do {                                                                                     \
    auto _va = (a);                                                                        \
    auto _vb = (b);                                                                        \
    if (!(_va == _vb)) {                                                                   \
      ++::testing::failures();                                                             \
      std::cout << "    " << __FILE__ << ":" << __LINE__ << ": CHECK_EQ failed: " << #a    \
                << " == " << #b << "  (" << _va << " vs " << _vb << ")\n";                 \
    }                                                                                      \
  } while (0)
