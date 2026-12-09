// Cross-platform temp paths and cleanup helpers for tests.
// Include this header instead of hardcoding "C:/lightkv_tmp" or "/tmp".
#pragma once

#include <cstdlib>
#include <filesystem>
#include <string>

#ifdef _WIN32
#define LIGHTKV_TEST_TMP_DEFAULT "C:/lightkv_tmp"
#else
#define LIGHTKV_TEST_TMP_DEFAULT "/tmp/lightkv_test"
#endif

// Allow overriding the test temp root via LIGHTKV_TEST_TMP so the suite can run
// in sandboxes / CI where the default location is not writable.
inline const std::string& lightkv_test_tmp() {
    static const std::string path = [] {
        if (const char* env = std::getenv("LIGHTKV_TEST_TMP"); env && *env) {
            return std::string(env);
        }
        return std::string(LIGHTKV_TEST_TMP_DEFAULT);
    }();
    return path;
}

// Portable recursive delete (replaces system("rm -rf ..."))
inline void lightkv_remove_tree(const std::string& path) {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
}

// The temp root is created once per process, before main(). Several tests open
// files directly under it (without going through DB::Open, which would create
// the directory itself) and would otherwise fail with ENOENT on a clean machine.
namespace lightkv_test_paths {
struct EnsureTmpDir {
    EnsureTmpDir() {
        std::error_code ec;
        std::filesystem::create_directories(lightkv_test_tmp(), ec);
    }
};
inline const EnsureTmpDir kEnsureTmpDir{};
}  // namespace lightkv_test_paths
