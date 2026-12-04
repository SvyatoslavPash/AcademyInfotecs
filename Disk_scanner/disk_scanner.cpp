#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace fs = std::filesystem;

struct Options {
    std::string dir;
    int threads = 4;
    int depth   = 3;
    int top     = 10;
    std::string csv;
};

struct FileInfo {
    std::string path;
    std::uintmax_t size;
};

struct MinCmp {
    bool operator()(const FileInfo& a, const FileInfo& b) const {
        return a.size > b.size;
    }
};

class WorkQueue {
public:
    struct Item { fs::path path; int depth; };

    void push(Item it) {
        {
            std::lock_guard<std::mutex> lk(m_);
            q_.push(std::move(it));
        }
        cv_.notify_one();
    }

    bool pop(Item& out) {
        std::unique_lock<std::mutex> lk(m_);
        cv_.wait(lk, [&]{ return !q_.empty() || busy_ == 0; });
        if (q_.empty()) return false;
        out = std::move(q_.front());
        q_.pop();
        ++busy_;
        return true;
    }

    void taskDone() {
        std::lock_guard<std::mutex> lk(m_);
        --busy_;
        cv_.notify_all();
    }

private:
    std::queue<Item>        q_;
    std::mutex              m_;
    std::condition_variable cv_;
    int                     busy_ = 0;
};

struct WorkerResult {
    std::uintmax_t total_bytes = 0;
    std::size_t    total_files = 0;
    std::vector<FileInfo> top_files;
    std::unordered_map<std::string, std::size_t> folder_counts;
};

static std::string human_size(std::uintmax_t b) {
    const char* u[] = {"B", "KB", "MB", "GB", "TB", "PB"};
    double v = static_cast<double>(b);
    int i = 0;
    while (v >= 1024.0 && i < 5) { v /= 1024.0; ++i; }
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.2f %s", v, u[i]);
    return buf;
}

static void worker(WorkQueue& wq, const Options& opt, WorkerResult& res) {
    WorkQueue::Item item;
    while (wq.pop(item)) {
        std::error_code ec;
        std::size_t direct_files = 0;

        fs::directory_iterator it(
            item.path,
            fs::directory_options::skip_permission_denied,
            ec);
        if (ec) {
            std::cerr << "warn: cannot open " << item.path.string()
                      << ": " << ec.message() << "\n";
            wq.taskDone();
            continue;
        }

        const fs::directory_iterator end;
        while (it != end) {
            fs::directory_entry entry = *it;
            it.increment(ec);
            if (ec) { ec.clear(); continue; }

            std::error_code fec;
            auto status = entry.symlink_status(fec);
            if (fec) { fec.clear(); continue; }

            if (fs::is_symlink(status)) continue;

            if (fs::is_directory(status)) {
                if (item.depth < opt.depth) {
                    wq.push(WorkQueue::Item{entry.path(), item.depth + 1});
                }
            } else if (fs::is_regular_file(status)) {
                std::uintmax_t sz = entry.file_size(fec);
                if (fec) { fec.clear(); continue; }

                ++direct_files;
                res.total_files++;
                res.total_bytes += sz;

                if (opt.top > 0) {
                    if (static_cast<int>(res.top_files.size()) < opt.top) {
                        res.top_files.push_back(FileInfo{entry.path().string(), sz});
                        std::push_heap(res.top_files.begin(),
                                       res.top_files.end(), MinCmp{});
                    } else if (sz > res.top_files.front().size) {
                        std::pop_heap(res.top_files.begin(),
                                      res.top_files.end(), MinCmp{});
                        res.top_files.back() = FileInfo{entry.path().string(), sz};
                        std::push_heap(res.top_files.begin(),
                                       res.top_files.end(), MinCmp{});
                    }
                }
            }
        }
        res.folder_counts[item.path.string()] += direct_files;
        wq.taskDone();
    }
}

int main(int argc, char** argv) {
    Options opt;
    try {
        for (int i = 1; i < argc; ++i) {
            std::string a = argv[i];
            auto next = [&](const char* name) -> std::string {
                if (i + 1 >= argc) {
                    std::cerr << "Missing value for " << name << "\n";
                    std::exit(1);
                }
                return argv[++i];
            };
            if      (a == "--dir")     opt.dir     = next("--dir");
            else if (a == "--threads") opt.threads = std::stoi(next("--threads"));
            else if (a == "--depth")   opt.depth   = std::stoi(next("--depth"));
            else if (a == "--top")     opt.top     = std::stoi(next("--top"));
            else if (a == "--csv")     opt.csv     = next("--csv");
            else if (a == "-h" || a == "--help") {
                std::cout << "Usage: disk_scanner --dir PATH "
                             "[--threads N] [--depth N] [--top N] [--csv FILE]\n";
                return 0;
            } else {
                std::cerr << "Unknown option: " << a << "\n";
                return 1;
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n";
        return 1;
    }

    if (opt.dir.empty()) {
        std::cerr << "Error: --dir is required\n";
        return 1;
    }
    if (opt.threads < 1) opt.threads = 1;
    if (opt.depth   < 0) opt.depth   = 0;
    if (opt.top     < 0) opt.top     = 0;

    auto t0 = std::chrono::steady_clock::now();

    WorkQueue wq;
    wq.push(WorkQueue::Item{fs::path(opt.dir), 0});

    std::vector<WorkerResult> results(opt.threads);
    std::vector<std::thread>  threads;
    threads.reserve(opt.threads);
    for (int i = 0; i < opt.threads; ++i) {
        threads.emplace_back(worker,
                             std::ref(wq),
                             std::cref(opt),
                             std::ref(results[i]));
    }
    for (auto& t : threads) t.join();

    auto t1 = std::chrono::steady_clock::now();
    double secs = std::chrono::duration<double>(t1 - t0).count();

    std::uintmax_t total_bytes = 0;
    std::size_t    total_files = 0;
    std::unordered_map<std::string, std::size_t> folder_counts;
    std::vector<FileInfo> all_top;

    for (auto& r : results) {
        total_bytes += r.total_bytes;
        total_files += r.total_files;
        for (auto& kv : r.folder_counts) folder_counts[kv.first] += kv.second;
        for (auto& f : r.top_files) all_top.push_back(std::move(f));
    }

    std::sort(all_top.begin(), all_top.end(),
              [](const FileInfo& a, const FileInfo& b){ return a.size > b.size; });
    if (static_cast<int>(all_top.size()) > opt.top)
        all_top.resize(opt.top);

    std::cout << "=== disk_scanner ===\n";
    std::cout << "Directory:  " << opt.dir << "\n";
    std::cout << "Threads:    " << opt.threads << "\n";
    std::cout << "Max depth:  " << opt.depth << "\n\n";

    std::cout << "Total files: " << total_files << "\n";
    std::cout << "Total size:  " << human_size(total_bytes)
              << " (" << total_bytes << " bytes)\n\n";

    std::vector<std::pair<std::string, std::size_t>> folders(
        folder_counts.begin(), folder_counts.end());
    std::sort(folders.begin(), folders.end());
    std::cout << "Files per folder (" << folders.size() << " folders):\n";
    for (auto& kv : folders) std::cout << "  " << kv.first << ": " << kv.second << "\n";
    std::cout << "\n";

    if (opt.top > 0) {
        std::cout << "Top " << opt.top << " largest files:\n";
        for (std::size_t i = 0; i < all_top.size(); ++i) {
            std::cout << "  " << (i + 1) << ". "
                      << human_size(all_top[i].size)
                      << "\t" << all_top[i].path << "\n";
        }
        std::cout << "\n";
    }

    double fps = (secs > 0.0) ? static_cast<double>(total_files) / secs : 0.0;
    std::cout << "Elapsed:    " << secs << " s\n";
    std::cout << "Throughput: " << fps << " files/s\n";

    if (!opt.csv.empty()) {
        bool need_header = true;
        { std::ifstream test(opt.csv); if (test.good()) need_header = false; }
        std::ofstream f(opt.csv, std::ios::app);
        if (f) {
            if (need_header)
                f << "threads,depth,total_files,total_bytes,"
                     "elapsed_s,files_per_sec\n";
            f << opt.threads << "," << opt.depth << ","
              << total_files << "," << total_bytes << ","
              << secs << "," << fps << "\n";
        }
    }
    return 0;
}
