#pragma once

// A sampling profiler for benchmarks, for machines where `perf` is not
// available (kernel.perf_event_paranoid) and valgrind cannot run Seastar's
// allocator.
//
// A POSIX timer on the calling thread's CPU clock raises SIGPROF every
// `intervalUs` of CPU time; the handler records the call stack into a buffer
// allocated up front. Nothing is symbolised here: write() dumps the addresses
// (relative to the executable's load address) and
// test/benchmark/symbolize_profile.py turns them into a report with
// addr2line.
//
//   SamplingProfiler profiler;
//   profiler.start(250);            // on the reactor thread
//   profiler.section("PutItem");    // label what follows
//   ...
//   profiler.stop();
//   profiler.write("profile.txt");
//
// One instance per process, started on the thread to be profiled.

#include <array>
#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <dlfcn.h>
#include <execinfo.h>
#include <memory>
#include <stdexcept>
#include <string>
#include <sys/syscall.h>
#include <unistd.h>
#include <vector>

extern char __executable_start;  // NOLINT(bugprone-reserved-identifier): provided by the linker
extern char _etext;              // NOLINT(bugprone-reserved-identifier)

namespace timestar::bench {

class SamplingProfiler {
public:
    static constexpr int kMaxDepth = 40;
    struct Sample {
        uint16_t section;
        uint16_t depth;
        std::array<void*, kMaxDepth> frames;
    };

    void start(int intervalUs, size_t maxSamples = 400000) {
        samples_ = std::make_unique<Sample[]>(maxSamples);
        capacity_ = maxSamples;
        count_.store(0);
        // The first call loads the unwinder; it must not happen in the handler.
        void* warm[4];
        (void)::backtrace(warm, 4);

        instance() = this;
        struct sigaction action {};
        action.sa_sigaction = &SamplingProfiler::onSignal;
        action.sa_flags = SA_SIGINFO | SA_RESTART;
        sigemptyset(&action.sa_mask);
        if (sigaction(SIGPROF, &action, nullptr) != 0) {
            throw std::runtime_error("SamplingProfiler: sigaction failed");
        }
        sigset_t set;
        sigemptyset(&set);
        sigaddset(&set, SIGPROF);
        pthread_sigmask(SIG_UNBLOCK, &set, nullptr);

        struct sigevent event {};
        event.sigev_notify = SIGEV_THREAD_ID;
        event.sigev_signo = SIGPROF;
        event._sigev_un._tid = static_cast<pid_t>(syscall(SYS_gettid));
        if (timer_create(CLOCK_THREAD_CPUTIME_ID, &event, &timer_) != 0) {
            throw std::runtime_error("SamplingProfiler: timer_create failed");
        }
        struct itimerspec spec {};
        spec.it_interval.tv_nsec = static_cast<long>(intervalUs) * 1000;
        spec.it_value = spec.it_interval;
        timer_settime(timer_, 0, &spec, nullptr);
        running_ = true;
    }

    void stop() {
        if (running_) {
            timer_delete(timer_);
            signal(SIGPROF, SIG_IGN);
            running_ = false;
        }
    }

    // Labels the samples taken from here on.
    void section(std::string name) {
        sections_.push_back(std::move(name));
        section_.store(static_cast<uint16_t>(sections_.size()));
    }

    // Samples taken while paused are dropped from every section (building
    // the next request is not part of what is being measured).
    void pause() { paused_.store(true); }
    void resume() { paused_.store(false); }

    bool running() const { return running_; }

    void write(const std::string& path) const {
        FILE* out = std::fopen(path.c_str(), "w");
        if (!out) {
            throw std::runtime_error("SamplingProfiler: cannot write " + path);
        }
        const auto base = reinterpret_cast<uintptr_t>(&__executable_start);
        const auto end = reinterpret_cast<uintptr_t>(&_etext);
        for (size_t i = 0; i < sections_.size(); ++i) {
            std::fprintf(out, "S %zu %s\n", i + 1, sections_[i].c_str());
        }
        const size_t n = std::min(count_.load(), capacity_);
        for (size_t i = 0; i < n; ++i) {
            const Sample& s = samples_[i];
            std::fprintf(out, "T %u", s.section);
            // Frames 0 and 1 are the handler and the signal trampoline.
            for (int f = 2; f < s.depth; ++f) {
                const auto address = reinterpret_cast<uintptr_t>(s.frames[static_cast<size_t>(f)]);
                if (address >= base && address < end) {
                    // A return address points after the call; the sampled
                    // frame itself (f == 2) is exact.
                    std::fprintf(out, " %lx", static_cast<unsigned long>(address - base - (f > 2 ? 1 : 0)));
                } else {
                    // Outside the executable: the nearest exported symbol.
                    Dl_info info{};
                    if (dladdr(s.frames[static_cast<size_t>(f)], &info) != 0 && info.dli_sname) {
                        std::fprintf(out, " lib:%s", info.dli_sname);
                    } else {
                        std::fprintf(out, " lib:?");
                    }
                }
            }
            std::fprintf(out, "\n");
        }
        std::fclose(out);
    }

private:
    static SamplingProfiler*& instance() {
        static SamplingProfiler* self = nullptr;
        return self;
    }
    static void onSignal(int, siginfo_t*, void*) {
        SamplingProfiler* self = instance();
        if (!self || self->paused_.load()) {
            return;
        }
        const size_t slot = self->count_.fetch_add(1);
        if (slot >= self->capacity_) {
            return;
        }
        Sample& s = self->samples_[slot];
        s.section = self->section_.load();
        s.depth = static_cast<uint16_t>(::backtrace(s.frames.data(), kMaxDepth));
    }

    std::unique_ptr<Sample[]> samples_;
    size_t capacity_ = 0;
    std::atomic<size_t> count_{0};
    std::atomic<uint16_t> section_{0};
    std::atomic<bool> paused_{false};
    std::vector<std::string> sections_;
    timer_t timer_{};
    bool running_ = false;
};

}  // namespace timestar::bench
