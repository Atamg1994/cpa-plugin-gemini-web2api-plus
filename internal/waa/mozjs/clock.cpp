// clock.cpp 实现 clock.h：performance.now、事件时间戳与 Date 共用的线程 VM 时钟
#include "clock.h"

#include "mozjs.h"

#include <algorithm>
#include <array>
#include <chrono>

#include "js/Date.h"

#ifdef _WIN32
#  include <windows.h>
#  if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#    include <intrin.h>
#  endif
#else
#  include <time.h>
#endif

// 当前任务开始时的 VM 时钟毫秒数
static thread_local double clockBase = 0;
// 当前任务开始时的线程 CPU 毫秒数（mz_cpu）
static thread_local double clockStart = 0;
// 任务内 VM 时钟相对线程 CPU 时间的倍率
static thread_local double clockPace = 1;
// 任务内 VM 时钟最多推进的毫秒上限
static thread_local double clockLimit = 0;

extern "C" void mz_set_clock(double base, double pace, double limit) {
  clockBase = base;
  clockStart = mz_cpu();
  clockPace = pace;
  clockLimit = limit;
}

extern "C" double mz_clock(void) { return clockBase + std::min(clockLimit, clockPace * (mz_cpu() - clockStart)); }

extern "C" double mz_clock_task(void) { return clockBase; }

#ifdef _WIN32
static inline double fileTimeToMilliseconds(const FILETIME& ft) {
  ULARGE_INTEGER u;
  u.LowPart = ft.dwLowDateTime;
  u.HighPart = ft.dwHighDateTime;
  return double(u.QuadPart) / 10000.0;
}

// CyclesPerMillisecond 返回每毫秒 TSC 周期数，采用多轮采样取中位数并防御无符号回绕与抢占失真
// 结果在进程内缓存一次（由 Init 后台预热），供 Windows 下将 QueryThreadCycleTime 换算为毫秒
static double CyclesPerMillisecond() {
  static const double value = [] {
    constexpr int kSamples = 3;
    std::array<double, kSamples> samples{};
    int valid = 0;
#  if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#    ifndef CREATE_WAITABLE_TIMER_HIGH_RESOLUTION
#      define CREATE_WAITABLE_TIMER_HIGH_RESOLUTION 0x00000002
#    endif
    HANDLE timer = CreateWaitableTimerExW(nullptr, nullptr, CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, TIMER_ALL_ACCESS);
    for (int attempt = 0; attempt < 9 && valid < kSamples; ++attempt) {
      auto started = std::chrono::steady_clock::now();
      unsigned long long counter = __rdtsc();
      bool waited = false;
      if (timer != nullptr) {
        LARGE_INTEGER due;
        due.QuadPart = -20000LL; // 2 ms（100 ns 为单位，负值表示相对时长）
        if (SetWaitableTimer(timer, &due, 0, nullptr, nullptr, FALSE)) {
          WaitForSingleObject(timer, 20);
          waited = true;
        }
      }
      if (!waited) {
        Sleep(2);
      }
      unsigned long long end = __rdtsc();
      double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started).count();
      if (end > counter && ms > 0.1) {
        double rate = double(end - counter) / ms;
        if (rate >= 1e4 && rate <= 1e9) {
          samples[valid++] = rate;
        }
      }
    }
    if (timer != nullptr) {
      CloseHandle(timer);
    }
#  else
    HANDLE thread = GetCurrentThread();
    // 忙等标定：在多轮采样中通过连续单调且无长抢占窗口校验，避免线程被切出导致周期率被严重低估
    for (int attempt = 0; attempt < 9 && valid < kSamples; ++attempt) {
      FILETIME c0{}, e0{}, k0{}, u0{};
      FILETIME c1{}, e1{}, k1{}, u1{};
      bool hasThreadTimes = GetThreadTimes(thread, &c0, &e0, &k0, &u0) != 0;
      auto started = std::chrono::steady_clock::now();
      ULONG64 counter = 0;
      QueryThreadCycleTime(thread, &counter);
      auto prev = started;
      bool preempted = false;
      volatile uint64_t spin = 0;
      for (;;) {
        for (int i = 0; i < 1024; ++i) {
          spin += uint64_t(i);
        }
        auto now = std::chrono::steady_clock::now();
        // 单次 1024 步循环耗时远低于 0.5ms，若跃升超过 0.5ms 说明发生了线程抢占
        if (std::chrono::duration<double, std::milli>(now - prev).count() > 0.5) {
          preempted = true;
          break;
        }
        prev = now;
        if (now - started >= std::chrono::milliseconds(2)) {
          break;
        }
      }
      ULONG64 end = 0;
      QueryThreadCycleTime(thread, &end);
      auto finished = std::chrono::steady_clock::now();
      if (preempted || end <= counter) {
        continue;
      }
      double wallMs = std::chrono::duration<double, std::milli>(finished - started).count();
      double denomMs = wallMs;
      if (hasThreadTimes && GetThreadTimes(thread, &c1, &e1, &k1, &u1) != 0) {
        double cpuMs = (fileTimeToMilliseconds(k1) - fileTimeToMilliseconds(k0)) +
                       (fileTimeToMilliseconds(u1) - fileTimeToMilliseconds(u0));
        // 若系统报告的线程 CPU 时间远大于 0 且小于墙钟（说明存在抢占），用实际 CPU 时间或丢弃异常窗口
        if (cpuMs > 0.5 && cpuMs < wallMs * 0.75) {
          continue;
        }
      }
      if (denomMs > 0.1) {
        double rate = double(end - counter) / denomMs;
        if (rate >= 1e4 && rate <= 1e9) {
          samples[valid++] = rate;
        }
      }
    }
#  endif
    if (valid == 0) {
      return 2.0e6; // 2 GHz 安全保底，避免 0 除或极端失真
    }
    std::sort(samples.begin(), samples.begin() + valid);
    return samples[valid / 2];
  }();
  return value;
}

extern "C" double mz_cpu(void) {
  ULONG64 cycles = 0;
  QueryThreadCycleTime(GetCurrentThread(), &cycles);
  return double(cycles) / CyclesPerMillisecond();
}
#else
extern "C" double mz_cpu(void) {
  timespec spec;
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &spec);
  return double(spec.tv_sec) * 1000.0 + double(spec.tv_nsec) / 1e6;
}
#endif

// ShiftedTime 将 Date 读取的系统时间（微秒）按本线程 VM 时钟与单调时钟之差平移
static double ShiftedTime(double microseconds, JS::RTPCallerTypeToken, JSContext*) {
  return microseconds + (mz_clock() - mz_now()) * 1000;
}

// mz_clock_init 在进程初始化阶段单次注册全局时间精度回调
void mz_clock_init(void) {
  JS::SetReduceMicrosecondTimePrecisionCallback(ShiftedTime);
}

// mz_clock_realm 为目标 Realm 设置调用方标记以启用 Date 时钟平移
void mz_clock_realm(JS::RealmOptions& options) {
  options.behaviors().setReduceTimerPrecisionCallerType(JS::RTPCallerTypeToken{0});
}
