# 5G Core SBI Ultra-Low-Latency (ULL) HTTP/2 Server — Guide

This document explains how this C++23 Linux HTTP/2 cleartext (`h2c`) server is built for **5G Core Service-Based Interface (SBI)** workloads (3GPP TS 29.500 / TS 29.571), matching the 3-layer architecture of `TcpClient`.

---

## 1. Key 5G Core SBI Capabilities

1. **Dual-Mode Request Execution (Zero-Queue Inline + Lock-Free Deferred Async):**
   * **Inline Fast Path:** Populate `Http2Response` directly inside `RequestCallback` for zero-queue, zero-lock RAM lookups (e.g., NRF discovery cache, UDM/AUSF vectors).
   * **Chained NF Async Path:** Call `response.defer()` inside `RequestCallback` when your NF (e.g., AMF or SMF) must call another NF or N4/PFCP first, then complete the stream from **any worker thread** via `server.submitResponseAsync(req.connectionId, req.streamId, asyncResp)` backed by a pre-allocated Vyukov lock-free MPSC ring buffer (`AsyncResponseQueue`) + `eventfd` wakeup.
   * **Deferred deadline:** if no reply arrives within the request's `3gpp-sbi-max-rsp-time` (or `deferredResponseTimeoutMs`, default 5000 ms), the server answers `504 Gateway Timeout` (`TIMED_OUT_REQUEST`) and drops any later reply for that stream. If `submitResponseAsync()` returns `false` (queue full), retry or let the deadline answer.
2. **3GPP TS 29.500 / TS 29.571 SBI Semantics:**
   * Zero-allocation `3gpp-sbi-max-rsp-time`, `3gpp-sbi-message-priority` (`0..31`), `3gpp-sbi-sender-timestamp`, `3gpp-sbi-target-apiroot`, `3gpp-sbi-callback`, and `authorization` accessors on `Http2Request`.
   * RFC 7807 `SbiProblemDetails` (`application/problem+json`) serializer on `Http2Response`.
   * Automatic `413 Payload Too Large` (`PAYLOAD_TOO_LARGE`) body guard and `503 Service Unavailable` (`CONGESTION`) overload shedding with high-priority 3GPP message exemption (`priorityBypassThreshold`).
3. **Graceful `GOAWAY` Drain & Periodic `PING` Dead-Peer Detection:**
   * Two-stage RFC 9113 `GOAWAY` (`initiateDrain()` / `drainAndStop(timeoutMs)`) lets in-flight SBI streams complete cleanly during NF scale-down/deregistration while advertising `last_proc_stream_id` so peer NFs/SCPs safely retry newer streams elsewhere.
   * `timerfd`-driven HTTP/2 `PING` keepalives on the `epoll` reactor detect blackholed peer NFs with zero extra threads.
4. **Multi-Core Scaling & ULL Affinity:**
   * `SO_REUSEPORT` (`enableReusePort`) + optional `reactorCpuCore` thread pinning via `pthread_setaffinity_np` let you run 1 lock-free `Http2Server` reactor per physical CPU core.

---

## 2. Architecture & Folder Structure

```text
code/
├── arch/
│   └── http2Arch.puml         # PlantUML class/package diagram
│
├── tcpConnection/             # Layer 1: Raw epoll + timerfd + eventfd TCP Server Layer
│   ├── UniqueFd.hpp           #   RAII POSIX file descriptor wrapper
│   ├── TcpServerConfig.hpp    #   Bind address, SO_REUSEPORT, reactorCpuCore, socket tuning
│   └── tcpServer.hpp / .cpp   #   Non-blocking epoll reactor + O(1) generation-tagged slots
│
├── nghttp2/                   # Layer 2: HTTP/2 Server Framing Engine Layer
│   ├── IHttp2Engine.hpp       #   Pure C++ server engine & listener interfaces
│   └── nghttp2Engine.hpp/.cpp #   libnghttp2 server session, PING, GOAWAY, RST_STREAM
│
├── SbiProblemDetails.hpp      # Layer 3: 3GPP TS 29.571 ProblemDetails, 3gpp-sbi-* constants, constant 413/503/504 bodies
├── AsyncResponseQueue.hpp     #   Pre-allocated Vyukov lock-free MPSC ring buffer
├── Http2ServerConfig.hpp      #   HTTP/2 SETTINGS, overload/payload limits, PING intervals
├── Http2Request.hpp           #   Decoded request arena + connectionId + 3gpp-sbi-* helpers
├── Http2Response.hpp          #   Outbound response arena + defer() + setProblemDetails()
├── StreamManager.hpp / .cpp   #   O(1) stream slot table ((streamId >> 1) & 255) + 413 guard
├── IHttp2Server.hpp           #   Abstract 5G SBI HTTP/2 server contract
├── Http2Server.hpp / .cpp     #   Orchestrates TcpServer, sessions, async queue, GOAWAY & PING
└── main.cpp                   #   Runnable 5G SBI HTTP/2 (h2c) server CLI
```

---

## 3. Usage Example (Inline + Deferred Async NF Handler)

```cpp
#include "Http2Server.hpp"
#include <thread>

using namespace http2::server;   // every server type lives in this namespace

void onSbiRequest(void* userCtx,
                  const Http2Request& req,
                  Http2Response& resp) noexcept {
    auto* server = static_cast<Http2Server*>(userCtx);

    // 1. Fast synchronous inline path (zero queues)
    if (req.path() == "/nnrf-nfm/v1/nf-instances") {
        resp.statusCode = 200;
        (void)resp.addHeader("content-type", "application/json");
        resp.setBodyStatic(R"({"nfInstances":[]})");
        return;
    }

    // 2. Chained NF asynchronous path (e.g., AMF calling SMF/AUSF before replying)
    if (req.method() == "POST" && req.path() == "/nsmf-pdusession/v1/sm-contexts") {
        resp.defer();
        const auto connId = req.connectionId;
        const auto streamId = req.streamId;

        // Dispatch to your NF worker pool / downstream Http2Client callback:
        std::thread([server, connId, streamId]() {
            Http2Response asyncResp {};
            asyncResp.statusCode = 201;
            (void)asyncResp.addHeader("content-type", "application/json");
            (void)asyncResp.addHeader("location", "/nsmf-pdusession/v1/sm-contexts/1");
            asyncResp.setBodyStatic(R"({"pduSessionId":1})");
            (void)server->submitResponseAsync(connId, streamId, asyncResp);
        }).detach();
        return;
    }

    (void)resp.setProblemDetails(404, "RESOURCE_URI_STRUCTURE_NOT_FOUND", "Not Found");
}
```

### Building & Testing
Requires GCC 13+ (C++23) and CMake 3.20+. nghttp2 is a git submodule (`git submodule update --init` once after cloning).
```bash
./build.sh test
```

### Using the Server from Another Project
`code/CMakeLists.txt` builds the server as the static library **`http2_server_lib`** (everything except `main.cpp`); `http2_server` and the unit tests link it. Another CMake project (e.g. the SBI layer or an NF such as the AMF) adds the `code` directory and links the library:
```cmake
add_subdirectory(path/to/http2Server/code EXCLUDE_FROM_ALL)
target_link_libraries(my_nf PRIVATE http2_server_lib)
```
All server types are in `namespace http2::server`, so the server and `TcpClient` (in `http2::client`) can be linked into the same program.
