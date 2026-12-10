/**
 * @file main.cpp
 * @brief Example 5G Core Service-Based Interface (SBI) HTTP/2 (h2c) server.
 *
 * Usage:
 *   ./http2_server [bind_address] [port] [optional_cpu_core]
 *
 * Defaults:
 *   bind_address      = 0.0.0.0
 *   port              = 8080
 *   optional_cpu_core = -1 (unpinned)
 */

#include "Http2Server.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>

using namespace http2::server;

namespace {

std::atomic<bool> g_shutdownRequested {false};

void signalHandler(int /*signum*/) noexcept {
    g_shutdownRequested.store(true, std::memory_order_release);
}

struct NfServiceContext {
    Http2Server* server {nullptr};
    std::atomic<std::uint64_t> requestsHandled {0};
};

/**
 * @brief 5G NF SBI handler demonstrating both zero-queue inline replies and ProblemDetails.
 */
void onSbiRequest(void* userContext,
                  const Http2Request& request,
                  Http2Response& response) noexcept {
    auto* ctx = static_cast<NfServiceContext*>(userContext);
    ctx->requestsHandled.fetch_add(1, std::memory_order_relaxed);

    (void)response.addHeader("server", "ull-5g-sbi-server/2.0");

    if (request.method() == "GET" && request.path() == "/health") {
        response.statusCode = 200;
        (void)response.addHeader("content-type", "application/json");
        response.setBodyStatic(R"({"status":"healthy","nfType":"SMF"})");
        return;
    }

    if (request.method() == "POST") {
        response.statusCode = 200;
        const std::string_view reqContentType = request.findHeader("content-type");
        (void)response.addHeader(
            "content-type",
            reqContentType.empty() ? "application/json" : reqContentType);

        if (request.bodySize() > 0) {
            (void)response.setBody(request.bodyData(), request.bodySize());
        } else {
            response.setBodyStatic(R"({"received":true})");
        }
        return;
    }

    if (request.method() == "GET" && request.path() == "/") {
        response.statusCode = 200;
        (void)response.addHeader("content-type", "application/json");
        response.setBodyStatic(R"({"service":"5g-core-sbi","protocol":"h2c"})");
        return;
    }

    (void)response.setProblemDetails(
        404,
        "RESOURCE_URI_STRUCTURE_NOT_FOUND",
        "Not Found",
        "Requested 5G SBI resource URI is not registered on this NF");
}

} // namespace

int main(int argc, char* argv[]) {
    std::signal(SIGINT, &signalHandler);
    std::signal(SIGTERM, &signalHandler);

    Http2ServerConfig config {};
    config.tcpConfig.bindAddress = (argc > 1) ? argv[1] : "0.0.0.0";
    config.tcpConfig.port = (argc > 2) ? static_cast<std::uint16_t>(std::atoi(argv[2])) : 8080;
    config.tcpConfig.reactorCpuCore = (argc > 3) ? std::atoi(argv[3]) : -1;
    config.tcpConfig.enableReusePort = true;
    config.tcpConfig.spinPollRx = false;
    config.tcpConfig.enableQuickAck = true;

    config.maxConcurrentStreamsPerConn = 100;
    config.maxRequestBodyBytes = 1 << 20;     // 1 MiB max SBI JSON/multipart payload
    config.maxTotalInFlightStreams = 4096;    // Global 503 CONGESTION guard
    config.priorityBypassThreshold = 8;       // Exempt high-priority 3GPP messages (0..8)
    config.pingIntervalMs = 10000;            // 10s HTTP/2 PING keepalive
    config.pingTimeoutMs = 30000;             // 30s dead-peer timeout

    Http2Server server(config);
    NfServiceContext nfCtx {&server, 0};

    if (!server.start(&onSbiRequest, &nfCtx)) {
        std::cerr << "Failed to start 5G SBI HTTP/2 (h2c) server on "
                  << config.tcpConfig.bindAddress << ":" << config.tcpConfig.port << "\n";
        return EXIT_FAILURE;
    }

    std::cout << "5G SBI HTTP/2 (h2c) server listening on h2c://"
              << config.tcpConfig.bindAddress << ":" << server.localPort()
              << " (press Ctrl+C for graceful GOAWAY drain)...\n";

    while (!g_shutdownRequested.load(std::memory_order_acquire) && server.isRunning()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    std::cout << "\nInitiating graceful HTTP/2 GOAWAY drain (up to 3000 ms)...\n";
    (void)server.drainAndStop(3000);
    std::cout << "Server stopped cleanly. Total SBI requests served: "
              << nfCtx.requestsHandled.load(std::memory_order_relaxed) << "\n";
    return EXIT_SUCCESS;
}
