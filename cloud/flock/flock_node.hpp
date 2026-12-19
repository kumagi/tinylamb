// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "cloud/flock/flock_exchange.hpp"
#include "cloud/flock/flock_grpc_includes.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"

namespace tinylamb::flock {

class FlockNodeService final : public proto::FlockNode::Service {
 public:
  FlockNodeService() = default;
  explicit FlockNodeService(FlockTlsOptions tls_options)
      : tls_options_(std::move(tls_options)) {}

  void SetShutdownCallback(std::function<void()> cb) {
    std::scoped_lock lk(state_mu_);
    shutdown_cb_ = std::move(cb);
  }

  grpc::Status LoadDatabase(grpc::ServerContext* context,
                            const proto::LoadDatabaseRequest* request,
                            proto::LoadDatabaseResponse* response) override;
  grpc::Status SetTopology(grpc::ServerContext* context,
                           const proto::SetTopologyRequest* request,
                           proto::SetTopologyResponse* response) override;
  grpc::Status ExecuteQueryStream(
      grpc::ServerContext* context, const proto::ExecuteQueryRequest* request,
      grpc::ServerWriter<proto::ExecuteQueryResponse>* writer) override;
  grpc::Status ExchangeStream(grpc::ServerContext* context,
                              grpc::ServerReader<proto::ExchangePacket>* reader,
                              proto::ExchangeAck* response) override;
  grpc::Status Shutdown(grpc::ServerContext* context,
                        const proto::ShutdownRequest* request,
                        proto::ShutdownResponse* response) override;

  struct Session;
  struct NodeState {
    uint32_t rank{0}, world_size{1};
    std::shared_ptr<Database> db;
    std::shared_ptr<FlockExchange> exchange;
    std::shared_ptr<Session> session;
  };

 private:
  NodeState SnapshotState();

  std::mutex state_mu_;
  uint32_t rank_{0}, world_size_{1};
  FlockTlsOptions tls_options_;
  std::shared_ptr<Database> db_;
  std::shared_ptr<FlockExchange> exchange_;
  std::shared_ptr<Session> session_;
  std::function<void()> shutdown_cb_;
};

class FlockNodeServer {
 public:
  FlockNodeServer();
  explicit FlockNodeServer(FlockTlsOptions tls_options);
  FlockNodeServer(const FlockNodeServer&) = delete;
  FlockNodeServer& operator=(const FlockNodeServer&) = delete;
  FlockNodeServer(FlockNodeServer&&) = delete;
  FlockNodeServer& operator=(FlockNodeServer&&) = delete;
  ~FlockNodeServer();

  std::string Start(const std::string& listen_addr);
  void Wait();
  void Stop();
  [[nodiscard]] std::string Address() const { return bound_addr_; }
  [[nodiscard]] const std::string& LastError() const noexcept {
    return last_error_;
  }

 private:
  struct ShutdownWorker;
  FlockTlsOptions tls_options_;
  std::unique_ptr<FlockNodeService> service_;
  std::unique_ptr<grpc::Server> server_;
  std::string bound_addr_, last_error_;
  std::atomic<bool> stopped_{false};
  std::mutex shutdown_mu_;
  std::condition_variable shutdown_cv_;
  bool shutdown_requested_{false}, shutdown_thread_exit_{false};
  std::unique_ptr<ShutdownWorker> shutdown_worker_;
};

}  // namespace tinylamb::flock
