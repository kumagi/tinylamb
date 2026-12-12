// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "cloud/flock/flock_exchange.hpp"
#include "cloud/flock/proto/flock.grpc.pb.h"
#include "database/database.hpp"
#include "executor/detail/relation.hpp"

namespace tinylamb::flock {

// Persistent gRPC worker node keeping a resident Database handle and gRPC peer
// mesh. Eliminates per-stage process spawning, Database::Create re-opening,
// and JSON serialization from the entire distributed execution path.
class FlockNodeService final : public proto::FlockNode::Service {
 public:
  FlockNodeService() = default;

  void SetShutdownCallback(std::function<void()> cb) {
    shutdown_cb_ = std::move(cb);
  }

  grpc::Status LoadDatabase(grpc::ServerContext* context,
                            const proto::LoadDatabaseRequest* request,
                            proto::LoadDatabaseResponse* response) override;

  grpc::Status SetTopology(grpc::ServerContext* context,
                           const proto::SetTopologyRequest* request,
                           proto::SetTopologyResponse* response) override;

  grpc::Status ExecuteQuery(grpc::ServerContext* context,
                            const proto::ExecuteQueryRequest* request,
                            proto::ExecuteQueryResponse* response) override;

  grpc::Status ExchangeStream(
      grpc::ServerContext* context,
      grpc::ServerReader<proto::ExchangePacket>* reader,
      proto::ExchangeAck* response) override;

  grpc::Status Shutdown(grpc::ServerContext* context,
                        const proto::ShutdownRequest* request,
                        proto::ShutdownResponse* response) override;

 private:
  void ExecuteGatherPlan(uint64_t attempt, const proto::QueryPlan& plan,
                         std::vector<Row>* out_rows,
                         proto::ExecutionStats* stats);

  void ExecuteHashShuffleTopK(uint64_t attempt, const proto::QueryPlan& plan,
                              std::vector<Row>* out_rows,
                              proto::ExecutionStats* stats);

  void ExecuteCountThresholdTopK(uint64_t attempt, const proto::QueryPlan& plan,
                                 std::vector<Row>* out_rows,
                                 proto::ExecutionStats* stats);

  void ExecuteShardsJoin(uint64_t attempt, const proto::QueryPlan& plan,
                         std::vector<Row>* out_rows,
                         proto::ExecutionStats* stats);

  void ExecuteShardedTransfer(uint64_t attempt, const proto::QueryPlan& plan,
                              const std::string& mode_override,
                              std::vector<Row>* out_rows,
                              proto::ExecutionStats* stats);

  std::vector<Row> RunReduceOnRelation(
      const std::string& reduce_sql,
      std::shared_ptr<relational_detail::Relation> input);

  std::mutex state_mu_;
  uint32_t rank_{0};
  uint32_t world_size_{1};
  std::unique_ptr<Database> db_;
  std::unique_ptr<FlockExchange> exchange_;
  std::function<void()> shutdown_cb_;
};

// Convenience wrapper that owns and runs a gRPC server hosting FlockNodeService.
class FlockNodeServer {
 public:
  FlockNodeServer() = default;
  FlockNodeServer(const FlockNodeServer&) = delete;
  FlockNodeServer& operator=(const FlockNodeServer&) = delete;
  FlockNodeServer(FlockNodeServer&&) = delete;
  FlockNodeServer& operator=(FlockNodeServer&&) = delete;
  ~FlockNodeServer();

  // Starts listening on `listen_addr` (e.g. "127.0.0.1:0" for ephemeral port)
  // and returns the bound "host:port" address.
  std::string Start(const std::string& listen_addr);
  void Wait();
  void Stop();

  [[nodiscard]] std::string Address() const { return bound_addr_; }

 private:
  std::unique_ptr<FlockNodeService> service_;
  std::unique_ptr<grpc::Server> server_;
  std::string bound_addr_;
  std::atomic<bool> stopped_{false};
};

}  // namespace tinylamb::flock
