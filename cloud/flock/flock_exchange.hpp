// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "cloud/flock/flock_proto_util.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "cloud/flock/proto/flock.grpc.pb.h"
#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "type/row.hpp"

namespace tinylamb::flock {

struct ExchangeCounters {
  uint64_t mapped_rows{0};
  uint64_t cross_rows{0};
  uint64_t local_rows{0};
  uint64_t received_rows{0};
  uint64_t peer_bytes_sent{0};
  uint64_t peer_bytes_received{0};

  void Add(const ExchangeCounters& other) {
    mapped_rows += other.mapped_rows;
    cross_rows += other.cross_rows;
    local_rows += other.local_rows;
    received_rows += other.received_rows;
    peer_bytes_sent += other.peer_bytes_sent;
    peer_bytes_received += other.peer_bytes_received;
  }
};

// Persistent gRPC peer-to-peer exchange layer for Flock nodes.
// Replaces exchange.py, protocol.py, and block_frames.py with zero-JSON binary
// RowBlock and typed Protobuf streaming over persistent gRPC channels.
class FlockExchange {
 public:
  FlockExchange(uint32_t rank, uint32_t world_size,
                FlockTlsOptions tls_options = {});
  ~FlockExchange();
  FlockExchange(const FlockExchange&) = delete;
  FlockExchange& operator=(const FlockExchange&) = delete;

  [[nodiscard]] uint32_t Rank() const { return rank_; }
  [[nodiscard]] uint32_t WorldSize() const { return world_size_; }

  Status SetTopology(const std::vector<std::string>& endpoints);
  void Shutdown();

  // Marks an active channel box failed and wakes all producers and consumers.
  void FailBox(uint64_t attempt, const std::string& channel,
               const std::string& error);

  // Called by gRPC server ExchangeStream handler to deliver an incoming packet.
  Status OnIncomingPacket(proto::ExchangePacket packet);

  // Gather rows from all ranks to rank 0.
  StatusOr<ExchangeCounters> GatherBlocks(
      uint64_t attempt, const std::string& channel,
      const std::function<StatusOr<bool>(Row&)>& produce_row,
      const std::function<Status(Row&&)>& on_row);

  // Hash-partition rows by GroupOwner(row[key_col], world_size_) and deliver
  // rows to each owning rank.
  StatusOr<ExchangeCounters> ScatterBlocksByKey(
      uint64_t attempt, const std::string& channel, size_t key_col,
      const std::function<StatusOr<bool>(Row&)>& produce_row,
      const std::function<Status(Row&&)>& on_row);

  // Broadcast rows from all ranks to all ranks (for broadcast JOIN).
  StatusOr<ExchangeCounters> BroadcastBlocks(
      uint64_t attempt, const std::string& channel,
      const std::function<StatusOr<bool>(Row&)>& produce_row,
      const std::function<Status(Row&&)>& on_row);

  // Typed row collective: broadcast local rows to all ranks.
  StatusOr<std::vector<Row>> BroadcastRows(uint64_t attempt,
                                           const std::string& channel,
                                           const std::vector<Row>& local_rows,
                                           ExchangeCounters* counters);

  // Typed row collective: gather local rows to rank 0.
  StatusOr<std::vector<Row>> GatherRows(uint64_t attempt,
                                        const std::string& channel,
                                        const std::vector<Row>& local_rows,
                                        ExchangeCounters* counters);

  // Broadcast and merge a predicate-transfer DomainFilter across all ranks.
  StatusOr<FlockDomainFilter> BroadcastDomainFilter(
      uint64_t attempt, const std::string& channel,
      const FlockDomainFilter& local_filter, ExchangeCounters* counters);

 private:
  struct ChannelBox {
    std::mutex mu;
    std::condition_variable cv;
    std::condition_variable space_cv;
    std::deque<proto::ExchangePacket> queue;
    size_t queued_bytes{0};
    uint32_t ended_peers{0};
    bool failed{false};
    std::string error;
  };

  struct ChannelKey {
    uint64_t attempt;
    std::string channel;
    bool operator==(const ChannelKey& o) const {
      return attempt == o.attempt && channel == o.channel;
    }
  };
  struct ChannelKeyHash {
    size_t operator()(const ChannelKey& k) const {
      return std::hash<uint64_t>{}(k.attempt) ^
             (std::hash<std::string>{}(k.channel) << 1);
    }
  };

  std::shared_ptr<ChannelBox> GetOrCreateBox(uint64_t attempt,
                                             const std::string& channel);
  void EraseBox(uint64_t attempt, const std::string& channel);
  Status PopBoxPacket(ChannelBox* box, uint32_t expected_peers,
                      proto::ExchangePacket* out, bool* done);
  Status RunWithReceiver(
      uint64_t attempt, const std::string& channel, uint32_t expected_peers,
      const std::function<Status(proto::ExchangePacket&&)>& on_packet,
      const std::function<Status()>& send_fn);

  class PeerSender {
   public:
    PeerSender(proto::FlockNode::Stub* stub, uint64_t attempt,
               std::string channel, uint32_t src_rank);
    Status SendBlock(uint32_t dest_rank, const std::string& block,
                     uint32_t row_count);
    Status SendRowBatch(const proto::RowBatch& batch);
    Status SendDomainFilter(const FlockDomainFilter& filter);
    StatusOr<uint64_t> Finish(uint64_t total_sent_rows);
    void Cancel();

   private:
    grpc::ClientContext ctx_;
    proto::ExchangeAck ack_;
    std::unique_ptr<grpc::ClientWriter<proto::ExchangePacket>> writer_;
    uint64_t attempt_;
    std::string channel_;
    uint32_t src_rank_;
    uint64_t bytes_sent_{0};
  };

  uint32_t rank_;
  uint32_t world_size_;
  FlockTlsOptions tls_options_;
  std::vector<std::unique_ptr<proto::FlockNode::Stub>> stubs_;
  std::mutex boxes_mu_;
  bool shutting_down_{false};
  std::unordered_map<ChannelKey, std::shared_ptr<ChannelBox>, ChannelKeyHash>
      boxes_;
};

}  // namespace tinylamb::flock
