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

#include "cloud/flock/proto/flock.grpc.pb.h"
#include "cloud/flock/flock_proto_util.hpp"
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
  FlockExchange(uint32_t rank, uint32_t world_size);

  [[nodiscard]] uint32_t Rank() const { return rank_; }
  [[nodiscard]] uint32_t WorldSize() const { return world_size_; }

  void SetTopology(const std::vector<std::string>& endpoints);

  // Called by gRPC server ExchangeStream handler to deliver an incoming packet.
  void OnIncomingPacket(const proto::ExchangePacket& packet);

  // Gather rows from all ranks to rank 0.
  // `produce_row` fills `out` and returns false when exhausted.
  // `on_row` is invoked on rank 0 for every received Row. Local rows on rank 0
  // are delivered directly without RowBlock encode/decode round-trips; remote
  // peers still stream encoded RowBlocks over gRPC.
  ExchangeCounters GatherBlocks(
      uint64_t attempt, const std::string& channel,
      const std::function<bool(Row&)>& produce_row,
      const std::function<void(Row&&)>& on_row);

  // Hash-partition rows by GroupOwner(row[key_col], world_size_) and deliver
  // rows to each owning rank. Local-destined rows bypass RowBlock encode/decode
  // while remote-destined rows stream encoded RowBlocks over gRPC.
  ExchangeCounters ScatterBlocksByKey(
      uint64_t attempt, const std::string& channel, size_t key_col,
      const std::function<bool(Row&)>& produce_row,
      const std::function<void(Row&&)>& on_row);

  // Broadcast rows from all ranks to all ranks (for broadcast JOIN).
  // Remote peers receive encoded RowBlocks over gRPC; the local rank receives
  // its own rows directly without decoding.
  ExchangeCounters BroadcastBlocks(
      uint64_t attempt, const std::string& channel,
      const std::function<bool(Row&)>& produce_row,
      const std::function<void(Row&&)>& on_row);

  // Typed row collective: broadcast local rows to all ranks.
  std::vector<Row> BroadcastRows(uint64_t attempt, const std::string& channel,
                                 const std::vector<Row>& local_rows,
                                 ExchangeCounters* counters);

  // Typed row collective: gather local rows to rank 0.
  std::vector<Row> GatherRows(uint64_t attempt, const std::string& channel,
                              const std::vector<Row>& local_rows,
                              ExchangeCounters* counters);

  // Broadcast and merge a predicate-transfer DomainFilter across all ranks.
  FlockDomainFilter BroadcastDomainFilter(uint64_t attempt,
                                          const std::string& channel,
                                          const FlockDomainFilter& local_filter,
                                          ExchangeCounters* counters);

 private:
  struct ChannelBox {
    std::mutex mu;
    std::condition_variable cv;
    std::deque<proto::ExchangePacket> queue;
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

  class PeerSender {
   public:
    PeerSender(proto::FlockNode::Stub* stub, uint64_t attempt,
               std::string channel, uint32_t src_rank);
    void SendBlock(uint32_t dest_rank, const std::string& block,
                   uint32_t row_count);
    void SendRows(const std::vector<Row>& rows);
    void SendDomainFilter(const FlockDomainFilter& filter);
    uint64_t Finish(uint64_t total_sent_rows);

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
  std::vector<std::unique_ptr<proto::FlockNode::Stub>> stubs_;
  std::mutex boxes_mu_;
  std::unordered_map<ChannelKey, std::shared_ptr<ChannelBox>, ChannelKeyHash>
      boxes_;
};

}  // namespace tinylamb::flock
