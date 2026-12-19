// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "cloud/flock/flock_grpc_includes.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "executor/detail/query_memory.hpp"
#include "type/row.hpp"

namespace tinylamb::flock {

// Amortize reservations across rows without exceeding the process budget.
class ExchangeBufferCharge {
 public:
  bool TryAdd(size_t bytes) {
    const auto spare = charge_.Bytes() - used_;
    if (bytes > spare) {
      const auto need = bytes - spare;
      if (!charge_.TryAdd(std::max<size_t>(need, 16U << 10)) &&
          !charge_.TryAdd(need))
        return false;
    }
    used_ += bytes;
    return true;
  }
  void ReleaseAll() {
    used_ = 0;
    charge_.ReleaseAll();
  }
  size_t Bytes() const { return used_; }

 private:
  QueryMemoryCharge charge_;
  size_t used_{};
};

struct ExchangeCounters {
  uint64_t mapped_rows{0}, cross_rows{0}, local_rows{0}, received_rows{0};
  uint64_t peer_bytes_sent{0}, peer_bytes_received{0};

  void Add(const ExchangeCounters& o) {
    mapped_rows += o.mapped_rows;
    cross_rows += o.cross_rows;
    local_rows += o.local_rows;
    received_rows += o.received_rows;
    peer_bytes_sent += o.peer_bytes_sent;
    peer_bytes_received += o.peer_bytes_received;
  }
};
// Persistent gRPC peer exchange isolating attempts by
// ChannelKey{attempt, channel}.
class FlockExchange {
 public:
  using RowConsumer = std::function<Status(Row&&)>;

  using Pump = std::function<Status(const RowConsumer&)>;

  FlockExchange(uint32_t rank, uint32_t world_size,
                FlockTlsOptions tls_options = {});
  ~FlockExchange();
  FlockExchange(const FlockExchange&) = delete;
  FlockExchange& operator=(const FlockExchange&) = delete;
  FlockExchange(FlockExchange&&) = delete;
  FlockExchange& operator=(FlockExchange&&) = delete;

  [[nodiscard]] uint32_t Rank() const { return rank_; }
  [[nodiscard]] uint32_t WorldSize() const { return world_size_; }

  Status SetTopology(const std::vector<std::string>& endpoints);
  void Shutdown();
  void FailBox(uint64_t attempt, const std::string& channel,
               const std::string& error);
  Status OnIncomingPacket(proto::ExchangePacket packet);

  StatusOr<ExchangeCounters> ExchangeBlocks(
      uint64_t attempt, const std::string& channel, bool gather_to_0,
      std::optional<size_t> key_col, const Pump& pump,
      const RowConsumer& on_row, grpc::ServerContext* rpc);
  StatusOr<std::vector<Row>> ExchangeRows(uint64_t attempt,
                                          const std::string& channel,
                                          bool gather_to_0,
                                          const std::vector<Row>& local_rows,
                                          ExchangeCounters* counters,
                                          grpc::ServerContext* rpc);
  StatusOr<FlockDomainFilter> BroadcastDomainFilter(
      uint64_t attempt, const std::string& channel,
      const FlockDomainFilter& local_filter, ExchangeCounters* counters,
      grpc::ServerContext* rpc);

  struct ChannelBox;

 private:
  struct ChannelKey {
    uint64_t attempt;
    std::string channel;
    bool operator==(const ChannelKey& o) const = default;
  };
  struct ChannelKeyHash {
    size_t operator()(const ChannelKey& k) const {
      return std::hash<uint64_t>{}(k.attempt) ^
             (std::hash<std::string>{}(k.channel) << 1);
    }
  };
  using PacketFn = std::function<Status(proto::ExchangePacket&&)>;

  std::shared_ptr<ChannelBox> GetOrCreateBox(uint64_t attempt,
                                             const std::string& channel);
  void EraseBox(uint64_t attempt, const std::string& channel);
  Status RunWithReceiver(uint64_t attempt, const std::string& channel,
                         uint32_t expected_peers, const PacketFn& on_packet,
                         const std::function<Status()>& send_fn,
                         grpc::ServerContext* rpc);
  Status RunControlExchange(
      uint64_t attempt, const std::string& channel, bool gather_to_0,
      uint64_t local_count, const PacketFn& on_packet,
      const std::function<Status(proto::ExchangePacket&, uint64_t*)>& make_pkt,
      ExchangeCounters* counters, grpc::ServerContext* rpc);

  uint32_t rank_, world_size_;
  FlockTlsOptions tls_options_;
  std::vector<std::unique_ptr<proto::FlockNode::Stub>> stubs_;
  std::mutex boxes_mu_;
  bool shutting_down_{false};
  std::unordered_map<ChannelKey, std::shared_ptr<ChannelBox>, ChannelKeyHash>
      boxes_;
};

}  // namespace tinylamb::flock
