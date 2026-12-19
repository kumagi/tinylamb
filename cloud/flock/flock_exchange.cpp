// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_exchange.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <thread>
#include <utility>

#include "cloud/flock/catalog_worker.hpp"
#include "cloud/flock/flock_grpc_includes.hpp"
#include "common/container_util.hpp"
#include "common/exception_status.hpp"
#include "common/statement_deadline.hpp"
#include "common/unwind_guard.hpp"
#include "executor/detail/query_memory.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb::flock {

struct FlockExchange::ChannelBox {
  std::mutex mu;
  std::condition_variable cv, space_cv;
  std::deque<proto::ExchangePacket> queue;
  QueryMemoryCharge queued;
  uint32_t ended_peers{0};
  bool failed{false};
  std::string error;
};

namespace {
constexpr size_t kMaxBlockRows = 1024;
constexpr size_t kMaxBlockBytes = 128U << 10;
constexpr size_t kMaxBoxQueuedBytes = 8ULL << 20;

size_t PacketBytes(const proto::ExchangePacket& pkt) {
  switch (pkt.payload_case()) {
    case proto::ExchangePacket::kBlockFrame:
      return pkt.block_frame().row_block().size();
    case proto::ExchangePacket::kRowBatch:
      return static_cast<size_t>(pkt.row_batch().ByteSizeLong());
    case proto::ExchangePacket::kDomainFilter:
      return static_cast<size_t>(pkt.domain_filter().ByteSizeLong());
    default:
      return 0;
  }
}

void FailChannelBox(const std::shared_ptr<FlockExchange::ChannelBox>& box,
                    const std::string& error) {
  if (!box) {
    return;
  }
  {
    std::scoped_lock lk(box->mu);
    if (!box->failed) {
      box->failed = true;
      box->error = error;
    }
  }
  box->cv.notify_all();
  box->space_cv.notify_all();
}

template <class Pred>
Status WaitBox(FlockExchange::ChannelBox* box, std::unique_lock<std::mutex>& lk,
               std::condition_variable& wait_cv,
               std::condition_variable& other_cv, Pred pred, const char* msg,
               grpc::ServerContext* rpc = nullptr) {
  // A peer can fail its SQL stage before opening this channel. The coordinator
  // cancels the outstanding RPCs, so do not wait for an End that cannot arrive.
  const auto until = std::chrono::steady_clock::now() + kFlockRpcTimeout;
  while (!pred()) {
    if (rpc && rpc->IsCancelled()) return Status::kQueryCanceled;
    auto wake = rpc ? std::min(until, std::chrono::steady_clock::now() +
                                          std::chrono::milliseconds(100))
                    : until;
    if (wait_cv.wait_until(lk, wake, pred)) break;
    if (wake < until) continue;
    box->failed = true;
    box->error = msg;
    other_cv.notify_all();
    return StatusError(StatusCode::kRuntimeError, box->error);
  }
  if (box->failed) {
    return StatusError(
        InferStatusCodeFromMessage(box->error, StatusCode::kRuntimeError),
        box->error.empty() ? "peer exchange failed" : box->error);
  }
  return Status::kSuccess;
}

Status PopBoxPacket(FlockExchange::ChannelBox* box, uint32_t expected_peers,
                    proto::ExchangePacket* out, bool* done,
                    grpc::ServerContext* rpc) {
  *done = false;
  std::unique_lock<std::mutex> lk(box->mu);
  for (;;) {
    RETURN_IF_FAIL(WaitBox(
        box, lk, box->cv, box->space_cv,
        [&]() {
          return !box->queue.empty() || box->ended_peers >= expected_peers ||
                 box->failed;
        },
        "exchange wait timeout", rpc));
    if (!box->queue.empty()) {
      *out = std::move(box->queue.front());
      box->queue.pop_front();
      box->queued.Release(std::max<size_t>(1, PacketBytes(*out)));
      box->space_cv.notify_one();
      return Status::kSuccess;
    }
    if (box->ended_peers >= expected_peers) {
      *done = true;
      return Status::kSuccess;
    }
  }
}

class PeerSender {
 public:
  PeerSender(proto::FlockNode::Stub* stub, uint64_t attempt,
             std::string channel, uint32_t src_rank)
      : attempt_(attempt), channel_(std::move(channel)), src_rank_(src_rank) {
    SetRpcDeadline(&ctx_);
    if (stub != nullptr) {
      writer_ = stub->ExchangeStream(&ctx_, &ack_);
    }
  }
  void Cancel() { ctx_.TryCancel(); }

  Status WritePkt(proto::ExchangePacket& pkt, uint64_t bytes, const char* err) {
    if (!writer_) {
      return IoErr("writer unavailable");
    }
    pkt.set_attempt(attempt_);
    pkt.set_channel(channel_);
    pkt.set_src_rank(src_rank_);
    bytes_sent_ += bytes;
    return writer_->Write(pkt) ? Status::kSuccess
                               : StatusError(StatusCode::kIOError, err);
  }
  StatusOr<uint64_t> Finish(uint64_t total_sent_rows) {
    proto::ExchangePacket end;
    end.set_is_end(true);
    end.set_total_sent_rows(total_sent_rows);
    RETURN_IF_FAIL(WritePkt(end, 0, "end write failed"));
    writer_->WritesDone();
    grpc::Status st = writer_->Finish();
    if (!st.ok() || !ack_.ok()) {
      // Preserve a peer's execution error even when this stream finishes
      // before its ExecuteQuery RPC reaches the coordinator.
      return StatusError(st.ok() ? InferStatusCodeFromMessage(
                                       ack_.error(), StatusCode::kIOError)
                                 : MapGrpcErrorCode(st, StatusCode::kIOError),
                         "finish: " + st.error_message() + " " + ack_.error());
    }
    return bytes_sent_;
  }

 private:
  grpc::ClientContext ctx_;
  proto::ExchangeAck ack_;
  std::unique_ptr<grpc::ClientWriter<proto::ExchangePacket>> writer_;
  uint64_t attempt_;
  std::string channel_;
  uint32_t src_rank_;
  uint64_t bytes_sent_{0};
};
}  // namespace

FlockExchange::FlockExchange(uint32_t rank, uint32_t world_size,
                             FlockTlsOptions tls_options)
    : rank_(rank),
      world_size_(world_size),
      tls_options_(std::move(tls_options)) {}

FlockExchange::~FlockExchange() { Shutdown(); }

Status FlockExchange::SetTopology(const std::vector<std::string>& endpoints) {
  RETURN_IF_FAIL(
      Require(endpoints.size() == world_size_, "topology size mismatch"));
  std::vector<std::unique_ptr<proto::FlockNode::Stub>> next(world_size_);
  for (uint32_t i = 0; i < world_size_; ++i) {
    if (i != rank_) {
      RETURN_IF_FAIL(
          TakeInto(NewFlockStub(endpoints[i], tls_options_), next[i]));
    }
  }
  stubs_ = std::move(next);
  return Status::kSuccess;
}

void FlockExchange::Shutdown() {
  std::vector<std::shared_ptr<ChannelBox>> open;
  {
    std::scoped_lock lk(boxes_mu_);
    shutting_down_ = true;
    open.reserve(boxes_.size());
    for (const auto& [_, box] : boxes_) {
      open.push_back(box);
    }
  }
  for (const auto& box : open) {
    FailChannelBox(box, "exchange shutting down");
  }
}

void FlockExchange::FailBox(uint64_t attempt, const std::string& channel,
                            const std::string& error) {
  FailChannelBox(GetOrCreateBox(attempt, channel), error);
}

std::shared_ptr<FlockExchange::ChannelBox> FlockExchange::GetOrCreateBox(
    uint64_t attempt, const std::string& channel) {
  std::scoped_lock lk(boxes_mu_);
  auto& box = boxes_[ChannelKey{.attempt = attempt, .channel = channel}];
  if (!box) {
    box = std::make_shared<ChannelBox>();
    if (shutting_down_) {
      box->failed = true;
      box->error = "exchange shutting down";
    }
  }
  return box;
}

void FlockExchange::EraseBox(uint64_t attempt, const std::string& channel) {
  std::scoped_lock lk(boxes_mu_);
  boxes_.erase(ChannelKey{.attempt = attempt, .channel = channel});
}

Status FlockExchange::OnIncomingPacket(proto::ExchangePacket packet) {
  auto box = GetOrCreateBox(packet.attempt(), packet.channel());
  const size_t pkt_bytes = std::max<size_t>(1, PacketBytes(packet));
  {
    std::unique_lock<std::mutex> lk(box->mu);
    RETURN_IF_FAIL(WaitBox(
        box.get(), lk, box->space_cv, box->cv,
        [&]() {
          return packet.is_end() || box->failed ||
                 box->queued.Bytes() < kMaxBoxQueuedBytes;
        },
        "exchange backpressure timeout"));
    if (packet.is_end()) {
      box->ended_peers++;
    } else {
      if (!box->queued.TryAdd(pkt_bytes)) return Status::kMemoryLimitExceeded;
      box->queue.push_back(std::move(packet));
    }
  }
  box->cv.notify_one();
  return Status::kSuccess;
}

Status FlockExchange::RunWithReceiver(uint64_t attempt,
                                      const std::string& channel,
                                      uint32_t expected_peers,
                                      const PacketFn& on_packet,
                                      const std::function<Status()>& send_fn,
                                      grpc::ServerContext* rpc) {
  if (expected_peers == 0) {
    UnwindGuard cleanup([&]() { EraseBox(attempt, channel); });
    return send_fn();
  }
  auto box = GetOrCreateBox(attempt, channel);
  Status recv_status = Status::kSuccess;
  auto* parent = OocQueryScope::CurrentScope();
  const auto deadline = ThreadStatementDeadlineNs();
  const auto* cancel = ThreadStatementCancelFlag();
  std::thread receiver([&]() {
    ScopedStatementDeadline guard(deadline, cancel);
    InheritedOocQueryScope inherited(parent);
    try {
      for (proto::ExchangePacket pkt;;) {
        bool done = false;
        Status st = PopBoxPacket(box.get(), expected_peers, &pkt, &done, rpc);
        if (st.ok() && !done) {
          st = on_packet(std::move(pkt));
        }
        if (!st.ok() || done) {
          recv_status = std::move(st);
          break;
        }
      }
    } catch (...) {
      recv_status = StatusFromCurrentException("exchange receiver failed");
    }
    if (!recv_status.ok()) {
      FailBox(attempt, channel, ToString(recv_status));
    }
  });
  UnwindGuard cleanup([&]() {
    if (receiver.joinable()) {
      receiver.join();
    }
    EraseBox(attempt, channel);
  });
  Status send_status;
  try {
    send_status = send_fn();
  } catch (...) {
    send_status = StatusFromCurrentException("exchange sender failed");
  }
  if (!send_status.ok()) {
    FailBox(attempt, channel, ToString(send_status));
  }
  receiver.join();
  EraseBox(attempt, channel);
  cleanup.Disarm();
  RETURN_IF_FAIL(send_status);
  return recv_status;
}

StatusOr<ExchangeCounters> FlockExchange::ExchangeBlocks(
    uint64_t attempt, const std::string& channel, bool gather_to_0,
    std::optional<size_t> key_col, const Pump& pump, const RowConsumer& on_row,
    grpc::ServerContext* rpc) {
  ExchangeCounters counters;
  std::mutex sink_mu;
  auto emit_local = [&](Row&& r) -> Status {
    counters.mapped_rows++;
    counters.local_rows++;
    counters.received_rows++;
    std::scoped_lock lk(sink_mu);
    return on_row(std::move(r));
  };

  uint64_t remote_rows = 0, remote_bytes = 0;
  auto on_packet = [&](proto::ExchangePacket&& pkt) -> Status {
    if (!pkt.has_block_frame()) {
      return Status::kSuccess;
    }
    const auto& frame = pkt.block_frame();
    remote_rows += frame.row_count();
    remote_bytes += frame.row_block().size();
    uint32_t decoded = 0;
    RowBlockCursor cursor;
    RETURN_IF_FAIL(cursor.Open(frame.row_block()));
    std::scoped_lock lk(sink_mu);
    for (Row r;;) {
      ASSIGN_OR_RETURN(bool, has, cursor.Next(r));
      if (!has) {
        break;
      }
      ++decoded;
      RETURN_IF_FAIL(on_row(std::move(r)));
    }
    return Require(decoded == frame.row_count(),
                   "exchange frame row count mismatch");
  };

  auto send_fn = [&]() -> Status {
    if (world_size_ == 1 || (gather_to_0 && rank_ == 0)) {
      return pump(emit_local);
    }
    std::vector<std::unique_ptr<PeerSender>> senders(world_size_);
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d != rank_ && (!gather_to_0 || d == 0)) {
        senders[d] = std::make_unique<PeerSender>(stubs_[d].get(), attempt,
                                                  channel, rank_);
      }
    }
    UnwindGuard cancel([&]() {
      for (auto& s : senders) {
        if (s) {
          s->Cancel();
        }
      }
    });
    struct Buf {
      std::vector<Row> rows;
      ExchangeBufferCharge charge;
      uint64_t sent{0};
    };
    std::vector<Buf> bufs(key_col ? world_size_ : 1);
    auto flush_idx = [&](size_t idx) -> Status {
      auto& b = bufs[idx];
      if (b.rows.empty()) {
        return Status::kSuccess;
      }
      proto::ExchangePacket pkt;
      auto* f = pkt.mutable_block_frame();
      RETURN_IF_FAIL(EncodeRowBlock(b.rows, f->mutable_row_block()));
      const auto n = static_cast<uint32_t>(b.rows.size());
      f->set_row_count(n);
      const size_t blksz = f->row_block().size();
      b.sent += n;
      if (gather_to_0 || key_col) {
        const uint32_t d = gather_to_0 ? 0 : static_cast<uint32_t>(idx);
        counters.mapped_rows += n;
        counters.cross_rows += n;
        f->set_dest_rank(d);
        RETURN_IF_FAIL(
            senders[d]->WritePkt(pkt, blksz, "ExchangeStream write failed"));
      } else {
        counters.mapped_rows += static_cast<uint64_t>(n) * world_size_;
        counters.local_rows += n;
        counters.received_rows += n;
        counters.cross_rows += static_cast<uint64_t>(n) * (world_size_ - 1);
        for (uint32_t d = 0; d < world_size_; ++d) {
          if (d != rank_) {
            f->set_dest_rank(d);
            RETURN_IF_FAIL(senders[d]->WritePkt(pkt, blksz,
                                                "ExchangeStream write failed"));
          }
        }
        std::scoped_lock lk(sink_mu);
        for (auto& r : b.rows) {
          RETURN_IF_FAIL(on_row(std::move(r)));
        }
      }
      b.rows.clear();
      b.charge.ReleaseAll();
      return Status::kSuccess;
    };

    RETURN_IF_FAIL(pump([&](Row&& row) -> Status {
      size_t target = 0;
      if (key_col) {
        RETURN_IF_FAIL(Require(*key_col < row.Count(), "scatter key range"));
        RETURN_IF_FAIL(
            TakeInto(GroupOwner(row[*key_col], world_size_), target));
        if (target == rank_) {
          return emit_local(std::move(row));
        }
      }
      auto& b = bufs[target];
      const size_t bytes = EstimateRowBytesFast(row);
      if (!b.charge.TryAdd(bytes)) {
        RETURN_IF_FAIL(flush_idx(target));
        if (!b.charge.TryAdd(bytes)) return Status::kMemoryLimitExceeded;
      }
      b.rows.push_back(std::move(row));
      if (b.charge.Bytes() >= kMaxBlockBytes || b.rows.size() >= kMaxBlockRows)
        return flush_idx(target);
      return Status::kSuccess;
    }));
    for (size_t i = 0; i < bufs.size(); ++i) {
      RETURN_IF_FAIL(flush_idx(i));
    }
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (senders[d]) {
        ASSIGN_OR_RETURN(
            uint64_t, sent,
            senders[d]->Finish(key_col ? bufs[d].sent : bufs[0].sent));
        counters.peer_bytes_sent += sent;
      }
    }
    cancel.Disarm();
    return Status::kSuccess;
  };

  RETURN_IF_FAIL(RunWithReceiver(
      attempt, channel, (gather_to_0 && rank_ != 0) ? 0 : (world_size_ - 1),
      on_packet, send_fn, rpc));
  counters.received_rows += remote_rows;
  counters.peer_bytes_received += remote_bytes;
  return counters;
}

Status FlockExchange::RunControlExchange(
    uint64_t attempt, const std::string& channel, bool gather_to_0,
    uint64_t local_count, const PacketFn& on_packet,
    const std::function<Status(proto::ExchangePacket&, uint64_t*)>& make_pkt,
    ExchangeCounters* counters, grpc::ServerContext* rpc) {
  const bool recv = !gather_to_0 || rank_ == 0;
  const bool sends = !gather_to_0 || rank_ != 0;
  if (counters != nullptr) {
    counters->mapped_rows +=
        gather_to_0 ? local_count : local_count * world_size_;
    if (recv) {
      counters->local_rows += local_count;
      counters->received_rows += local_count;
    }
    counters->cross_rows += gather_to_0 ? (rank_ == 0 ? 0 : local_count)
                                        : local_count * (world_size_ - 1);
  }
  if (world_size_ == 1) {
    return Status::kSuccess;
  }
  uint64_t sent_bytes = 0;
  auto send_fn = [&]() -> Status {
    if (!sends) {
      return Status::kSuccess;
    }
    proto::ExchangePacket pkt;
    uint64_t bytes = 0;
    RETURN_IF_FAIL(make_pkt(pkt, &bytes));
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d != rank_ && (!gather_to_0 || d == 0)) {
        PeerSender sender(stubs_[d].get(), attempt, channel, rank_);
        // An empty exact domain is a real filter with a zero-byte proto.
        if (local_count > 0) {
          proto::ExchangePacket copy = pkt;
          RETURN_IF_FAIL(sender.WritePkt(copy, bytes, "control write failed"));
        }
        ASSIGN_OR_RETURN(uint64_t, sent, sender.Finish(local_count));
        sent_bytes += sent;
      }
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(RunWithReceiver(attempt, channel, recv ? world_size_ - 1 : 0,
                                 on_packet, send_fn, rpc));
  if (counters != nullptr) {
    counters->peer_bytes_sent += sent_bytes;
  }
  return Status::kSuccess;
}

StatusOr<std::vector<Row>> FlockExchange::ExchangeRows(
    uint64_t attempt, const std::string& channel, bool gather_to_0,
    const std::vector<Row>& local_rows, ExchangeCounters* counters,
    grpc::ServerContext* rpc) {
  std::vector<Row> all;
  if (!gather_to_0 || rank_ == 0) {
    all = local_rows;
    if (!gather_to_0) {
      all.reserve(local_rows.size() * world_size_);
    }
  }
  uint64_t remote_bytes = 0;
  auto on_pkt = [&](proto::ExchangePacket&& pkt) {
    if (pkt.has_row_batch()) {
      const auto& b = pkt.row_batch();
      remote_bytes += static_cast<uint64_t>(b.ByteSizeLong());
      ReserveGeometric(all, static_cast<size_t>(b.rows_size()));
      for (const auto& r : b.rows()) {
        all.push_back(ProtoToRow(r));
      }
    }
    return Status::kSuccess;
  };
  auto make_pkt = [&](proto::ExchangePacket& pkt, uint64_t* bytes) -> Status {
    if (!local_rows.empty()) {
      auto* rb = pkt.mutable_row_batch();
      rb->mutable_rows()->Reserve(static_cast<int>(local_rows.size()));
      for (const auto& r : local_rows) {
        RETURN_IF_FAIL(RowToProto(r, rb->add_rows()));
      }
      *bytes = static_cast<uint64_t>(rb->ByteSizeLong());
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(RunControlExchange(attempt, channel, gather_to_0,
                                    local_rows.size(), on_pkt, make_pkt,
                                    counters, rpc));
  if (counters != nullptr) {
    if (!gather_to_0 || rank_ == 0) {
      counters->received_rows += all.size() - local_rows.size();
    }
    counters->peer_bytes_received += remote_bytes;
  }
  return all;
}

StatusOr<FlockDomainFilter> FlockExchange::BroadcastDomainFilter(
    uint64_t attempt, const std::string& channel,
    const FlockDomainFilter& local_filter, ExchangeCounters* counters,
    grpc::ServerContext* rpc) {
  FlockDomainFilter combined = local_filter;
  uint64_t remote_bytes = 0, received = 0;
  auto on_pkt = [&](proto::ExchangePacket&& pkt) -> Status {
    if (!pkt.has_domain_filter()) {
      return Status::kSuccess;
    }
    remote_bytes += static_cast<uint64_t>(pkt.domain_filter().ByteSizeLong());
    ++received;
    return combined.MergeFromProto(pkt.domain_filter());
  };
  auto make_pkt = [&](proto::ExchangePacket& pkt, uint64_t* bytes) {
    local_filter.ToProto(pkt.mutable_domain_filter());
    *bytes = static_cast<uint64_t>(pkt.domain_filter().ByteSizeLong());
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(RunControlExchange(attempt, channel, false, 1, on_pkt,
                                    make_pkt, counters, rpc));
  if (counters != nullptr) {
    counters->received_rows += received;
    counters->peer_bytes_received += remote_bytes;
  }
  return combined;
}

}  // namespace tinylamb::flock
