// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_exchange.hpp"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <thread>
#include <utility>

#include "cloud/flock/catalog_worker.hpp"
#include "common/container_util.hpp"
#include "common/unwind_guard.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb::flock {

namespace {
constexpr size_t kMaxBlockRows = 1024;
constexpr size_t kMaxBlockBytes = 128U << 10;
constexpr int kMaxGrpcMessageBytes = 64 * 1024 * 1024;
constexpr size_t kMaxBoxQueuedBytes = 8ULL << 20;
constexpr std::chrono::seconds kExchangeWaitTimeout{300};
constexpr std::chrono::seconds kExchangeRpcTimeout{300};

size_t PacketBytes(const proto::ExchangePacket& pkt) {
  switch (pkt.payload_case()) {
    case proto::ExchangePacket::kBlockFrame:
      return pkt.block_frame().row_block().size();
    case proto::ExchangePacket::kRowBatch:
      return static_cast<size_t>(pkt.row_batch().ByteSizeLong());
    case proto::ExchangePacket::kDomainFilter:
      return static_cast<size_t>(pkt.domain_filter().ByteSizeLong());
    case proto::ExchangePacket::PAYLOAD_NOT_SET:
      return 0;
  }
  return 0;
}

Status EncodeRowBatches(const std::vector<Row>& rows,
                        proto::RowBatch* out_batch) {
  out_batch->mutable_rows()->Reserve(static_cast<int>(rows.size()));
  for (const auto& r : rows) {
    RETURN_IF_FAIL(RowToProto(r, out_batch->add_rows()));
  }
  return Status::kSuccess;
}
}  // namespace

FlockExchange::FlockExchange(uint32_t rank, uint32_t world_size,
                             FlockTlsOptions tls_options)
    : rank_(rank),
      world_size_(world_size),
      tls_options_(std::move(tls_options)) {}

FlockExchange::~FlockExchange() { Shutdown(); }

Status FlockExchange::SetTopology(const std::vector<std::string>& endpoints) {
  if (endpoints.size() != world_size_) {
    return StatusError(StatusCode::kInvalidArgument, "topology size mismatch");
  }
  std::vector<std::unique_ptr<proto::FlockNode::Stub>> next_stubs(world_size_);
  grpc::ChannelArguments base_args;
  base_args.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
  base_args.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
  for (uint32_t i = 0; i < world_size_; ++i) {
    if (i == rank_) {
      continue;
    }
    grpc::ChannelArguments peer_args = base_args;
    ASSIGN_OR_RETURN(
        std::shared_ptr<grpc::ChannelCredentials>, creds,
        BuildFlockChannelCredentials(endpoints[i], tls_options_, &peer_args));
    auto channel = grpc::CreateCustomChannel(endpoints[i], creds, peer_args);
    next_stubs[i] = proto::FlockNode::NewStub(channel);
  }
  stubs_ = std::move(next_stubs);
  return Status::kSuccess;
}

void FlockExchange::Shutdown() {
  std::vector<std::shared_ptr<ChannelBox>> open_boxes;
  {
    std::scoped_lock lk(boxes_mu_);
    shutting_down_ = true;
    open_boxes.reserve(boxes_.size());
    for (const auto& [_, box] : boxes_) {
      if (box) {
        open_boxes.push_back(box);
      }
    }
  }
  for (const auto& box : open_boxes) {
    {
      std::scoped_lock lk(box->mu);
      if (!box->failed) {
        box->failed = true;
        box->error = "exchange shutting down";
      }
    }
    box->cv.notify_all();
    box->space_cv.notify_all();
  }
}

void FlockExchange::FailBox(uint64_t attempt, const std::string& channel,
                            const std::string& error) {
  auto box = GetOrCreateBox(attempt, channel);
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

std::shared_ptr<FlockExchange::ChannelBox> FlockExchange::GetOrCreateBox(
    uint64_t attempt, const std::string& channel) {
  std::scoped_lock lk(boxes_mu_);
  ChannelKey key{.attempt = attempt, .channel = channel};
  auto& box = boxes_[key];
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
    if (!packet.is_end()) {
      const bool ok = box->space_cv.wait_for(lk, kExchangeWaitTimeout, [&]() {
        return box->failed || box->queued_bytes < kMaxBoxQueuedBytes;
      });
      if (!ok) {
        box->failed = true;
        box->error = "exchange receive backpressure timed out";
        box->cv.notify_all();
        return StatusError(StatusCode::kRuntimeError, box->error);
      }
    }
    if (box->failed) {
      return StatusError(StatusCode::kRuntimeError,
                         box->error.empty() ? "exchange failed" : box->error);
    }
    if (packet.is_end()) {
      box->ended_peers++;
    } else {
      box->queued_bytes += pkt_bytes;
      box->queue.push_back(std::move(packet));
    }
  }
  box->cv.notify_one();
  return Status::kSuccess;
}

Status FlockExchange::PopBoxPacket(ChannelBox* box, uint32_t expected_peers,
                                   proto::ExchangePacket* out, bool* done) {
  *done = false;
  std::unique_lock<std::mutex> lk(box->mu);
  for (;;) {
    const bool ready = box->cv.wait_for(lk, kExchangeWaitTimeout, [&]() {
      return !box->queue.empty() || box->ended_peers >= expected_peers ||
             box->failed;
    });
    if (!ready) {
      box->failed = true;
      box->error = "timed out waiting for peer exchange";
      box->space_cv.notify_all();
      return StatusError(StatusCode::kRuntimeError, box->error);
    }
    if (box->failed) {
      return StatusError(
          InferStatusCodeFromMessage(box->error, StatusCode::kRuntimeError),
          box->error.empty() ? "peer exchange failed" : box->error);
    }
    if (box->queue.empty()) {
      if (box->ended_peers >= expected_peers) {
        *done = true;
        return Status::kSuccess;
      }
      continue;
    }
    *out = std::move(box->queue.front());
    box->queue.pop_front();
    const size_t pkt_bytes = std::max<size_t>(1, PacketBytes(*out));
    box->queued_bytes -= std::min(box->queued_bytes, pkt_bytes);
    box->space_cv.notify_one();
    return Status::kSuccess;
  }
}

Status FlockExchange::RunWithReceiver(
    uint64_t attempt, const std::string& channel, uint32_t expected_peers,
    const std::function<Status(proto::ExchangePacket&&)>& on_packet,
    const std::function<Status()>& send_fn) {
  auto box = GetOrCreateBox(attempt, channel);
  Status recv_status = Status::kSuccess;
  std::thread receiver([&]() {
    for (;;) {
      proto::ExchangePacket pkt;
      bool done = false;
      Status pop_st = PopBoxPacket(box.get(), expected_peers, &pkt, &done);
      if (!pop_st.ok()) {
        recv_status = std::move(pop_st);
        FailBox(attempt, channel, recv_status.GetMessage());
        return;
      }
      if (done) {
        return;
      }
      Status handle_st = on_packet(std::move(pkt));
      if (!handle_st.ok()) {
        recv_status = std::move(handle_st);
        FailBox(attempt, channel, recv_status.GetMessage());
        return;
      }
    }
  });
  UnwindGuard cleanup([&]() {
    if (receiver.joinable()) {
      receiver.join();
    }
    EraseBox(attempt, channel);
  });

  Status send_status = send_fn();
  if (!send_status.ok()) {
    FailBox(attempt, channel, send_status.GetMessage());
  }
  receiver.join();
  EraseBox(attempt, channel);
  cleanup.Disarm();

  RETURN_IF_FAIL(send_status);
  RETURN_IF_FAIL(recv_status);
  return Status::kSuccess;
}

FlockExchange::PeerSender::PeerSender(proto::FlockNode::Stub* stub,
                                      uint64_t attempt, std::string channel,
                                      uint32_t src_rank)
    : attempt_(attempt), channel_(std::move(channel)), src_rank_(src_rank) {
  ctx_.set_deadline(std::chrono::system_clock::now() + kExchangeRpcTimeout);
  if (stub != nullptr) {
    writer_ = stub->ExchangeStream(&ctx_, &ack_);
  }
}

Status FlockExchange::PeerSender::SendBlock(uint32_t dest_rank,
                                            const std::string& block,
                                            uint32_t row_count) {
  if (!writer_) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream writer unavailable");
  }
  proto::ExchangePacket pkt;
  pkt.set_attempt(attempt_);
  pkt.set_channel(channel_);
  pkt.set_src_rank(src_rank_);
  auto* frame = pkt.mutable_block_frame();
  frame->set_dest_rank(dest_rank);
  frame->set_row_count(row_count);
  frame->set_row_block(block);
  bytes_sent_ += block.size();
  if (!writer_->Write(pkt)) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream write failed");
  }
  return Status::kSuccess;
}

Status FlockExchange::PeerSender::SendRowBatch(const proto::RowBatch& batch) {
  if (!writer_) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream writer unavailable");
  }
  proto::ExchangePacket pkt;
  pkt.set_attempt(attempt_);
  pkt.set_channel(channel_);
  pkt.set_src_rank(src_rank_);
  *pkt.mutable_row_batch() = batch;
  bytes_sent_ += static_cast<uint64_t>(batch.ByteSizeLong());
  if (!writer_->Write(pkt)) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream row write failed");
  }
  return Status::kSuccess;
}

Status FlockExchange::PeerSender::SendDomainFilter(
    const FlockDomainFilter& filter) {
  if (!writer_) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream writer unavailable");
  }
  proto::ExchangePacket pkt;
  pkt.set_attempt(attempt_);
  pkt.set_channel(channel_);
  pkt.set_src_rank(src_rank_);
  filter.ToProto(pkt.mutable_domain_filter());
  bytes_sent_ += static_cast<uint64_t>(pkt.domain_filter().ByteSizeLong());
  if (!writer_->Write(pkt)) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream filter write failed");
  }
  return Status::kSuccess;
}

StatusOr<uint64_t> FlockExchange::PeerSender::Finish(uint64_t total_sent_rows) {
  if (!writer_) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream writer unavailable");
  }
  proto::ExchangePacket end_pkt;
  end_pkt.set_attempt(attempt_);
  end_pkt.set_channel(channel_);
  end_pkt.set_src_rank(src_rank_);
  end_pkt.set_is_end(true);
  end_pkt.set_total_sent_rows(total_sent_rows);
  if (!writer_->Write(end_pkt)) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream end write failed");
  }
  writer_->WritesDone();
  grpc::Status status = writer_->Finish();
  if (!status.ok() || !ack_.ok()) {
    return StatusError(StatusCode::kIOError,
                       "gRPC ExchangeStream finish failed: " +
                           status.error_message() + " " + ack_.error());
  }
  return bytes_sent_;
}

void FlockExchange::PeerSender::Cancel() { ctx_.TryCancel(); }

StatusOr<ExchangeCounters> FlockExchange::GatherBlocks(
    uint64_t attempt, const std::string& channel,
    const std::function<StatusOr<bool>(Row&)>& produce_row,
    const std::function<Status(Row&&)>& on_row) {
  ExchangeCounters counters;
  if (rank_ == 0) {
    auto box = (world_size_ > 1) ? GetOrCreateBox(attempt, channel) : nullptr;
    UnwindGuard box_cleanup([&]() {
      if (world_size_ > 1) {
        EraseBox(attempt, channel);
      }
    });
    Row row;
    for (;;) {
      ASSIGN_OR_RETURN(bool, has_row, produce_row(row));
      if (!has_row) {
        break;
      }
      counters.mapped_rows++;
      counters.local_rows++;
      counters.received_rows++;
      RETURN_IF_FAIL(on_row(std::move(row)));
    }

    if (world_size_ > 1) {
      const uint32_t expected_peers = world_size_ - 1;
      for (;;) {
        proto::ExchangePacket pkt;
        bool done = false;
        RETURN_IF_FAIL(PopBoxPacket(box.get(), expected_peers, &pkt, &done));
        if (done) {
          break;
        }
        if (pkt.has_block_frame()) {
          const auto& frame = pkt.block_frame();
          counters.received_rows += frame.row_count();
          counters.peer_bytes_received += frame.row_block().size();
          RowBlockCursor cursor;
          RETURN_IF_FAIL(cursor.Open(frame.row_block()));
          Row decoded;
          for (;;) {
            ASSIGN_OR_RETURN(bool, has_decoded, cursor.Next(decoded));
            if (!has_decoded) {
              break;
            }
            RETURN_IF_FAIL(on_row(std::move(decoded)));
          }
        }
      }
    }
    return counters;
  }

  // Non-zero rank: stream encoded RowBlocks to rank 0.
  PeerSender sender(stubs_[0].get(), attempt, channel, rank_);
  std::vector<Row> buf;
  buf.reserve(kMaxBlockRows);
  size_t bytes = 0;
  auto flush_remote = [&]() -> Status {
    if (buf.empty()) {
      return Status::kSuccess;
    }
    std::string block;
    RETURN_IF_FAIL(EncodeRowBlock(buf, &block));
    const auto n = static_cast<uint32_t>(buf.size());
    counters.mapped_rows += n;
    counters.cross_rows += n;
    RETURN_IF_FAIL(sender.SendBlock(0, block, n));
    buf.clear();
    bytes = 0;
    return Status::kSuccess;
  };
  Row row;
  for (;;) {
    ASSIGN_OR_RETURN(bool, has_row, produce_row(row));
    if (!has_row) {
      break;
    }
    bytes += EstimateRowMemoryBytes(row);
    buf.push_back(std::move(row));
    if (bytes >= kMaxBlockBytes || buf.size() >= kMaxBlockRows) {
      RETURN_IF_FAIL(flush_remote());
    }
  }
  RETURN_IF_FAIL(flush_remote());
  ASSIGN_OR_RETURN(uint64_t, sent, sender.Finish(counters.cross_rows));
  counters.peer_bytes_sent = sent;
  return counters;
}

StatusOr<ExchangeCounters> FlockExchange::ScatterBlocksByKey(
    uint64_t attempt, const std::string& channel, size_t key_col,
    const std::function<StatusOr<bool>(Row&)>& produce_row,
    const std::function<Status(Row&&)>& on_row) {
  ExchangeCounters counters;
  if (world_size_ == 1) {
    return GatherBlocks(attempt, channel, produce_row, on_row);
  }
  std::mutex sink_mu;
  uint64_t remote_rows = 0;
  uint64_t remote_bytes = 0;
  std::vector<Row> decoded;
  decoded.reserve(kMaxBlockRows);

  auto on_packet = [&](proto::ExchangePacket&& pkt) -> Status {
    if (!pkt.has_block_frame()) {
      return Status::kSuccess;
    }
    const auto& frame = pkt.block_frame();
    remote_rows += frame.row_count();
    remote_bytes += frame.row_block().size();
    decoded.clear();
    RowBlockCursor cursor;
    RETURN_IF_FAIL(cursor.Open(frame.row_block()));
    Row r;
    for (;;) {
      ASSIGN_OR_RETURN(bool, has_row, cursor.Next(r));
      if (!has_row) {
        break;
      }
      decoded.push_back(std::move(r));
    }
    std::scoped_lock lk(sink_mu);
    for (auto& dr : decoded) {
      RETURN_IF_FAIL(on_row(std::move(dr)));
    }
    return Status::kSuccess;
  };

  auto send_fn = [&]() -> Status {
    std::vector<std::unique_ptr<PeerSender>> senders(world_size_);
    for (uint32_t i = 0; i < world_size_; ++i) {
      if (i != rank_) {
        senders[i] = std::make_unique<PeerSender>(stubs_[i].get(), attempt,
                                                  channel, rank_);
      }
    }
    UnwindGuard cancel_senders([&]() {
      for (auto& s : senders) {
        if (s) {
          s->Cancel();
        }
      }
    });

    struct Buf {
      std::vector<Row> rows;
      size_t bytes{0};
      uint64_t sent_rows{0};
    };
    std::vector<Buf> bufs(world_size_);
    auto flush_dest = [&](uint32_t dest) -> Status {
      auto& b = bufs[dest];
      if (b.rows.empty()) {
        return Status::kSuccess;
      }
      const auto n = static_cast<uint32_t>(b.rows.size());
      counters.mapped_rows += n;
      std::string block;
      RETURN_IF_FAIL(EncodeRowBlock(b.rows, &block));
      counters.cross_rows += n;
      b.sent_rows += n;
      RETURN_IF_FAIL(senders[dest]->SendBlock(dest, block, n));
      b.rows.clear();
      b.bytes = 0;
      return Status::kSuccess;
    };

    Row row;
    for (;;) {
      ASSIGN_OR_RETURN(bool, has_row, produce_row(row));
      if (!has_row) {
        break;
      }
      if (key_col >= row.Count()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "scatter key column out of range");
      }
      ASSIGN_OR_RETURN(size_t, owner, GroupOwner(row[key_col], world_size_));
      const auto dest = static_cast<uint32_t>(owner);
      if (dest == rank_) {
        counters.mapped_rows += 1;
        counters.local_rows += 1;
        counters.received_rows += 1;
        std::scoped_lock lk(sink_mu);
        RETURN_IF_FAIL(on_row(std::move(row)));
      } else {
        auto& b = bufs[dest];
        if (b.rows.capacity() == 0) {
          b.rows.reserve(kMaxBlockRows);
        }
        b.bytes += EstimateRowMemoryBytes(row);
        b.rows.push_back(std::move(row));
        if (b.bytes >= kMaxBlockBytes || b.rows.size() >= kMaxBlockRows) {
          RETURN_IF_FAIL(flush_dest(dest));
        }
      }
    }
    for (uint32_t d = 0; d < world_size_; ++d) {
      RETURN_IF_FAIL(flush_dest(d));
    }
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d != rank_) {
        ASSIGN_OR_RETURN(uint64_t, sent, senders[d]->Finish(bufs[d].sent_rows));
        counters.peer_bytes_sent += sent;
      }
    }
    cancel_senders.Disarm();
    return Status::kSuccess;
  };

  RETURN_IF_FAIL(
      RunWithReceiver(attempt, channel, world_size_ - 1, on_packet, send_fn));
  counters.received_rows += remote_rows;
  counters.peer_bytes_received += remote_bytes;
  return counters;
}

StatusOr<ExchangeCounters> FlockExchange::BroadcastBlocks(
    uint64_t attempt, const std::string& channel,
    const std::function<StatusOr<bool>(Row&)>& produce_row,
    const std::function<Status(Row&&)>& on_row) {
  ExchangeCounters counters;
  if (world_size_ == 1) {
    return GatherBlocks(attempt, channel, produce_row, on_row);
  }
  std::mutex sink_mu;
  uint64_t remote_rows = 0;
  uint64_t remote_bytes = 0;
  std::vector<Row> decoded;
  decoded.reserve(kMaxBlockRows);

  auto on_packet = [&](proto::ExchangePacket&& pkt) -> Status {
    if (!pkt.has_block_frame()) {
      return Status::kSuccess;
    }
    const auto& frame = pkt.block_frame();
    remote_rows += frame.row_count();
    remote_bytes += frame.row_block().size();
    decoded.clear();
    RowBlockCursor cursor;
    RETURN_IF_FAIL(cursor.Open(frame.row_block()));
    Row r;
    for (;;) {
      ASSIGN_OR_RETURN(bool, has_row, cursor.Next(r));
      if (!has_row) {
        break;
      }
      decoded.push_back(std::move(r));
    }
    std::scoped_lock lk(sink_mu);
    for (auto& dr : decoded) {
      RETURN_IF_FAIL(on_row(std::move(dr)));
    }
    return Status::kSuccess;
  };

  auto send_fn = [&]() -> Status {
    std::vector<std::unique_ptr<PeerSender>> senders(world_size_);
    for (uint32_t i = 0; i < world_size_; ++i) {
      if (i != rank_) {
        senders[i] = std::make_unique<PeerSender>(stubs_[i].get(), attempt,
                                                  channel, rank_);
      }
    }
    UnwindGuard cancel_senders([&]() {
      for (auto& s : senders) {
        if (s) {
          s->Cancel();
        }
      }
    });

    std::vector<Row> buf;
    buf.reserve(kMaxBlockRows);
    size_t bytes = 0;
    uint64_t sent_per_peer = 0;
    auto flush = [&]() -> Status {
      if (buf.empty()) {
        return Status::kSuccess;
      }
      std::string block;
      RETURN_IF_FAIL(EncodeRowBlock(buf, &block));
      const auto n = static_cast<uint64_t>(buf.size());
      counters.mapped_rows += n * world_size_;
      counters.local_rows += n;
      counters.received_rows += n;
      counters.cross_rows += n * (world_size_ - 1);
      sent_per_peer += n;
      for (uint32_t d = 0; d < world_size_; ++d) {
        if (d != rank_) {
          RETURN_IF_FAIL(
              senders[d]->SendBlock(d, block, static_cast<uint32_t>(n)));
        }
      }
      {
        std::scoped_lock lk(sink_mu);
        for (auto& r : buf) {
          RETURN_IF_FAIL(on_row(std::move(r)));
        }
      }
      buf.clear();
      bytes = 0;
      return Status::kSuccess;
    };

    Row row;
    for (;;) {
      ASSIGN_OR_RETURN(bool, has_row, produce_row(row));
      if (!has_row) {
        break;
      }
      bytes += EstimateRowMemoryBytes(row);
      buf.push_back(std::move(row));
      if (bytes >= kMaxBlockBytes || buf.size() >= kMaxBlockRows) {
        RETURN_IF_FAIL(flush());
      }
    }
    RETURN_IF_FAIL(flush());
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d != rank_) {
        ASSIGN_OR_RETURN(uint64_t, sent, senders[d]->Finish(sent_per_peer));
        counters.peer_bytes_sent += sent;
      }
    }
    cancel_senders.Disarm();
    return Status::kSuccess;
  };

  RETURN_IF_FAIL(
      RunWithReceiver(attempt, channel, world_size_ - 1, on_packet, send_fn));
  counters.received_rows += remote_rows;
  counters.peer_bytes_received += remote_bytes;
  return counters;
}

StatusOr<std::vector<Row>> FlockExchange::BroadcastRows(
    uint64_t attempt, const std::string& channel,
    const std::vector<Row>& local_rows, ExchangeCounters* counters) {
  std::vector<Row> all;
  all.reserve(local_rows.size() * world_size_);
  all.insert(all.end(), local_rows.begin(), local_rows.end());
  const uint64_t n = local_rows.size();
  if (counters != nullptr) {
    counters->mapped_rows += n * world_size_;
    counters->local_rows += n;
    counters->received_rows += n;
    counters->cross_rows += n * (world_size_ - 1);
  }
  if (world_size_ == 1) {
    return all;
  }
  uint64_t remote_bytes = 0;
  uint64_t sent_bytes = 0;

  auto on_packet = [&](proto::ExchangePacket&& pkt) -> Status {
    if (pkt.has_row_batch()) {
      remote_bytes += static_cast<uint64_t>(pkt.row_batch().ByteSizeLong());
      ReserveGeometric(all, static_cast<size_t>(pkt.row_batch().rows_size()));
      for (const auto& r : pkt.row_batch().rows()) {
        all.push_back(ProtoToRow(r));
      }
    }
    return Status::kSuccess;
  };

  auto send_fn = [&]() -> Status {
    proto::RowBatch encoded_batch;
    if (!local_rows.empty()) {
      RETURN_IF_FAIL(EncodeRowBatches(local_rows, &encoded_batch));
    }
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d == rank_) {
        continue;
      }
      PeerSender sender(stubs_[d].get(), attempt, channel, rank_);
      if (!local_rows.empty()) {
        RETURN_IF_FAIL(sender.SendRowBatch(encoded_batch));
      }
      ASSIGN_OR_RETURN(uint64_t, sent, sender.Finish(n));
      sent_bytes += sent;
    }
    return Status::kSuccess;
  };

  RETURN_IF_FAIL(
      RunWithReceiver(attempt, channel, world_size_ - 1, on_packet, send_fn));
  if (counters != nullptr) {
    counters->received_rows += all.size() - n;
    counters->peer_bytes_sent += sent_bytes;
    counters->peer_bytes_received += remote_bytes;
  }
  return all;
}

StatusOr<std::vector<Row>> FlockExchange::GatherRows(
    uint64_t attempt, const std::string& channel,
    const std::vector<Row>& local_rows, ExchangeCounters* counters) {
  const uint64_t n = local_rows.size();
  if (rank_ == 0) {
    std::vector<Row> all = local_rows;
    if (counters != nullptr) {
      counters->mapped_rows += n;
      counters->local_rows += n;
      counters->received_rows += n;
    }
    if (world_size_ == 1) {
      return all;
    }
    auto box = GetOrCreateBox(attempt, channel);
    UnwindGuard box_cleanup([&]() { EraseBox(attempt, channel); });
    const uint32_t expected_peers = world_size_ - 1;
    uint64_t remote_bytes = 0;
    for (;;) {
      proto::ExchangePacket pkt;
      bool done = false;
      RETURN_IF_FAIL(PopBoxPacket(box.get(), expected_peers, &pkt, &done));
      if (done) {
        break;
      }
      if (pkt.has_row_batch()) {
        remote_bytes += static_cast<uint64_t>(pkt.row_batch().ByteSizeLong());
        ReserveGeometric(all, static_cast<size_t>(pkt.row_batch().rows_size()));
        for (const auto& r : pkt.row_batch().rows()) {
          all.push_back(ProtoToRow(r));
        }
      }
    }
    if (counters != nullptr) {
      counters->received_rows += (all.size() - n);
      counters->peer_bytes_received += remote_bytes;
    }
    return all;
  }

  PeerSender sender(stubs_[0].get(), attempt, channel, rank_);
  if (!local_rows.empty()) {
    proto::RowBatch encoded_batch;
    RETURN_IF_FAIL(EncodeRowBatches(local_rows, &encoded_batch));
    RETURN_IF_FAIL(sender.SendRowBatch(encoded_batch));
  }
  ASSIGN_OR_RETURN(uint64_t, sent_bytes, sender.Finish(n));
  if (counters != nullptr) {
    counters->mapped_rows += n;
    counters->cross_rows += n;
    counters->peer_bytes_sent += sent_bytes;
  }
  return std::vector<Row>{};
}

StatusOr<FlockDomainFilter> FlockExchange::BroadcastDomainFilter(
    uint64_t attempt, const std::string& channel,
    const FlockDomainFilter& local_filter, ExchangeCounters* counters) {
  FlockDomainFilter combined = local_filter;
  if (counters != nullptr) {
    counters->mapped_rows += world_size_;
    counters->local_rows += 1;
    counters->received_rows += 1;
    counters->cross_rows += (world_size_ - 1);
  }
  if (world_size_ == 1) {
    return combined;
  }
  uint64_t remote_bytes = 0;
  uint64_t sent_bytes = 0;
  std::vector<proto::DomainFilter> received_filters;

  auto on_packet = [&](proto::ExchangePacket&& pkt) -> Status {
    if (pkt.has_domain_filter()) {
      remote_bytes += static_cast<uint64_t>(pkt.domain_filter().ByteSizeLong());
      received_filters.push_back(std::move(*pkt.mutable_domain_filter()));
    }
    return Status::kSuccess;
  };

  auto send_fn = [&]() -> Status {
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d == rank_) {
        continue;
      }
      PeerSender sender(stubs_[d].get(), attempt, channel, rank_);
      RETURN_IF_FAIL(sender.SendDomainFilter(local_filter));
      ASSIGN_OR_RETURN(uint64_t, sent, sender.Finish(1));
      sent_bytes += sent;
    }
    return Status::kSuccess;
  };

  RETURN_IF_FAIL(
      RunWithReceiver(attempt, channel, world_size_ - 1, on_packet, send_fn));

  for (const auto& f : received_filters) {
    RETURN_IF_FAIL(combined.MergeFromProto(f));
  }
  if (counters != nullptr) {
    counters->received_rows += received_filters.size();
    counters->peer_bytes_sent += sent_bytes;
    counters->peer_bytes_received += remote_bytes;
  }
  return combined;
}

}  // namespace tinylamb::flock
