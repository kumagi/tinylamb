// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_exchange.hpp"

#include <grpcpp/grpcpp.h>

#include <stdexcept>
#include <thread>

#include "cloud/flock/catalog_worker.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb::flock {

namespace {
constexpr size_t kMaxBlockRows = 1024;
constexpr size_t kMaxBlockBytes = 128U << 10;
constexpr int kMaxGrpcMessageBytes = 64 * 1024 * 1024;
}  // namespace

FlockExchange::FlockExchange(uint32_t rank, uint32_t world_size)
    : rank_(rank), world_size_(world_size) {}

void FlockExchange::SetTopology(const std::vector<std::string>& endpoints) {
  if (endpoints.size() != world_size_) {
    throw std::runtime_error("topology size mismatch");
  }
  stubs_.clear();
  stubs_.resize(world_size_);
  grpc::ChannelArguments args;
  args.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
  args.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
  for (uint32_t i = 0; i < world_size_; ++i) {
    if (i == rank_) {
      continue;
    }
    auto channel = grpc::CreateCustomChannel(
        endpoints[i], grpc::InsecureChannelCredentials(), args);
    stubs_[i] = proto::FlockNode::NewStub(channel);
  }
}

std::shared_ptr<FlockExchange::ChannelBox> FlockExchange::GetOrCreateBox(
    uint64_t attempt, const std::string& channel) {
  std::scoped_lock lk(boxes_mu_);
  ChannelKey key{.attempt = attempt, .channel = channel};
  auto& box = boxes_[key];
  if (!box) {
    box = std::make_shared<ChannelBox>();
  }
  return box;
}

void FlockExchange::EraseBox(uint64_t attempt, const std::string& channel) {
  std::scoped_lock lk(boxes_mu_);
  boxes_.erase(ChannelKey{.attempt = attempt, .channel = channel});
}

void FlockExchange::OnIncomingPacket(const proto::ExchangePacket& packet) {
  auto box = GetOrCreateBox(packet.attempt(), packet.channel());
  {
    std::scoped_lock lk(box->mu);
    if (packet.is_end()) {
      box->ended_peers++;
    } else {
      box->queue.push_back(packet);
    }
  }
  box->cv.notify_one();
}

FlockExchange::PeerSender::PeerSender(proto::FlockNode::Stub* stub,
                                      uint64_t attempt, std::string channel,
                                      uint32_t src_rank)
    : attempt_(attempt), channel_(std::move(channel)), src_rank_(src_rank) {
  writer_ = stub->ExchangeStream(&ctx_, &ack_);
}

void FlockExchange::PeerSender::SendBlock(uint32_t dest_rank,
                                          const std::string& block,
                                          uint32_t row_count) {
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
    throw std::runtime_error("gRPC ExchangeStream write failed");
  }
}

void FlockExchange::PeerSender::SendRows(const std::vector<Row>& rows) {
  proto::ExchangePacket pkt;
  pkt.set_attempt(attempt_);
  pkt.set_channel(channel_);
  pkt.set_src_rank(src_rank_);
  auto* batch = pkt.mutable_row_batch();
  for (const auto& r : rows) {
    RowToProto(r, batch->add_rows());
  }
  bytes_sent_ += static_cast<uint64_t>(batch->ByteSizeLong());
  if (!writer_->Write(pkt)) {
    throw std::runtime_error("gRPC ExchangeStream row write failed");
  }
}

void FlockExchange::PeerSender::SendDomainFilter(
    const FlockDomainFilter& filter) {
  proto::ExchangePacket pkt;
  pkt.set_attempt(attempt_);
  pkt.set_channel(channel_);
  pkt.set_src_rank(src_rank_);
  filter.ToProto(pkt.mutable_domain_filter());
  bytes_sent_ += static_cast<uint64_t>(pkt.domain_filter().ByteSizeLong());
  if (!writer_->Write(pkt)) {
    throw std::runtime_error("gRPC ExchangeStream filter write failed");
  }
}

uint64_t FlockExchange::PeerSender::Finish(uint64_t total_sent_rows) {
  proto::ExchangePacket end_pkt;
  end_pkt.set_attempt(attempt_);
  end_pkt.set_channel(channel_);
  end_pkt.set_src_rank(src_rank_);
  end_pkt.set_is_end(true);
  end_pkt.set_total_sent_rows(total_sent_rows);
  if (!writer_->Write(end_pkt)) {
    throw std::runtime_error("gRPC ExchangeStream end write failed");
  }
  writer_->WritesDone();
  grpc::Status status = writer_->Finish();
  if (!status.ok() || !ack_.ok()) {
    throw std::runtime_error("gRPC ExchangeStream finish failed: " +
                             status.error_message() + " " + ack_.error());
  }
  return bytes_sent_;
}

ExchangeCounters FlockExchange::GatherBlocks(
    uint64_t attempt, const std::string& channel,
    const std::function<bool(Row&)>& produce_row,
    const std::function<void(Row&&)>& on_row) {
  ExchangeCounters counters;
  if (rank_ == 0) {
    auto box = (world_size_ > 1) ? GetOrCreateBox(attempt, channel) : nullptr;
    // Deliver local rows directly to the consumer with zero encode/decode.
    Row row;
    while (produce_row(row)) {
      counters.mapped_rows++;
      counters.local_rows++;
      counters.received_rows++;
      on_row(std::move(row));
    }

    if (world_size_ > 1) {
      const uint32_t expected_peers = world_size_ - 1;
      for (;;) {
        proto::ExchangePacket pkt;
        {
          std::unique_lock<std::mutex> lk(box->mu);
          box->cv.wait(lk, [&]() {
            return !box->queue.empty() || box->ended_peers >= expected_peers ||
                   box->failed;
          });
          if (box->failed) {
            throw std::runtime_error(box->error);
          }
          if (box->queue.empty()) {
            if (box->ended_peers >= expected_peers) {
              break;
            }
            continue;
          }
          pkt = std::move(box->queue.front());
          box->queue.pop_front();
        }
        if (pkt.has_block_frame()) {
          const auto& frame = pkt.block_frame();
          counters.received_rows += frame.row_count();
          counters.peer_bytes_received += frame.row_block().size();
          RowBlockCursor cursor;
          Check(cursor.Open(frame.row_block()));
          Row decoded;
          while (Take(cursor.Next(decoded))) {
            on_row(std::move(decoded));
          }
        }
      }
      EraseBox(attempt, channel);
    }
    return counters;
  }

  // Non-zero rank: stream encoded RowBlocks to rank 0.
  PeerSender sender(stubs_[0].get(), attempt, channel, rank_);
  std::vector<Row> buf;
  buf.reserve(kMaxBlockRows);
  size_t bytes = 0;
  auto flush_remote = [&]() {
    if (buf.empty()) {
      return;
    }
    std::string block;
    Check(EncodeRowBlock(buf, &block));
    const auto n = static_cast<uint32_t>(buf.size());
    counters.mapped_rows += n;
    counters.cross_rows += n;
    sender.SendBlock(0, block, n);
    buf.clear();
    bytes = 0;
  };
  Row row;
  while (produce_row(row)) {
    bytes += EstimateRowMemoryBytes(row);
    buf.push_back(std::move(row));
    if (bytes >= kMaxBlockBytes || buf.size() >= kMaxBlockRows) {
      flush_remote();
    }
  }
  flush_remote();
  counters.peer_bytes_sent = sender.Finish(counters.cross_rows);
  return counters;
}

ExchangeCounters FlockExchange::ScatterBlocksByKey(
    uint64_t attempt, const std::string& channel, size_t key_col,
    const std::function<bool(Row&)>& produce_row,
    const std::function<void(Row&&)>& on_row) {
  ExchangeCounters counters;
  if (world_size_ == 1) {
    return GatherBlocks(attempt, channel, produce_row, on_row);
  }
  auto box = GetOrCreateBox(attempt, channel);
  std::mutex sink_mu;

  // Receiver thread drains incoming packets concurrently while sender streams
  // so full-mesh scatter can never deadlock on gRPC flow control.
  // Decode remote RowBlocks outside sink_mu to minimize lock contention.
  std::exception_ptr recv_err;
  uint64_t remote_rows = 0;
  uint64_t remote_bytes = 0;
  std::thread receiver([&]() {
    try {
      const uint32_t expected_peers = world_size_ - 1;
      std::vector<Row> decoded;
      decoded.reserve(kMaxBlockRows);
      for (;;) {
        proto::ExchangePacket pkt;
        {
          std::unique_lock<std::mutex> lk(box->mu);
          box->cv.wait(lk, [&]() {
            return !box->queue.empty() || box->ended_peers >= expected_peers ||
                   box->failed;
          });
          if (box->failed) {
            throw std::runtime_error(box->error);
          }
          if (box->queue.empty()) {
            if (box->ended_peers >= expected_peers) {
              break;
            }
            continue;
          }
          pkt = std::move(box->queue.front());
          box->queue.pop_front();
        }
        if (pkt.has_block_frame()) {
          const auto& frame = pkt.block_frame();
          remote_rows += frame.row_count();
          remote_bytes += frame.row_block().size();
          decoded.clear();
          RowBlockCursor cursor;
          Check(cursor.Open(frame.row_block()));
          Row r;
          while (Take(cursor.Next(r))) {
            decoded.push_back(std::move(r));
          }
          std::scoped_lock lk(sink_mu);
          for (auto& dr : decoded) {
            on_row(std::move(dr));
          }
        }
      }
    } catch (...) {
      recv_err = std::current_exception();
    }
  });

  std::vector<std::unique_ptr<PeerSender>> senders(world_size_);
  for (uint32_t i = 0; i < world_size_; ++i) {
    if (i != rank_) {
      senders[i] =
          std::make_unique<PeerSender>(stubs_[i].get(), attempt, channel, rank_);
    }
  }

  struct Buf {
    std::vector<Row> rows;
    size_t bytes{0};
    uint64_t sent_rows{0};
  };
  std::vector<Buf> bufs(world_size_);
  for (auto& b : bufs) {
    b.rows.reserve(kMaxBlockRows);
  }
  auto flush_dest = [&](uint32_t dest) {
    auto& b = bufs[dest];
    if (b.rows.empty()) {
      return;
    }
    const auto n = static_cast<uint32_t>(b.rows.size());
    counters.mapped_rows += n;
    if (dest == rank_) {
      // Bypass EncodeRowBlock / RowBlockCursor on the local path; batch under
      // sink_mu once per kMaxBlockRows to keep lock contention low.
      counters.local_rows += n;
      counters.received_rows += n;
      std::scoped_lock lk(sink_mu);
      for (auto& r : b.rows) {
        on_row(std::move(r));
      }
    } else {
      std::string block;
      Check(EncodeRowBlock(b.rows, &block));
      counters.cross_rows += n;
      b.sent_rows += n;
      senders[dest]->SendBlock(dest, block, n);
    }
    b.rows.clear();
    b.bytes = 0;
  };

  std::exception_ptr send_err;
  try {
    Row row;
    while (produce_row(row)) {
      if (key_col >= row.Count()) {
        throw std::invalid_argument("scatter key column out of range");
      }
      const auto dest =
          static_cast<uint32_t>(GroupOwner(row[key_col], world_size_));
      auto& b = bufs[dest];
      if (dest == rank_) {
        b.rows.push_back(std::move(row));
        if (b.rows.size() >= kMaxBlockRows) {
          flush_dest(dest);
        }
      } else {
        b.bytes += EstimateRowMemoryBytes(row);
        b.rows.push_back(std::move(row));
        if (b.bytes >= kMaxBlockBytes || b.rows.size() >= kMaxBlockRows) {
          flush_dest(dest);
        }
      }
    }
    for (uint32_t d = 0; d < world_size_; ++d) {
      flush_dest(d);
    }
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d != rank_) {
        counters.peer_bytes_sent += senders[d]->Finish(bufs[d].sent_rows);
      }
    }
  } catch (...) {
    send_err = std::current_exception();
  }

  receiver.join();
  EraseBox(attempt, channel);
  if (send_err) {
    std::rethrow_exception(send_err);
  }
  if (recv_err) {
    std::rethrow_exception(recv_err);
  }

  counters.received_rows += remote_rows;
  counters.peer_bytes_received += remote_bytes;
  return counters;
}

ExchangeCounters FlockExchange::BroadcastBlocks(
    uint64_t attempt, const std::string& channel,
    const std::function<bool(Row&)>& produce_row,
    const std::function<void(Row&&)>& on_row) {
  ExchangeCounters counters;
  if (world_size_ == 1) {
    return GatherBlocks(attempt, channel, produce_row, on_row);
  }
  auto box = GetOrCreateBox(attempt, channel);
  std::mutex sink_mu;

  std::exception_ptr recv_err;
  uint64_t remote_rows = 0;
  uint64_t remote_bytes = 0;
  std::thread receiver([&]() {
    try {
      const uint32_t expected_peers = world_size_ - 1;
      std::vector<Row> decoded;
      decoded.reserve(kMaxBlockRows);
      for (;;) {
        proto::ExchangePacket pkt;
        {
          std::unique_lock<std::mutex> lk(box->mu);
          box->cv.wait(lk, [&]() {
            return !box->queue.empty() || box->ended_peers >= expected_peers ||
                   box->failed;
          });
          if (box->failed) {
            throw std::runtime_error(box->error);
          }
          if (box->queue.empty()) {
            if (box->ended_peers >= expected_peers) {
              break;
            }
            continue;
          }
          pkt = std::move(box->queue.front());
          box->queue.pop_front();
        }
        if (pkt.has_block_frame()) {
          const auto& frame = pkt.block_frame();
          remote_rows += frame.row_count();
          remote_bytes += frame.row_block().size();
          decoded.clear();
          RowBlockCursor cursor;
          Check(cursor.Open(frame.row_block()));
          Row r;
          while (Take(cursor.Next(r))) {
            decoded.push_back(std::move(r));
          }
          std::scoped_lock lk(sink_mu);
          for (auto& dr : decoded) {
            on_row(std::move(dr));
          }
        }
      }
    } catch (...) {
      recv_err = std::current_exception();
    }
  });

  std::vector<std::unique_ptr<PeerSender>> senders(world_size_);
  for (uint32_t i = 0; i < world_size_; ++i) {
    if (i != rank_) {
      senders[i] =
          std::make_unique<PeerSender>(stubs_[i].get(), attempt, channel, rank_);
    }
  }

  std::vector<Row> buf;
  buf.reserve(kMaxBlockRows);
  size_t bytes = 0;
  uint64_t sent_per_peer = 0;
  auto flush = [&]() {
    if (buf.empty()) {
      return;
    }
    // Encode once for remote peers, then move local rows directly without
    // decoding back from the encoded RowBlock.
    std::string block;
    Check(EncodeRowBlock(buf, &block));
    const auto n = static_cast<uint64_t>(buf.size());
    counters.mapped_rows += n * world_size_;
    counters.local_rows += n;
    counters.received_rows += n;
    counters.cross_rows += n * (world_size_ - 1);
    sent_per_peer += n;
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d != rank_) {
        senders[d]->SendBlock(d, block, n);
      }
    }
    {
      std::scoped_lock lk(sink_mu);
      for (auto& r : buf) {
        on_row(std::move(r));
      }
    }
    buf.clear();
    bytes = 0;
  };

  std::exception_ptr send_err;
  try {
    Row row;
    while (produce_row(row)) {
      bytes += EstimateRowMemoryBytes(row);
      buf.push_back(std::move(row));
      if (bytes >= kMaxBlockBytes || buf.size() >= kMaxBlockRows) {
        flush();
      }
    }
    flush();
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d != rank_) {
        counters.peer_bytes_sent += senders[d]->Finish(sent_per_peer);
      }
    }
  } catch (...) {
    send_err = std::current_exception();
  }

  receiver.join();
  EraseBox(attempt, channel);
  if (send_err) {
    std::rethrow_exception(send_err);
  }
  if (recv_err) {
    std::rethrow_exception(recv_err);
  }

  counters.received_rows += remote_rows;
  counters.peer_bytes_received += remote_bytes;
  return counters;
}

std::vector<Row> FlockExchange::BroadcastRows(uint64_t attempt,
                                              const std::string& channel,
                                              const std::vector<Row>& local_rows,
                                              ExchangeCounters* counters) {
  std::vector<Row> all = local_rows;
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
  auto box = GetOrCreateBox(attempt, channel);
  std::exception_ptr recv_err;
  std::vector<Row> remote_rows;
  uint64_t remote_bytes = 0;
  std::thread receiver([&]() {
    try {
      const uint32_t expected_peers = world_size_ - 1;
      for (;;) {
        proto::ExchangePacket pkt;
        {
          std::unique_lock<std::mutex> lk(box->mu);
          box->cv.wait(lk, [&]() {
            return !box->queue.empty() || box->ended_peers >= expected_peers ||
                   box->failed;
          });
          if (box->failed) {
            throw std::runtime_error(box->error);
          }
          if (box->queue.empty()) {
            if (box->ended_peers >= expected_peers) {
              break;
            }
            continue;
          }
          pkt = std::move(box->queue.front());
          box->queue.pop_front();
        }
        if (pkt.has_row_batch()) {
          remote_bytes += static_cast<uint64_t>(pkt.row_batch().ByteSizeLong());
          for (const auto& r : pkt.row_batch().rows()) {
            remote_rows.push_back(ProtoToRow(r));
          }
        }
      }
    } catch (...) {
      recv_err = std::current_exception();
    }
  });

  std::exception_ptr send_err;
  uint64_t sent_bytes = 0;
  try {
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d == rank_) {
        continue;
      }
      PeerSender sender(stubs_[d].get(), attempt, channel, rank_);
      if (!local_rows.empty()) {
        sender.SendRows(local_rows);
      }
      sent_bytes += sender.Finish(n);
    }
  } catch (...) {
    send_err = std::current_exception();
  }

  receiver.join();
  EraseBox(attempt, channel);
  if (send_err) {
    std::rethrow_exception(send_err);
  }
  if (recv_err) {
    std::rethrow_exception(recv_err);
  }

  if (counters != nullptr) {
    counters->received_rows += remote_rows.size();
    counters->peer_bytes_sent += sent_bytes;
    counters->peer_bytes_received += remote_bytes;
  }
  for (auto& r : remote_rows) {
    all.push_back(std::move(r));
  }
  return all;
}

std::vector<Row> FlockExchange::GatherRows(uint64_t attempt,
                                           const std::string& channel,
                                           const std::vector<Row>& local_rows,
                                           ExchangeCounters* counters) {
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
    const uint32_t expected_peers = world_size_ - 1;
    uint64_t remote_bytes = 0;
    for (;;) {
      proto::ExchangePacket pkt;
      {
        std::unique_lock<std::mutex> lk(box->mu);
        box->cv.wait(lk, [&]() {
          return !box->queue.empty() || box->ended_peers >= expected_peers ||
                 box->failed;
        });
        if (box->failed) {
          throw std::runtime_error(box->error);
        }
        if (box->queue.empty()) {
          if (box->ended_peers >= expected_peers) {
            break;
          }
          continue;
        }
        pkt = std::move(box->queue.front());
        box->queue.pop_front();
      }
      if (pkt.has_row_batch()) {
        remote_bytes += static_cast<uint64_t>(pkt.row_batch().ByteSizeLong());
        for (const auto& r : pkt.row_batch().rows()) {
          all.push_back(ProtoToRow(r));
        }
      }
    }
    EraseBox(attempt, channel);
    if (counters != nullptr) {
      counters->received_rows += (all.size() - n);
      counters->peer_bytes_received += remote_bytes;
    }
    return all;
  }

  PeerSender sender(stubs_[0].get(), attempt, channel, rank_);
  if (!local_rows.empty()) {
    sender.SendRows(local_rows);
  }
  uint64_t sent_bytes = sender.Finish(n);
  if (counters != nullptr) {
    counters->mapped_rows += n;
    counters->cross_rows += n;
    counters->peer_bytes_sent += sent_bytes;
  }
  return {};
}

FlockDomainFilter FlockExchange::BroadcastDomainFilter(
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
  auto box = GetOrCreateBox(attempt, channel);
  std::exception_ptr recv_err;
  uint64_t remote_bytes = 0;
  std::vector<proto::DomainFilter> received_filters;
  std::thread receiver([&]() {
    try {
      const uint32_t expected_peers = world_size_ - 1;
      for (;;) {
        proto::ExchangePacket pkt;
        {
          std::unique_lock<std::mutex> lk(box->mu);
          box->cv.wait(lk, [&]() {
            return !box->queue.empty() || box->ended_peers >= expected_peers ||
                   box->failed;
          });
          if (box->failed) {
            throw std::runtime_error(box->error);
          }
          if (box->queue.empty()) {
            if (box->ended_peers >= expected_peers) {
              break;
            }
            continue;
          }
          pkt = std::move(box->queue.front());
          box->queue.pop_front();
        }
        if (pkt.has_domain_filter()) {
          remote_bytes +=
              static_cast<uint64_t>(pkt.domain_filter().ByteSizeLong());
          received_filters.push_back(std::move(*pkt.mutable_domain_filter()));
        }
      }
    } catch (...) {
      recv_err = std::current_exception();
    }
  });

  std::exception_ptr send_err;
  uint64_t sent_bytes = 0;
  try {
    for (uint32_t d = 0; d < world_size_; ++d) {
      if (d == rank_) {
        continue;
      }
      PeerSender sender(stubs_[d].get(), attempt, channel, rank_);
      sender.SendDomainFilter(local_filter);
      sent_bytes += sender.Finish(1);
    }
  } catch (...) {
    send_err = std::current_exception();
  }

  receiver.join();
  EraseBox(attempt, channel);
  if (send_err) {
    std::rethrow_exception(send_err);
  }
  if (recv_err) {
    std::rethrow_exception(recv_err);
  }

  for (const auto& f : received_filters) {
    combined.MergeFromProto(f);
  }
  if (counters != nullptr) {
    counters->received_rows += received_filters.size();
    counters->peer_bytes_sent += sent_bytes;
    counters->peer_bytes_received += remote_bytes;
  }
  return combined;
}

}  // namespace tinylamb::flock
