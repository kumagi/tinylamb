// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <array>
#include <charconv>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "cloud/flock/flock_grpc_includes.hpp"
#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"

namespace tinylamb::flock {

struct FlockTlsOptions {
  std::string ca_cert_path, cert_path, key_path;
  std::string ca_cert_pem, cert_pem, key_pem, server_name_override;
  bool require_client_auth{false}, allow_insecure{false};
};

namespace detail {
[[nodiscard]] inline bool IsDigits(std::string_view s) noexcept {
  return !s.empty() &&
         s.find_first_not_of("0123456789") == std::string_view::npos;
}
[[nodiscard]] inline std::string_view ExtractHost(
    std::string_view ep) noexcept {
  if (ep.starts_with("ipv4:") || ep.starts_with("ipv6:")) {
    ep.remove_prefix(5);
  }
  if (ep.empty()) {
    return {};
  }
  if (ep.front() == '[') {
    const size_t c = ep.find(']');
    if (c == std::string_view::npos) {
      return {};
    }
    const auto r = ep.substr(c + 1);
    return (r.empty() || (r.front() == ':' && IsDigits(r.substr(1))))
               ? ep.substr(1, c - 1)
               : std::string_view{};
  }
  const size_t f = ep.find(':'), l = ep.rfind(':');
  return (f == std::string_view::npos || f != l) ? ep
         : IsDigits(ep.substr(l + 1))            ? ep.substr(0, f)
                                                 : std::string_view{};
}

[[nodiscard]] inline bool IsLoopbackDottedQuad(std::string_view h) noexcept {
  if (!h.starts_with("127.")) {
    return false;
  }
  const char *p = h.data() + 4, *end = h.data() + h.size();
  for (int oct = 0; oct < 3; ++oct) {
    uint8_t v = 0;
    auto [nxt, ec] = std::from_chars(p, end, v);
    if (ec != std::errc{} || nxt == p ||
        (oct < 2 ? (nxt >= end || *nxt != '.') : nxt != end)) {
      return false;
    }
    p = nxt + 1;
  }
  return true;
}

using Pems = std::array<std::string, 3>;

inline StatusOr<Pems> ResolveTlsPems(const FlockTlsOptions& t) {
  std::array<std::string, 3> out{t.ca_cert_pem, t.cert_pem, t.key_pem};
  const std::array<const std::string*, 3> paths{&t.ca_cert_path, &t.cert_path,
                                                &t.key_path};
  for (int i = 0; i < 3; ++i) {
    if (out[i].empty() && !paths[i]->empty()) {
      std::ifstream in(*paths[i], std::ios::in | std::ios::binary);
      if (!in.is_open()) {
        return StatusError(StatusCode::kIOError, "open PEM: " + *paths[i]);
      }
      out[i].assign((std::istreambuf_iterator<char>(in)), {});
      if ((!in && !in.eof()) || out[i].empty()) {
        return StatusError((!in && !in.eof()) ? StatusCode::kIOError
                                              : StatusCode::kInvalidArgument,
                           "bad PEM: " + *paths[i]);
      }
    }
  }
  if (out[1].empty() != out[2].empty()) {
    return StatusError(StatusCode::kInvalidArgument, "TLS needs cert+key");
  }
  return out;
}
}  // namespace detail

[[nodiscard]] inline bool IsLoopbackEndpoint(std::string_view ep) noexcept {
  const auto h = detail::ExtractHost(ep);
  return !h.empty() &&
         (AsciiToLower(h) == "localhost" || detail::IsLoopbackDottedQuad(h) ||
          h == "::1" || h == "0:0:0:0:0:0:0:1");
}

inline bool ParseFlockTlsFlag(std::string_view arg, int& i, int argc,
                              char** argv, FlockTlsOptions& tls) {
  using M = std::string FlockTlsOptions::*;
  constexpr std::array<std::pair<const char*, M>, 4> kFlags{
      {{"--tls-ca", &FlockTlsOptions::ca_cert_path},
       {"--tls-cert", &FlockTlsOptions::cert_path},
       {"--tls-key", &FlockTlsOptions::key_path},
       {"--tls-server-name", &FlockTlsOptions::server_name_override}}};
  for (const auto& [f, ptr] : kFlags) {
    if (arg == f) {
      return i + 1 < argc ? (tls.*ptr = argv[++i], true) : false;
    }
  }
  return arg == "--tls-require-client-auth" ? (tls.require_client_auth = true)
         : arg == "--allow-insecure"        ? (tls.allow_insecure = true)
                                            : false;
}

inline StatusOr<std::shared_ptr<grpc::ServerCredentials>>
BuildFlockServerCredentials(const std::string& addr,
                            const FlockTlsOptions& tls) {
  ASSIGN_OR_RETURN(detail::Pems, p, detail::ResolveTlsPems(tls));
  if ((tls.require_client_auth && p[0].empty()) ||
      ((tls.require_client_auth || !p[0].empty()) && p[1].empty())) {
    return StatusError(StatusCode::kInvalidArgument, "bad server TLS/mTLS");
  }
  if (!p[1].empty()) {
    grpc::SslServerCredentialsOptions o(
        tls.require_client_auth
            ? GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY
            : GRPC_SSL_DONT_REQUEST_CLIENT_CERTIFICATE);
    o.pem_root_certs = std::move(p[0]);
    o.pem_key_cert_pairs.push_back({std::move(p[2]), std::move(p[1])});
    auto c = grpc::SslServerCredentials(o);
    return c ? StatusOr<std::shared_ptr<grpc::ServerCredentials>>(std::move(c))
             : StatusError(StatusCode::kInvalidArgument, "bad server TLS");
  }
  return (IsLoopbackEndpoint(addr) || tls.allow_insecure)
             ? StatusOr<std::shared_ptr<grpc::ServerCredentials>>(
                   grpc::InsecureServerCredentials())
             : StatusError(StatusCode::kInvalidArgument,
                           "insecure server: " + addr);
}

inline StatusOr<std::shared_ptr<grpc::ChannelCredentials>>
BuildFlockChannelCredentials(const std::string& ep, const FlockTlsOptions& tls,
                             grpc::ChannelArguments* args = nullptr) {
  ASSIGN_OR_RETURN(detail::Pems, p, detail::ResolveTlsPems(tls));
  if (tls.require_client_auth && (p[1].empty() || p[0].empty())) {
    return StatusError(StatusCode::kInvalidArgument, "bad client mTLS");
  }
  if (!p[0].empty() || !p[1].empty() || tls.require_client_auth ||
      !tls.server_name_override.empty()) {
    if (args != nullptr && !tls.server_name_override.empty()) {
      args->SetSslTargetNameOverride(tls.server_name_override);
    }
    auto c = grpc::SslCredentials(
        grpc::SslCredentialsOptions{.pem_root_certs = std::move(p[0]),
                                    .pem_private_key = std::move(p[2]),
                                    .pem_cert_chain = std::move(p[1])});
    return c ? StatusOr<std::shared_ptr<grpc::ChannelCredentials>>(std::move(c))
             : StatusError(StatusCode::kInvalidArgument, "bad client TLS");
  }
  return (IsLoopbackEndpoint(ep) || tls.allow_insecure)
             ? StatusOr<std::shared_ptr<grpc::ChannelCredentials>>(
                   grpc::InsecureChannelCredentials())
             : StatusError(StatusCode::kInvalidArgument,
                           "insecure client: " + ep);
}

}  // namespace tinylamb::flock
