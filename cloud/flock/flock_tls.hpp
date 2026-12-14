// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <grpcpp/grpcpp.h>

#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "common/constants.hpp"
#include "common/status_or.hpp"

namespace tinylamb::flock {

// TLS / mTLS configuration shared across FlockNodeServer, FlockExchange, and
// FlockCoordinator. Default options remain empty so existing in-process
// loopback tests work without certificates while non-loopback traffic fails
// closed unless TLS material or allow_insecure=true is explicitly provided.
struct FlockTlsOptions {
  // PEM file paths (loaded when the corresponding *_pem field is empty).
  std::string ca_cert_path;
  std::string cert_path;
  std::string key_path;
  // Optional inline PEM payloads (takes precedence over file paths).
  std::string ca_cert_pem;
  std::string cert_pem;
  std::string key_pem;
  // Optional TLS hostname/SNI override for client certificate validation.
  std::string server_name_override;
  // Server-side mTLS: require and verify peer/client certificates against CA.
  bool require_client_auth{false};
  // Explicit opt-in permitting plaintext traffic on non-loopback endpoints.
  bool allow_insecure{false};

  [[nodiscard]] bool HasAnyTlsMaterial() const noexcept {
    return !ca_cert_path.empty() || !cert_path.empty() || !key_path.empty() ||
           !ca_cert_pem.empty() || !cert_pem.empty() || !key_pem.empty() ||
           require_client_auth || !server_name_override.empty();
  }
};

namespace detail {

[[nodiscard]] inline std::string_view StripSchemePrefix(
    std::string_view endpoint) noexcept {
  if (endpoint.starts_with("ipv4:")) {
    endpoint.remove_prefix(5);
  } else if (endpoint.starts_with("ipv6:")) {
    endpoint.remove_prefix(5);
  }
  return endpoint;
}

[[nodiscard]] inline bool IsDigits(std::string_view text) noexcept {
  if (text.empty()) {
    return false;
  }
  for (char ch : text) {
    if (ch < '0' || ch > '9') {
      return false;
    }
  }
  return true;
}

[[nodiscard]] inline std::string_view ExtractHost(
    std::string_view endpoint) noexcept {
  endpoint = StripSchemePrefix(endpoint);
  if (endpoint.empty()) {
    return {};
  }
  if (endpoint.front() == '[') {
    const size_t close = endpoint.find(']');
    if (close == std::string_view::npos) {
      return {};
    }
    const std::string_view rest = endpoint.substr(close + 1);
    if (!rest.empty() && (rest.front() != ':' || !IsDigits(rest.substr(1)))) {
      return {};
    }
    return endpoint.substr(1, close - 1);
  }
  const size_t first_colon = endpoint.find(':');
  if (first_colon == std::string_view::npos) {
    return endpoint;
  }
  const size_t last_colon = endpoint.rfind(':');
  if (first_colon == last_colon) {
    if (!IsDigits(endpoint.substr(last_colon + 1))) {
      return {};
    }
    return endpoint.substr(0, first_colon);
  }
  // Unbracketed IPv6 literal such as "::1".
  return endpoint;
}

[[nodiscard]] inline bool IsAsciiLocalhost(std::string_view host) noexcept {
  constexpr std::string_view kLocalhost = "localhost";
  if (host.size() != kLocalhost.size()) {
    return false;
  }
  for (size_t i = 0; i < host.size(); ++i) {
    const char ch = (host[i] >= 'A' && host[i] <= 'Z')
                        ? static_cast<char>(host[i] - 'A' + 'a')
                        : host[i];
    if (ch != kLocalhost[i]) {
      return false;
    }
  }
  return true;
}

[[nodiscard]] inline bool IsLoopbackDottedQuad(std::string_view host) noexcept {
  if (!host.starts_with("127.")) {
    return false;
  }
  size_t pos = 4;
  for (int octet = 0; octet < 3; ++octet) {
    const size_t begin = pos;
    int value = 0;
    while (pos < host.size() && host[pos] >= '0' && host[pos] <= '9') {
      value = (value * 10) + (host[pos] - '0');
      if (value > 255) {
        return false;
      }
      ++pos;
    }
    if (begin == pos || value > 255) {
      return false;
    }
    if (octet == 2) {
      return pos == host.size();
    }
    if (pos == host.size() || host[pos] != '.') {
      return false;
    }
    ++pos;
  }
  return false;
}

inline StatusOr<std::string> ReadPemFile(const std::string& path) {
  std::ifstream in(path, std::ios::in | std::ios::binary);
  if (!in.is_open()) {
    return StatusError(StatusCode::kIOError,
                       "failed to open TLS PEM file: " + path);
  }
  std::string contents((std::istreambuf_iterator<char>(in)),
                       std::istreambuf_iterator<char>());
  if (!in && !in.eof()) {
    return StatusError(StatusCode::kIOError,
                       "failed to read TLS PEM file: " + path);
  }
  if (contents.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLS PEM file is empty: " + path);
  }
  return contents;
}

inline StatusOr<std::string> ResolvePem(const std::string& inline_pem,
                                        const std::string& path) {
  if (!inline_pem.empty()) {
    return inline_pem;
  }
  if (!path.empty()) {
    return ReadPemFile(path);
  }
  return std::string{};
}

}  // namespace detail

// True only for explicit loopback literals (127.0.0.0/8 dotted quad, "::1" /
// "0:0:0:0:0:0:0:1", or "localhost"), matching server/postgres_server.cpp.
[[nodiscard]] inline bool IsLoopbackEndpoint(
    std::string_view endpoint) noexcept {
  const std::string_view host = detail::ExtractHost(endpoint);
  if (host.empty()) {
    return false;
  }
  return detail::IsAsciiLocalhost(host) || detail::IsLoopbackDottedQuad(host) ||
         host == "::1" || host == "0:0:0:0:0:0:0:1";
}

inline StatusOr<std::shared_ptr<grpc::ServerCredentials>>
BuildFlockServerCredentials(const std::string& listen_addr,
                            const FlockTlsOptions& tls) {
  ASSIGN_OR_RETURN(std::string, ca_pem,
                   detail::ResolvePem(tls.ca_cert_pem, tls.ca_cert_path));
  ASSIGN_OR_RETURN(std::string, cert_pem,
                   detail::ResolvePem(tls.cert_pem, tls.cert_path));
  ASSIGN_OR_RETURN(std::string, key_pem,
                   detail::ResolvePem(tls.key_pem, tls.key_path));

  const bool has_cert = !cert_pem.empty();
  const bool has_key = !key_pem.empty();
  if (has_cert != has_key) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Flock server TLS requires both cert and key");
  }
  if (tls.require_client_auth && ca_pem.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Flock server mTLS requires CA certificate when client "
                       "auth is enabled");
  }
  if ((tls.require_client_auth || !ca_pem.empty()) && !has_cert) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Flock server TLS/CA requires both server certificate and private key");
  }

  if (has_cert) {
    grpc::SslServerCredentialsOptions opts(
        tls.require_client_auth
            ? GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY
            : GRPC_SSL_DONT_REQUEST_CLIENT_CERTIFICATE);
    opts.pem_root_certs = std::move(ca_pem);
    grpc::SslServerCredentialsOptions::PemKeyCertPair pair;
    pair.private_key = std::move(key_pem);
    pair.cert_chain = std::move(cert_pem);
    opts.pem_key_cert_pairs.push_back(std::move(pair));
    auto creds = grpc::SslServerCredentials(opts);
    if (!creds) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid Flock server TLS credentials");
    }
    return creds;
  }

  if (IsLoopbackEndpoint(listen_addr) || tls.allow_insecure) {
    return grpc::InsecureServerCredentials();
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "refusing insecure Flock server listener on non-loopback "
                     "address without TLS certificates or allow_insecure: " +
                         listen_addr);
}

inline StatusOr<std::shared_ptr<grpc::ChannelCredentials>>
BuildFlockChannelCredentials(const std::string& endpoint,
                             const FlockTlsOptions& tls,
                             grpc::ChannelArguments* args = nullptr) {
  ASSIGN_OR_RETURN(std::string, ca_pem,
                   detail::ResolvePem(tls.ca_cert_pem, tls.ca_cert_path));
  ASSIGN_OR_RETURN(std::string, cert_pem,
                   detail::ResolvePem(tls.cert_pem, tls.cert_path));
  ASSIGN_OR_RETURN(std::string, key_pem,
                   detail::ResolvePem(tls.key_pem, tls.key_path));

  const bool has_cert = !cert_pem.empty();
  const bool has_key = !key_pem.empty();
  if (has_cert != has_key) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Flock client TLS requires both cert and key");
  }
  if (tls.require_client_auth && (!has_cert || ca_pem.empty())) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Flock mTLS client requires CA certificate, client cert, and key");
  }

  const bool use_tls = !ca_pem.empty() || has_cert || tls.require_client_auth ||
                       !tls.server_name_override.empty();
  if (use_tls) {
    grpc::SslCredentialsOptions opts;
    opts.pem_root_certs = std::move(ca_pem);
    opts.pem_private_key = std::move(key_pem);
    opts.pem_cert_chain = std::move(cert_pem);
    if (args != nullptr && !tls.server_name_override.empty()) {
      args->SetSslTargetNameOverride(tls.server_name_override);
    }
    auto creds = grpc::SslCredentials(opts);
    if (!creds) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid Flock client TLS credentials");
    }
    return creds;
  }

  if (IsLoopbackEndpoint(endpoint) || tls.allow_insecure) {
    return grpc::InsecureChannelCredentials();
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "refusing insecure Flock client connection to "
                     "non-loopback endpoint without TLS config or "
                     "allow_insecure: " +
                         endpoint);
}

}  // namespace tinylamb::flock
