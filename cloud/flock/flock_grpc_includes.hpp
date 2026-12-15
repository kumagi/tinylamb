// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

// Single entry point for gRPC / Protobuf headers in cloud/flock.
//
// common/log_message.hpp defines FATAL, ERROR, INFO, ... as object-like
// macros. Protobuf 3.21 (Ubuntu's libprotobuf) expands GOOGLE_CHECK(...) into
// GOOGLE_LOG(FATAL) inside inline functions of descriptor.pb.h, so when that
// header is parsed after log_message.hpp the level becomes
// `LOGLEVEL_LogLevel::kFatal` and the build fails. Newer Protobuf (absl
// logging) is unaffected. Hide the tinylamb macros while the third-party
// headers are parsed and restore them afterwards; include guards keep the
// headers from being parsed again later.

#pragma push_macro("FATAL")
#pragma push_macro("ERROR")
#pragma push_macro("ALERT")
#pragma push_macro("WARN")
#pragma push_macro("NOTICE")
#pragma push_macro("INFO")
#pragma push_macro("USER")
#pragma push_macro("DEBUG")
#pragma push_macro("TRACE")
#undef FATAL
#undef ERROR
#undef ALERT
#undef WARN
#undef NOTICE
#undef INFO
#undef USER
#undef DEBUG
#undef TRACE

#include <grpcpp/grpcpp.h>

#include "cloud/flock/proto/flock.grpc.pb.h"
#include "cloud/flock/proto/flock.pb.h"

#pragma pop_macro("TRACE")
#pragma pop_macro("DEBUG")
#pragma pop_macro("USER")
#pragma pop_macro("INFO")
#pragma pop_macro("NOTICE")
#pragma pop_macro("WARN")
#pragma pop_macro("ALERT")
#pragma pop_macro("ERROR")
#pragma pop_macro("FATAL")
