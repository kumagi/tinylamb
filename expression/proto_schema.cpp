/**
 * Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
 */
#include "expression/proto_schema.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/log_message.hpp"
#include "common/string_util.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

using SV = std::string_view;

template <typename Fn>
void ForEachCsv(SV spec, Fn&& fn) {
  while (!spec.empty()) {
    const size_t c = spec.find(',');
    fn(spec.substr(0, c));
    spec = c == SV::npos ? SV{} : spec.substr(c + 1);
  }
}

// Member lists mirror googlesql/testdata/test_schema.proto and
// test_proto3.proto of the pinned GoogleSQL distribution.
std::vector<EnumSchema> BuildEnums() {
  const auto make = [](const char* name, SV spec, bool closed) {
    std::vector<std::pair<std::string, int64_t>> ms;
    ForEachCsv(spec, [&](SV tok) {
      const size_t eq = tok.find('=');
      ms.emplace_back(std::string(tok.substr(0, eq)),
                      std::stoll(std::string(tok.substr(eq + 1))));
    });
    return EnumSchema{.short_name = std::string(name),
                      .members = std::move(ms),
                      .closed = closed};
  };
  std::vector<EnumSchema> enums = {
      make("TestEnum",
           "TESTENUM0=0,TESTENUM1=1,TESTENUM2=2,TESTENUM2147483647=2147483647,"
           "TESTENUMNEGATIVE=-1",
           true),
      make("AnotherTestEnum",
           "ANOTHERTESTENUM0=0,ANOTHERTESTENUM1=1,ANOTHERTESTENUM2=2", true),
      make("TestEnumWithAlias",
           "FIRSTENUM=0,FIRSTENUM_WITHALIAS=0,SECOND_ENUM=1,"
           "FIRSTENUM_WITHSECONDALIAS=0",
           true),
      make("TestEnumWithAnnotations",
           "TESTENUM_NO_ANNOTATION=1,TESTENUM_STRING_ANNOTATED=2,"
           "TESTENUM_INT64_ANNOTATED=3,TESTENUM_MULTIPLE_ANNOTATION=4,"
           "ANOTHERTESTENUM_DATE_ANNOTATED=5,ANOTHERTESTENUM_MESSAGE_ANNOTATED="
           "6",
           true),
      make("TestProto3Enum",
           "ENUM0=0,ENUM1=1,ENUM2=2,ENUM2147483647=2147483647", false),
  };
  // OrdinalForEnumMemberName scans all enums without type context.
  std::map<std::string_view, std::string_view> owner;
  for (const EnumSchema& s : enums) {
    for (const auto& [m, ord] : s.members) {
      (void)ord;
      CHECK_MSG(owner.emplace(m, s.short_name).second,
                "duplicate enum member name across proto schema enums");
    }
  }
  return enums;
}
const EnumSchema* FindEnum(SV short_name) {
  for (const EnumSchema& s : Enums()) {
    if (IdentifierEquals(s.short_name, short_name)) {
      return &s;
    }
  }
  return nullptr;
}
using MessageMap = std::map<std::string, std::vector<ProtoFieldSchema>>;

MessageMap BuildMessages() {
  MessageMap msgs;
  const auto put = [&](SV msg_name, SV spec) {
    auto& vec = msgs["googlesql_test." + std::string(msg_name)];
    ForEachCsv(spec, [&](SV tok) {
      const size_t colon = tok.find(':');
      SV ty = tok.substr(colon + 1);
      bool req = false, rep = false, msg = false, is_en = false;
      while (!ty.empty() && SV("!*@#").find(ty.back()) != SV::npos) {
        const char ch = ty.back();
        ty.remove_suffix(1);
        req |= (ch == '!');
        rep |= (ch == '*');
        msg |= (ch == '@');
        is_en |= (ch == '#');
      }
      vec.push_back({std::string(tok.substr(0, colon)), std::string(ty), req,
                     rep, msg, is_en});
    });
    return &vec;
  };
  auto* ks = put(
      "KitchenSinkPB",
      "int64_key_1:int64!,int64_key_2:int64!,int32_val:int32,uint32_val:uint32,"
      "int64_val:int64,uint64_val:uint64,string_val:string,float_val:float,"
      "double_val:double,bytes_val:bytes,bool_val:bool,nested_value:Nested@,"
      "nested_repeated_value:Nested@*,test_enum:TestEnum#,"
      "repeated_test_enum:TestEnum#*,optional_group:OptionalGroup@,"
      "optional_group_field:OptionalGroup@,repeated_enum_packed:TestEnum#*,"
      "timestamp_millis:int64,date:int32,date64:int64,where:int64");
  for (std::string_view ty :
       {"int32", "uint32", "int64", "uint64", "string", "double", "bool"}) {
    ks->push_back({"repeated_" + std::string(ty) + "_val", std::string(ty),
                   false, true, false, false});
  }
  for (std::string_view ty : {"int32", "int64", "double", "bool"}) {
    ks->push_back({"repeated_" + std::string(ty) + "_packed", std::string(ty),
                   false, true, false, false});
  }
  auto* nested = put("KitchenSinkPB.Nested",
                     "nested_int64:int64,nested_repeated_int64:int64*,"
                     "nested_repeated_int32:int32*,value:int32*,"
                     "timestamp_millis:int64,date:int32");
  msgs["googlesql_test.KitchenSinkPB.NestedDates"] = *nested;
  put("KitchenSinkPB.NestedWithRequiredNumericFields",
      "nested_int64:int64,nested_required_int32_val:int32!");
  put("KitchenSinkPB.OptionalGroup",
      "int64_val:int64!,string_val:string,"
      "OptionalGroupNested:OptionalGroup.OptionalGroupNested@*");
  put("KitchenSinkPB.OptionalGroup.OptionalGroupNested", "int64_val:int64!");
  put("KitchenSinkPB.NestedRepeatedGroup",
      "id:int64!,idstr:string,"
      "NestedRepeatedGroupNested:NestedRepeatedGroup.NestedRepeatedGroupNested@"
      "*");
  put("KitchenSinkPB.NestedRepeatedGroup.NestedRepeatedGroupNested",
      "id:int64!");
  put("KitchenSinkEnumPB",
      "required_test_enum:TestEnum#!,test_enum:TestEnum#,"
      "repeated_test_enum:TestEnum#*,repeated_enum_packed:TestEnum#*");
  auto* p3 =
      put("Proto3KitchenSink",
          "test_enum:TestProto3Enum#,repeated_test_enum:TestProto3Enum#*,"
          "empty_message:EmptyMessage@,test_struct:Proto3AnnotatedStruct@,"
          "small_message_no_use_defaults:Proto3SmallMessageWithNoUseDefaults@");
  for (SV ty :
       {"int32", "uint32", "int64", "uint64", "float", "double", "string",
        "bytes", "bool", "fixed32:uint32", "fixed64:uint64", "sfixed32:int32",
        "sfixed64:int64", "sint32:int32", "sint64:int64"}) {
    const size_t c = ty.find(':');
    const SV k = c == SV::npos ? ty : ty.substr(0, c);
    const std::string v(c == SV::npos ? ty : ty.substr(c + 1));
    p3->push_back({std::string(k) + "_val", v, false, false, false, false});
    p3->push_back(
        {"repeated_" + std::string(k) + "_val", v, false, true, false, false});
  }
  put("TestExtraPB", "int32_val1:int32,int32_val2:int32,str_value:string*");
  put("EmptyMessage", "");
  put("NullableInt", "value:int64");
  put("NullableDate", "value:date");
  put("PackedRepeatablePB", "repeated_bool_packed:bool*");
  return msgs;
}
const MessageMap& Messages() {
  static const MessageMap msgs = BuildMessages();
  return msgs;
}
std::vector<std::pair<std::string_view, int>> BuildComplianceEnumRankEntries() {
  std::vector<std::pair<std::string_view, int64_t>> ordered;
  if (const EnumSchema* s = FindEnum("TestEnum"); s != nullptr) {
    ordered.assign(s->members.begin(), s->members.end());
  }
  std::ranges::sort(ordered, {}, &std::pair<std::string_view, int64_t>::second);
  std::vector<std::pair<std::string_view, int>> ranked;
  ranked.reserve(ordered.size());
  for (size_t i = 0; i < ordered.size(); ++i) {
    ranked.emplace_back(ordered[i].first, static_cast<int>(i));
  }
  return ranked;
}

}  // namespace

const std::vector<EnumSchema>& Enums() {
  static const std::vector<EnumSchema> enums = BuildEnums();
  return enums;
}
const std::vector<ProtoFieldSchema>* FindProtoMessageFields(
    const std::string& full_name) {
  const MessageMap& m = Messages();
  if (auto it = m.find(full_name); it != m.end()) {
    return &it->second;
  }
  for (const auto& [name, fields] : m) {
    if (IdentifierEquals(name, full_name)) {
      return &fields;
    }
  }
  return nullptr;
}
std::optional<std::string> EnumMemberForValue(SV enum_short_name,
                                              int64_t value) {
  if (const EnumSchema* s = FindEnum(enum_short_name)) {
    for (const auto& [name, ordinal] : s->members) {
      if (ordinal == value) {
        return name;
      }
    }
  }
  return std::nullopt;
}
bool EnumValueForMember(SV enum_short_name, SV name, int64_t* ordinal) {
  if (const EnumSchema* s = FindEnum(enum_short_name)) {
    // Enum member names are case sensitive; only the enum type matches CI.
    for (const auto& [member, ord] : s->members) {
      if (member == name) {
        if (ordinal != nullptr) {
          *ordinal = ord;
        }
        return true;
      }
    }
  }
  return false;
}
std::optional<int64_t> OrdinalForEnumMemberName(SV name) {
  for (const EnumSchema& s : Enums()) {
    for (const auto& [member, ord] : s.members) {
      if (member == name) {
        return ord;
      }
    }
  }
  return std::nullopt;
}
bool IsKnownEnum(SV enum_short_name) {
  return FindEnum(enum_short_name) != nullptr;
}
bool EnumIsOpen(SV enum_short_name) {
  const EnumSchema* s = FindEnum(enum_short_name);
  return s != nullptr && !s->closed;
}
SV ShortTypeName(SV full_name) {
  const size_t dot = full_name.rfind('.');
  return dot == SV::npos ? full_name : full_name.substr(dot + 1);
}

std::optional<ProtoFieldSchema> FindUniqueProtoField(
    std::string_view field_name) {
  std::optional<ProtoFieldSchema> found;
  for (const auto& [msg_name, fields] : Messages()) {
    (void)msg_name;
    for (const ProtoFieldSchema& f : fields) {
      if (f.name != field_name) {
        continue;
      }
      if (!found.has_value()) {
        found = f;
      } else if (found->repeated != f.repeated ||
                 found->type_name != f.type_name ||
                 found->is_message != f.is_message ||
                 found->is_enum != f.is_enum) {
        return std::nullopt;
      }
    }
  }
  return found;
}
void RegisterComplianceEnumOrdering() {
  RegisterComplianceEnumRanks(BuildComplianceEnumRankEntries());
}
ScopedComplianceEnumOrdering::ScopedComplianceEnumOrdering()
    : scope_(std::make_unique<ScopedComplianceEnumRanks>(
          BuildComplianceEnumRankEntries())) {}

ScopedComplianceEnumOrdering::~ScopedComplianceEnumOrdering() = default;

}  // namespace tinylamb
