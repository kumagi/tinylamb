/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "page/page.hpp"

#include <ostream>

namespace tinylamb {

void Page::Dump(std::ostream& o, int indent) const {
  const PageType t = Type();
  o << "[PageID: " << page_id_ << " Type: " << t << " PageLSN: " << page_lsn_
    << " RecLSN: " << recovery_lsn_ << "] ";
  if (t == PageType::kRowPage) {
    body.row_page.Dump(o, indent);
  }
}

}  // namespace tinylamb
