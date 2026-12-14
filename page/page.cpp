/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
