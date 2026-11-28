import TinylambOpt.ResearchProofs.SharedPairs.Pair_dd4b5dea2b
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option linter.unusedSimpArgs false
set_option linter.deprecated false


/-!
# CollationOrderedUrlMinimumCode

An order-preserving dictionary decodes the minimum accepted code to the
minimum matching URL, including empty groups. This allows min on encoded keys
to be answered by decoding the min key only.
-/

namespace TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_CollationOrderedUrlMinimumCode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dd4b5dea2b.V1 (foldl_min_mono)

open TinylambOpt.ResearchGoals.QueryRewrites


theorem sound : TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates.CollationOrderedUrlMinimumCode.Goal := by
  intro ids url hmono
  cases ids with
  | nil => simp
  | cons a as =>
      simp only [List.min?, List.map_cons, Option.map_some]
      congr 1
      exact foldl_min_mono url hmono a as


end TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_CollationOrderedUrlMinimumCode
