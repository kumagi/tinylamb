import Std
import TinylambOpt.ProposedGoals.QualifyPushdown
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0169b4dd68
import TinylambOpt.ResearchProofs.SharedPairs.Sig_035cd8be5e

/-!
Proved

- `Goal` — `∀ (w : Row → Bool) (q : Int → Bool) (rows : List Row), PartitionOnly w →
  whereFilter w (qualify q rows) = qualify q (whereFilter w rows)`

The reference model is defined in `TinylambOpt.ProposedGoals.QualifyPushdown`.
-/

open TinylambOpt.ProposedGoals.QualifyPushdown

namespace TinylambOpt.ProposedProofs.QualifyPushdown
open TinylambOpt.ResearchProofs.SharedPairs.Sig_035cd8be5e.V1 (partSum_filter_of_w)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0169b4dd68.V1 (filter_filter_comm)


/-- A partition-only predicate keeps whole partitions: if it accepts one row
    of key k it accepts every row of key k, so the window sum for k is intact. -/

theorem sound : TinylambOpt.ProposedGoals.QualifyPushdown.Goal := by
  intro w q rows hw
  unfold whereFilter qualify
  rw [filter_filter_comm (fun r : Row => q (partSum rows r.1)) w rows]
  apply List.filter_congr
  intro r hr
  have hwr : w r = true := (List.mem_filter.mp hr).2
  rw [partSum_filter_of_w w hw rows r hwr]

end TinylambOpt.ProposedProofs.QualifyPushdown

-- C++ references to this model or its proof.
-- query/select_grouped_rewrites.cpp
-- query/select_rewrites.hpp
