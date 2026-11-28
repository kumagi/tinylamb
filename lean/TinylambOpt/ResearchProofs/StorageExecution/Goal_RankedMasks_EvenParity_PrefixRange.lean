import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `EvenParity.PrefixRange` — Accepted completions of a fixed bitmap prefix occupy a
  contiguous interval of ranks.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_EvenParity_PrefixRange
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (bits count_succ descend_bound filter_false hiCount prefixRange_generic unrank_any_cons unrank_total)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.EvenParity

-- Truth check on small inputs (parity states 0/1, all prefixes up to length 6).

private def checkOne (n q : Nat) (pre : List Bool) (r : Nat) : Bool :=
  match descend model n q pre with
  | none => true
  | some (q', off) =>
      if r < count model n q then
        decide (((unrank model n q r).any (fun bs => pre.isPrefixOf bs)) =
          decide (off ≤ r ∧ r < off + count model (n - pre.length) q'))
      else true

private def check : Bool :=
  (List.range 7).all fun n =>
    (List.range 2).all fun q =>
      (bits n).all fun pre =>
        (List.range (count model n q + 2)).all fun r =>
          checkOne n q pre r

#eval check








theorem sound_PrefixRange : EvenParity.PrefixRange.Goal := by
  exact prefixRange_generic model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_EvenParity_PrefixRange
