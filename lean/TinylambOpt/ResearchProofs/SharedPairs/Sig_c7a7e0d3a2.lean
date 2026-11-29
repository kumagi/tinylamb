import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_c7a7e0d3a2
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut getD_eq_getElem getD_toArray sum_map_perm sum_zero_map)
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem sum_indicator_nodup {α : Type} [DecidableEq α] (xs : List α)
    (hnd : xs.Nodup) (a : α) (v : Nat) (ha : a ∈ xs) :
    (xs.map (fun x => if x = a then v else 0)).sum = v := by
  induction xs with
  | nil => simp at ha
  | cons b bs ih =>
    have hnd' := List.nodup_cons.mp hnd
    by_cases hba : b = a
    · subst b
      have hz := sum_zero_map bs (fun x => if x = a then v else 0)
        (fun x hx => by
          have hxa : x ≠ a := by
            intro heq
            subst x
            exact hnd'.1 hx
          simp [hxa])
      simp [hz]
    · have hba' : a ≠ b := Ne.symm hba
      have hmem : a ∈ bs := by simpa [hba'] using ha
      simp [hba, hba', ih hnd'.2 hmem]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_c7a7e0d3a2
