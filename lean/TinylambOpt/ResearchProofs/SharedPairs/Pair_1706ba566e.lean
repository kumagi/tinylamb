import TinylambOpt.ResearchGoals.QueryRewrites.JoinMultiplicityAndZoneFilters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1706ba566e
open TinylambOpt.ResearchGoals.QueryRewrites.JoinMultiplicityAndZoneFilters (LinkRec PostRec UserRow)

namespace V1
theorem histogram_getD_fold {α : Type} [BEq α] [Hashable α] [LawfulBEq α] [LawfulHashable α]
    (xs : List α) (m : Std.HashMap α Nat) (k : α) :
    (xs.foldl (fun m x => m.insert x (m.getD x 0 + 1)) m).getD k 0 =
      m.getD k 0 + (xs.filter fun x => x == k).length := by
  induction xs generalizing m with
  | nil => simp
  | cons x xs ih =>
      rw [List.foldl_cons, ih]
      by_cases hx : x == k
      · have hxe : x = k := beq_iff_eq.mp hx
        subst k
        simp [Std.HashMap.getD_insert]
        omega
      · simp [Std.HashMap.getD_insert, hx]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1706ba566e
