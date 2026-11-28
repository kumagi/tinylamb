
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0203fbeec8

namespace V1
theorem len_range_succ_filter (p : Nat → Bool) (n : Nat) :
    ((List.range (n+1)).filter p).length =
      ((List.range n).filter p).length + (if p n then 1 else 0) := by
  rw [List.range_succ, List.filter_append, List.length_append]
  cases h : p n with
  | true =>
      rw [List.filter_cons_of_pos h]
      simp [List.length_cons, List.length_nil, List.filter_nil]
  | false =>
      rw [List.filter_cons_of_neg (by simp [h])]
      simp [List.length_nil, List.filter_nil]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0203fbeec8
