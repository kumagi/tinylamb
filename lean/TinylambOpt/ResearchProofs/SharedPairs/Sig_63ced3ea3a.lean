
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_63ced3ea3a

namespace V1
theorem pairwise_range_lt (n : Nat) : (List.range n).Pairwise (· < ·) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ]
      rw [List.pairwise_append]
      exact ⟨ih, by simp, by intro a ha c hc; simp at hc; subst c; simpa using ha⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_63ced3ea3a
