
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_fa331e4c0f

namespace V1
theorem take_eq_self_of_le {α : Type} (l : List α) {n : Nat} (h : l.length ≤ n) :
    l.take n = l := by
  induction l generalizing n with
  | nil => simp
  | cons a t ih =>
      cases n with
      | zero => simp at h
      | succ n =>
          simp only [List.length_cons] at h
          have h' : t.length ≤ n := by omega
          rw [List.take_cons (Nat.succ_pos n)]
          simp [ih h']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_fa331e4c0f
