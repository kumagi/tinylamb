import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_36a8108622
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem width_pow_bound (n : Nat) : n < 2 ^ (width n + 1) := by
  unfold width
  by_cases h : n == 0
  · have hn : n = 0 := by simpa using h
    subst n
    simp
  · have hne : n ≠ 0 := by intro hz; simp [hz] at h
    simp [h]
    have hlt : n < 2 ^ (n.log2 + 1) := (Nat.log2_lt hne).mp (Nat.lt_succ_self _)
    have hpow : (2 : Nat) ^ (n.log2 + 1 + 1) = 2 * 2 ^ (n.log2 + 1) := by
      rw [Nat.pow_succ]
      omega
    rw [hpow]
    omega

theorem filter_not_perm_filter {α : Type} (p : α → Bool) (xs : List α) :
    (xs.filter (fun x => !p x) ++ xs.filter p).Perm xs := by
  induction xs with
  | nil => simp
  | cons a xs ih =>
      by_cases hp : p a = true
      · simp only [List.filter_cons, hp, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
        have hswap : (xs.filter (fun x => !p x) ++ a :: xs.filter p).Perm
            (a :: (xs.filter (fun x => !p x) ++ xs.filter p)) := by
          simpa only [List.cons_append, List.append_assoc, List.nil_append] using
            (List.perm_append_comm (l₁ := xs.filter (fun x => !p x)) (l₂ := [a])).append_right
              (xs.filter p)
        exact hswap.trans (List.Perm.cons a ih)
      · simp only [List.filter_cons, hp, Bool.not_false, ↓reduceIte, List.cons_append]
        exact List.Perm.cons a ih

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_36a8108622
