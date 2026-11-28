import TinylambOpt.ResearchGoals.Frontiers.TextIndex

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6268fd9341
open TinylambOpt.ResearchGoals.Frontiers.TextIndex

namespace V1
theorem mem_sa_iff {s : Word} {i : Nat} : i ∈ sa s ↔ i ≤ s.length := by
  unfold sa
  rw [List.mem_mergeSort]
  rw [List.mem_range]
  omega

theorem sa_pairwise (s : Word) :
    (sa s).Pairwise (fun i j => (decide (s.drop i ≤ s.drop j) : Bool) = true) := by
  unfold sa
  apply List.pairwise_mergeSort
  · intro a b c hab hbc
    have hab' : s.drop a ≤ s.drop b := of_decide_eq_true hab
    have hbc' : s.drop b ≤ s.drop c := of_decide_eq_true hbc
    exact decide_eq_true_eq.mpr (List.le_trans hab' hbc')
  · intro a b
    rcases List.le_total (s.drop a) (s.drop b) with h | h
    · simp [h]
    · simp [h]

theorem pairwise_drop_lt_of_le_of_nodup (s : Word) {l : List Nat}
    (hle : l.Pairwise (fun i j => (decide (s.drop i ≤ s.drop j) : Bool) = true)) (hnd : l.Nodup)
    (hall : ∀ i ∈ l, i ≤ s.length) :
    l.Pairwise (fun i j => s.drop i < s.drop j) := by
  induction l with
  | nil => exact List.Pairwise.nil
  | cons a t ih =>
      rw [List.pairwise_cons] at hle ⊢
      have hnd' := (List.nodup_cons.mp hnd).2
      have hanot : a ∉ t := (List.nodup_cons.mp hnd).1
      have hall' : ∀ i ∈ t, i ≤ s.length := by
        intro i hi
        exact hall i (by simp [hi])
      refine ⟨?_, ih hle.2 hnd' hall'⟩
      intro b hb
      have hleab : (decide (s.drop a ≤ s.drop b) : Bool) = true := hle.1 b hb
      have hle' : s.drop a ≤ s.drop b := of_decide_eq_true hleab
      have hab : a ≠ b := by
        intro heq
        subst b
        exact hanot hb
      have hne : s.drop a ≠ s.drop b := by
        intro hd
        have hleneq := congrArg List.length hd
        simp only [List.length_drop] at hleneq
        have ha := hall a (by simp)
        have hbnd := hall b (by simp [hb])
        omega
      rcases List.le_iff_lt_or_eq.mp hle' with hlt | heq
      · exact hlt
      · exact False.elim (hne heq)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6268fd9341
