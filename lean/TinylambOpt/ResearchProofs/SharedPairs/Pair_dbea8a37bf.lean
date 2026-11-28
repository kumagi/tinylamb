import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_dbea8a37bf
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
def pairSum (d : Nat) : List Nat → Nat
  | [] => 0
  | a :: l => (l.drop d).count a + pairSum d l

theorem perm_sum {l₁ l₂ : List Nat} (p : l₁.Perm l₂) (f : Nat → Nat) :
    (l₁.map f).sum = (l₂.map f).sum := by
  induction p with
  | nil => simp
  | cons x p ih => simpa using ih
  | swap x y l => simp [Nat.add_left_comm]
  | trans p₁ p₂ ih₁ ih₂ => exact ih₁.trans ih₂

theorem sum_map_congr {l : List Nat} {f g : Nat → Nat}
    (h : ∀ k ∈ l, f k = g k) : (l.map f).sum = (l.map g).sum := by
  induction l with
  | nil => simp
  | cons a t ih =>
      simp [h a (by simp), ih (fun k hk => h k (by simp [hk]))]

theorem sum_map_eq_update {l : List Nat} (hnd : l.Nodup) (a c : Nat)
    (f g : Nat → Nat) (ha : a ∈ l)
    (hf : ∀ k, k ∈ l → k ≠ a → f k = g k) (hfa : f a = g a + c) :
    (l.map f).sum = (l.map g).sum + c := by
  induction l with
  | nil => simp at ha
  | cons b t ih =>
      rw [List.nodup_cons] at hnd
      rcases hnd with ⟨hbnot, htnd⟩
      simp at ha
      rcases ha with rfl | hat
      · have hcong : ∀ k ∈ t, f k = g k := by
          intro k hk
          apply hf k (by simp [hk])
          intro hka
          apply hbnot
          simpa [hka] using hk
        rw [List.map_cons, List.map_cons, List.sum_cons, List.sum_cons, hfa,
          sum_map_congr hcong]
        omega
      · have hbne : b ≠ a := by
          intro h
          subst b
          exact hbnot hat
        have hhead : f b = g b := hf b (by simp) hbne
        have htail := ih htnd hat (fun k hk hka => hf k (by simp [hk]) hka)
        simp [hhead, htail, Nat.add_assoc]

theorem comb_succ (n : Nat) : comb (n + 1) = comb n + n := by
  unfold comb
  simp only [Nat.add_sub_cancel]
  have h1 : n * (n - 1) = n * n - n := by
    rw [Nat.mul_sub_left_distrib]
    simp
  have h2 : (n + 1) * n = n * n + n := by
    rw [Nat.add_mul]
    simp
  have hnn : n ≤ n * n := by
    cases n with
    | zero => simp
    | succ m =>
        rw [Nat.succ_mul]
        omega
  have hmul : (n + 1) * n = n * (n - 1) + n * 2 := by omega
  rw [hmul]
  exact Nat.add_mul_div_right (n * (n - 1)) n (by decide : 0 < 2)

theorem pairSum_append_singleton (l : List Nat) (a : Nat) :
    pairSum 0 (l ++ [a]) = pairSum 0 l + l.count a := by
  induction l with
  | nil => simp [pairSum]
  | cons b t ih =>
      simp [pairSum, ih, List.count_append, List.count_cons,
        Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
      by_cases h : a = b <;> simp [h, eq_comm]

theorem zipIdx_add (l : List Nat) (d : Nat) :
    l.zipIdx d = (l.zipIdx).map (fun p => (p.1, p.2 + d)) := by
  induction l generalizing d with
  | nil => simp
  | cons a t ih =>
      rw [List.zipIdx_cons (i := d), List.zipIdx_cons (i := 0)]
      simp only [List.map_cons]
      congr
      · simp
      · rw [ih (d + 1), ih 1]
        simp only [List.map_map]
        congr 1
        funext p
        cases p with
        | mk x j => ac_rfl

theorem pairSum_eq_rhs (l : List Nat) :
    pairSum 0 l = (l.zipIdx.map (fun (x,i) => (l.drop (i+1)).count x)).sum := by
  induction l with
  | nil => simp [pairSum]
  | cons a t ih =>
      rw [List.zipIdx_cons]
      rw [zipIdx_add]
      simp [pairSum, List.drop_succ_cons, ih, Function.comp_def, List.map_map]

theorem singleton_removeAll_nil (l : List Nat) (a : Nat) (ha : a ∈ l) :
    [a].removeAll l = [] := by
  induction l with
  | nil => simp at ha
  | cons b t ih =>
      by_cases hba : b = a
      · subst b
        simp [List.removeAll_cons]
      · have hab : a ≠ b := by intro h; exact hba h.symm
        rw [List.removeAll_cons]
        have hfil : List.filter (fun x => !x == b) [a] = [a] := by simp [hab]
        rw [hfil]
        exact ih (by
          simp at ha
          rcases ha with h | h
          · exact (hab h).elim
          · exact h)

theorem singleton_removeAll_self (l : List Nat) (a : Nat) (ha : a ∉ l) :
    [a].removeAll l = [a] := by
  induction l with
  | nil => simp
  | cons b t ih =>
      by_cases hba : b = a
      · subst b
        simp at ha
      · have hab : a ≠ b := by intro h; exact hba h.symm
        rw [List.removeAll_cons]
        have hfil : List.filter (fun x => !x == b) [a] = [a] := by simp [hab]
        rw [hfil]
        exact ih (by intro h; apply ha; simp [h])

theorem eraseDups_append_singleton_of_mem (l : List Nat) (a : Nat) (ha : a ∈ l) :
    (l ++ [a]).eraseDups = l.eraseDups := by
  rw [List.eraseDups_append, singleton_removeAll_nil l a ha]
  simp

theorem eraseDups_append_singleton_of_not_mem (l : List Nat) (a : Nat) (ha : a ∉ l) :
    (l ++ [a]).eraseDups = l.eraseDups ++ [a] := by
  rw [List.eraseDups_append, singleton_removeAll_self l a ha]
  simp [List.eraseDups_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_dbea8a37bf
