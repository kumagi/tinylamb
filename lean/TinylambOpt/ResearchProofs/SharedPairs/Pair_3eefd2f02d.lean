import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3eefd2f02d
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem nodup_eraseDups (l : List Nat) : l.eraseDups.Nodup := by
  let motive : Nat → Prop := fun n => ∀ l : List Nat, l.length = n → l.eraseDups.Nodup
  have H : motive l.length := by
    apply Nat.strongRecOn
    intro n ih l hlen
    cases l with
    | nil => simp
    | cons a t =>
        rw [List.eraseDups_cons]
        apply List.nodup_cons.mpr
        constructor
        · intro ha
          have hfa : a ∈ t.filter (fun b => ! b == a) := List.mem_eraseDups.mp ha
          simp at hfa
        · have hle : (t.filter (fun b => ! b == a)).length ≤ t.length :=
            List.length_filter_le (fun b => ! b == a) t
          have hlt : (t.filter (fun b => ! b == a)).length < n := by
            simp at hlen
            omega
          exact ih _ hlt _ rfl
  exact H l rfl

theorem count_eq_one_of_mem_nodup {l : List Nat} {k : Nat}
    (hn : l.Nodup) (hk : k ∈ l) : l.count k = 1 := by
  induction l with
  | nil => cases hk
  | cons b bs ih =>
      rw [List.nodup_cons] at hn
      simp only [List.mem_cons] at hk
      rw [List.count_cons]
      by_cases hbk : b = k
      · subst k
        simp [List.count_eq_zero_of_not_mem hn.1]
      · have hk' : k ∈ bs := by
          cases hk with
          | inl h => exact (hbk h.symm).elim
          | inr h => exact h
        have hbeq : (b == k) = false := by simp [hbk]
        simp [hbeq, ih hn.2 hk']

theorem count_eraseDups (l : List Nat) (k : Nat) :
    l.eraseDups.count k = if k ∈ l then 1 else 0 := by
  by_cases h : k ∈ l
  · have hmem : k ∈ l.eraseDups := by simpa [List.mem_eraseDups] using h
    simp [h, count_eq_one_of_mem_nodup (nodup_eraseDups l) hmem]
  · have hmem : k ∉ l.eraseDups := by simpa [List.mem_eraseDups] using h
    simp [h, List.count_eq_zero_of_not_mem hmem]

theorem rhs_cons (a : Nat) (t : List Nat) :
    (((a :: t).zipIdx.map (fun (x : Nat × Nat) => ((a :: t).drop (x.2 + 1)).count x.1)).sum) =
      t.count a + ((t.zipIdx.map (fun (x : Nat × Nat) => (t.drop (x.2 + 1)).count x.1)).sum) := by
  rw [List.zipIdx_cons']
  simp only [List.map_cons, List.sum_cons]
  have hhead : (a :: t).drop 1 = t := by simp
  rw [hhead]
  congr 1
  apply congrArg List.sum
  rw [List.map_map]
  apply List.map_congr_left
  rintro ⟨y, i⟩ hx
  simp only [Function.comp_apply, Prod.map]
  rw [show (a :: t).drop (i + 1 + 1) = t.drop (i + 1) by
    rw [show i + 1 + 1 = (i + 1) + 1 by omega, List.drop_succ_cons]]
  simp

theorem eraseDups_filter_perm (a : Nat) (t : List Nat) :
    List.Perm ((t.filter (fun b => ! b == a)).eraseDups ++ (if a ∈ t then [a] else [])) t.eraseDups := by
  apply List.perm_iff_count.mpr
  intro k
  rw [List.count_append]
  by_cases hat : a ∈ t
  · by_cases hka : k = a
    · subst k
      have hnot : a ∉ (t.filter (fun b => ! b == a)).eraseDups := by
        rw [List.mem_eraseDups]
        simp
      simp [hat, count_eraseDups]
    · have hka' : a ≠ k := fun h => hka h.symm
      have hkbeq : (k == a) = false := by simp [hka]
      have hf : k ∈ (t.filter (fun b => ! b == a)).eraseDups ↔ k ∈ t := by
        rw [List.mem_eraseDups]
        simp [hkbeq]
      simp [hat, count_eraseDups, hka, hka']
  · by_cases hka : k = a
    · subst k
      have hnot : a ∉ (t.filter (fun b => ! b == a)).eraseDups := by
        rw [List.mem_eraseDups]
        simp
      simp [hat, count_eraseDups]
    · have hka' : a ≠ k := fun h => hka h.symm
      have hkbeq : (k == a) = false := by simp [hka]
      have hf : k ∈ (t.filter (fun b => ! b == a)).eraseDups ↔ k ∈ t := by
        rw [List.mem_eraseDups]
        simp [hkbeq]
      simp [hat, count_eraseDups, hka]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3eefd2f02d
