import TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a1020cf476
open TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench

namespace V1
theorem perm_cons_append {α : Type} (a : α) : ∀ l₁ l₂ : List α,
    (a :: (l₁ ++ l₂)).Perm (l₁ ++ a :: l₂)
  | [], l₂ => List.Perm.refl _
  | b :: l₁, l₂ => by
      have ih := perm_cons_append a l₁ l₂
      exact (List.Perm.swap a b (l₁ ++ l₂)).symm.trans (ih.cons b)

theorem partition_perm {α : Type} (p : α → Bool) : ∀ l : List α,
    l.Perm (l.filter p ++ l.filter (fun x => !(p x) = true))
  | [] => List.Perm.refl []
  | a :: l => by
      by_cases h : p a = true
      · have ih := partition_perm p l
        calc
          a :: l |>.Perm (a :: (l.filter p ++ l.filter (fun x => !(p x) = true))) := ih.cons a
          _ = (a :: l).filter p ++ (a :: l).filter (fun x => !(p x) = true) := by simp [h]
      · have hf : p a = false := by simpa using h
        have ih := partition_perm p l
        calc
          a :: l |>.Perm (a :: (l.filter p ++ l.filter (fun x => !(p x) = true))) := ih.cons a
          _ |>.Perm (l.filter p ++ a :: l.filter (fun x => !(p x) = true)) :=
            perm_cons_append a (l.filter p) (l.filter (fun x => !(p x) = true))
          _ = (a :: l).filter p ++ (a :: l).filter (fun x => !(p x) = true) := by simp [hf]

theorem le_trans_bool : ∀ a b c : Nat, (decide (a ≤ b) : Bool) = true →
    (decide (b ≤ c) : Bool) = true → (decide (a ≤ c) : Bool) = true := by
  intro a b c h₁ h₂
  simp at h₁ h₂ ⊢
  omega

theorem le_total_bool : ∀ a b : Nat, ((decide (a ≤ b) : Bool) || decide (b ≤ a)) = true := by
  intro a b
  simp
  omega

theorem le_antisym_bool : ∀ a b : Nat, (decide (a ≤ b) : Bool) = true →
    (decide (b ≤ a) : Bool) = true → a = b := by
  intro a b h₁ h₂
  simp at h₁ h₂
  omega

theorem mergeSort_of_perm {l₁ l₂ : List Nat} (h : l₁.Perm l₂) :
    l₁.mergeSort = l₂.mergeSort := by
  apply List.Perm.eq_of_pairwise (fun a b _ _ h₁ h₂ => le_antisym_bool a b h₁ h₂)
  · exact List.pairwise_mergeSort le_trans_bool le_total_bool l₁
  · exact List.pairwise_mergeSort le_trans_bool le_total_bool l₂
  · exact (List.mergeSort_perm l₁ _).trans (h.trans (List.mergeSort_perm l₂ _).symm)

theorem mergeSort_append_of_dominates (A B : List Nat)
    (hdom : ∀ a ∈ A, ∀ b ∈ B, a ≤ b) :
    (A ++ B).mergeSort = A.mergeSort ++ B.mergeSort := by
  apply List.Perm.eq_of_pairwise (fun a b _ _ h₁ h₂ => le_antisym_bool a b h₁ h₂)
  · exact List.pairwise_mergeSort le_trans_bool le_total_bool (A ++ B)
  · rw [List.pairwise_append]
    refine ⟨List.pairwise_mergeSort le_trans_bool le_total_bool A,
      List.pairwise_mergeSort le_trans_bool le_total_bool B, ?_⟩
    intro a ha b hb
    simp
    exact hdom a ((List.mergeSort_perm A _).mem_iff.mp ha)
      b ((List.mergeSort_perm B _).mem_iff.mp hb)
  · exact (List.mergeSort_perm (A ++ B) _).trans
      (((List.mergeSort_perm A _).append (List.mergeSort_perm B _)).symm)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a1020cf476
