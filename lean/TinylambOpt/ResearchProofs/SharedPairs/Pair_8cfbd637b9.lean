import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.AdditiveProduct

namespace V1
theorem count_flatMap {α : Type} [BEq α] [LawfulBEq α]
    (xs : List α) (g : α → List α) (a : α) :
    (xs.flatMap g).count a = (xs.map fun x => (g x).count a).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih => simp [List.count_append, ih]

theorem mem_keys_of_mem_expand (a b : List Nat) (k : Nat) :
    k ∈ bag.expand (a, b) → k ∈ bag.keys (a, b) := by
  intro h
  rw [show bag.expand (a, b) = a.flatMap (fun x => b.map (fun y => x + y)) by rfl] at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨x, hx, hrest⟩
  rw [List.mem_map] at hrest
  rcases hrest with ⟨y, hy, hxy⟩
  rw [show bag.keys (a, b) = a.eraseDups.flatMap (fun x => b.eraseDups.map (fun y => x + y)) by rfl]
  rw [List.mem_flatMap]
  refine ⟨x, ?_, ?_⟩
  · rw [List.mem_eraseDups]
    exact hx
  · rw [List.mem_map]
    refine ⟨y, ?_, ?_⟩
    · rw [List.mem_eraseDups]
      exact hy
    · exact hxy

theorem count_add_left (x : Nat) : ∀ (b : List Nat) (k : Nat),
    (b.map fun y => x + y).count k = if x ≤ k then b.count (k - x) else 0 := by
  intro b
  induction b with
  | nil => intro k; simp
  | cons y ys ih =>
      intro k
      by_cases hle : x ≤ k
      · by_cases hy : y = k - x
        · have heq : x + y = k := by omega
          have hbeq1 : (x + y == k) = true := beq_iff_eq.mpr heq
          have hbeq2 : (y == k - x) = true := beq_iff_eq.mpr hy
          simp [List.count_cons, hbeq1, hbeq2, ih, hle]
        · have hybeq : (y == k - x) = false := by simpa [beq_iff_eq] using hy
          have hxyne : x + y ≠ k := by
            intro he
            apply hy
            omega
          have hbeq1 : (x + y == k) = false := by simpa [beq_iff_eq] using hxyne
          simp [List.count_cons, hbeq1, hybeq, ih, hle]
      · have heqfalse : x + y ≠ k := by omega
        have hbeq1 : (x + y == k) = false := by simpa [beq_iff_eq] using heqfalse
        simp [List.count_cons, hbeq1, ih, hle]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9
