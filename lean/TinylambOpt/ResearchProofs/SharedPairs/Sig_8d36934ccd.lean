import TinylambOpt.ResearchProofs.SharedPairs.Pair_fbe615cb59
import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8d36934ccd
open TinylambOpt.ResearchProofs.SharedPairs.Pair_fbe615cb59.V1 (runCostAfter)
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.Gather

namespace V1
theorem runCostAfter_eq_sum (S P : Nat) : ∀ (xs : List Nat) (prev : Nat),
    runCostAfter S P prev xs = ((List.map (fun p : Nat × Nat => P + min S (P * (p.2 - p.1 - 1))) ((prev :: xs).zip xs)).sum) := by
  intro xs
  induction xs with
  | nil => intro prev; simp [runCostAfter]
  | cons y ys ih =>
      intro prev
      rw [runCostAfter, ih y]
      simp [List.zip_cons_cons]

theorem runCost_cons (S P x : Nat) (xs : List Nat) :
    runCost (x :: xs) S P = S + P + runCostAfter S P x xs := by
  cases xs with
  | nil => simp [runCost, runCostAfter]
  | cons y ys =>
      rw [runCostAfter_eq_sum]
      simp [runCost]

theorem rca_span (S P b : Nat) : ∀ (xs : List Nat) (prev : Nat),
    xs.Pairwise (fun a c : Nat => a < c) →
    (∀ p ∈ xs, p < b) →
    (∀ p ∈ xs, prev < p) →
    prev < b →
    P + runCostAfter S P prev xs ≤ P * (b - prev) := by
  intro xs
  induction xs with
  | nil =>
      intro prev hp hmem hge hpb
      simp [runCostAfter]
      simpa using (Nat.mul_le_mul_left P (by omega : 1 ≤ b - prev))
  | cons x xs ih =>
      intro prev hp hmem hge hpb
      have hpair := List.pairwise_cons.mp hp
      have hxxs : ∀ p ∈ xs, x < p := by intro p hpin; exact hpair.1 p hpin
      have htail : xs.Pairwise (fun a c : Nat => a < c) := hpair.2
      have hmem' : ∀ p ∈ xs, p < b := by intro p hpin; exact hmem p (by simp [hpin])
      have hpx : prev < x := hge x (by simp)
      have hxb : x < b := hmem x (by simp)
      have hih := ih x htail hmem' hxxs hxb
      have hmin : min S (P * (x - prev - 1)) ≤ P * (x - prev - 1) := Nat.min_le_right _ _
      have hadd : x - prev - 1 + (b - x) = b - prev - 1 := by omega
      have hAB : P * (x - prev - 1) + P * (b - x) = P * (b - prev - 1) := by rw [← Nat.mul_add, hadd]
      have hlast : P * (b - prev - 1) + P ≤ P * (b - prev) := by
        have heq2 : P * (b - prev - 1) + P = P * ((b - prev - 1) + 1) := by
          rw [Nat.mul_add, Nat.mul_one]
        have heq3 : (b - prev - 1) + 1 = b - prev := by omega
        rw [heq2, heq3]
        omega
      rw [runCostAfter]
      calc
        P + (P + min S (P * (x - prev - 1)) + runCostAfter S P x xs)
            = (P + min S (P * (x - prev - 1))) + (P + runCostAfter S P x xs) := by omega
        _ ≤ (P + P * (x - prev - 1)) + (P * (b - x)) :=
            Nat.add_le_add (Nat.add_le_add_left hmin P) hih
        _ = (P * (x - prev - 1) + P * (b - x)) + P := by omega
        _ = P * (b - prev - 1) + P := by rw [hAB]
        _ ≤ P * (b - prev) := hlast

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8d36934ccd
