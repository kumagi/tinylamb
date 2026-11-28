import TinylambOpt.ResearchProofs.SharedPairs.Pair_35ca3cf50d
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `Interleaved.SquareTile` — `∀ h x y bx by_, ((key (x,y)).1/4^h = morton bx by_ ↔
  x/2^h=bx ∧ y/2^h=by_)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_SquareTile
open TinylambOpt.ResearchProofs.SharedPairs.Pair_35ca3cf50d.V1 (lt_two_pow_width morton_inj morton_testBit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6.V1 (or_eq_add_of_and_eq_zero sum_testBit_of_disjoint term_testBit testBit_add_of_and_eq_zero testBit_sum_two_pow)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved
open TinylambOpt.ResearchGoals.Compression.Wire








private theorem morton_div_pow (x y h : Nat) : morton x y / 4 ^ h = morton (x / 2 ^ h) (y / 2 ^ h) := by
  apply Nat.eq_of_testBit_eq
  intro i
  rw [show 4 ^ h = 2 ^ (2*h) by rw [show (4:Nat) = 2^2 by rfl, Nat.pow_mul]]
  rw [Nat.testBit_div_two_pow]
  rw [morton_testBit, morton_testBit]
  simp only [Nat.testBit_div_two_pow]
  by_cases hi : i % 2 == 0
  · have himod : i % 2 = 0 := by simpa using hi
    have hpar0 : (i + 2*h) % 2 = 0 := by omega
    have hpar : (i + 2*h) % 2 == 0 := by simpa using hpar0
    have hdiv1 : (i + 2*h) / 2 = i/2 + h := by omega
    simp [hi, hpar, hdiv1]
  · have himod : i % 2 ≠ 0 := by intro hz; apply hi; simpa [hz]
    have hpar0 : (i + 2*h) % 2 ≠ 0 := by omega
    have hpar : ¬ (i + 2*h) % 2 == 0 := by intro hz; apply hpar0; simpa using hz
    have hdiv1 : (i + 2*h) / 2 = i/2 + h := by omega
    simp [hi, hpar, hdiv1]


theorem sound_SquareTile : Interleaved.SquareTile.Goal := by
  intro h x y bx by_
  simp only [Interleaved.key]
  rw [morton_div_pow]
  constructor
  · intro heq
    have heq' : (fun p : Nat × Nat => morton p.1 p.2) (x / 2 ^ h, y / 2 ^ h) =
        (fun p : Nat × Nat => morton p.1 p.2) (bx, by_) := by simpa using heq
    have hinj := morton_inj heq'
    simpa using hinj
  · intro hpair
    rcases hpair with ⟨h1, h2⟩
    rw [h1, h2]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_SquareTile
