import TinylambOpt.ResearchProofs.SharedPairs.Pair_e8f79eca25
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_79738c8fd1
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e8f79eca25.V1 (beq_comm_nat)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

namespace V1
theorem count_filter_beq (ys : List Nat) (x k : Nat) :
    (ys.filter (fun y => y == x)).count k = (k == x).toNat * ys.count k := by
  cases hkx : (k == x)
  · have hzero : (ys.filter (fun y => y == x)).count k = 0 := by
      rw [List.count_eq_zero_of_not_mem]
      intro hm
      rw [List.mem_filter] at hm
      have hk_eq_x : k = x := eq_of_beq hm.2
      subst k
      simp at hkx
    rw [hzero]
    simp
  · have hcount : (ys.filter (fun y => y == x)).count k = ys.count k := by
      rw [List.count_filter (a := k) (p := fun y : Nat => y == x) hkx]
    rw [hcount]
    simp

theorem count_expand_eq_mass (xs ys : List Nat) (k : Nat) :
    (bag.expand (xs, ys)).count k = bag.mass (xs, ys) k := by
  induction xs with
  | nil => simp [bag]
  | cons x xs ih =>
      dsimp [bag] at ih ⊢
      rw [List.flatMap_cons, List.count_append, ih, List.count_cons]
      rw [count_filter_beq]
      rw [beq_comm_nat x k]
      cases h : (k == x) <;> simp [Nat.add_mul, Nat.add_comm]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_79738c8fd1
