import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_037377e818
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem sum_four (xs : List Nat) : (xs.map (fun _ => 4)).sum = 4 * xs.length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp [ih, Nat.mul_add, Nat.add_comm]

theorem pageLimit_succ (n cap : Nat) (hcap : 0 < cap) (hn : 0 < n) :
    pageLimit n cap = 1 + pageLimit (n - cap) cap := by
  unfold pageLimit
  by_cases hle : cap ≤ n
  · have hnum : n + cap - 1 = (n - cap + cap - 1) + cap * 1 := by omega
    rw [hnum]
    rw [Nat.add_mul_div_left (n - cap + cap - 1) 1 hcap]
    omega
  · have hlt : n < cap := Nat.lt_of_not_ge hle
    have hnsub : n - cap = 0 := Nat.sub_eq_zero_of_le (Nat.le_of_lt hlt)
    rw [hnsub]
    have h0 : (0 + cap - 1) / cap = 0 := by
      apply Nat.div_eq_of_lt_le <;> omega
    rw [h0]
    have hq : (n + cap - 1) / cap = 1 := by
      apply Nat.div_eq_of_lt_le <;> omega
    rw [hq]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_037377e818
