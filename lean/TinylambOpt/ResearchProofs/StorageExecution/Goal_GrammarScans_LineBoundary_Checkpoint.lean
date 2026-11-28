import TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2
import TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `LineBoundary.Checkpoint` — A saved state at a prefix resumes scanning across further
  phrase boundaries.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_LineBoundary_Checkpoint
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2.V2 (Sample)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_checkpoint_of_prefixSeek gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.LineBoundary

/-! ## Truth check on small inputs (all with q < reader.states = 3). -/


private def samples : List Sample :=
  [ { rope := .lit [], q := 0, a := 0, b := 0 }
  , { rope := .lit [13], q := 0, a := 0, b := 1 }
  , { rope := .lit [13, 10], q := 0, a := 1, b := 1 }
  , { rope := .lit [13, 10], q := 1, a := 0, b := 2 }
  , { rope := .lit [13, 10, 65], q := 2, a := 2, b := 5 }
  , { rope := .cat (.lit [65, 13]) (.lit [10]), q := 0, a := 1, b := 2 }
  , { rope := .cat (.lit [13]) (.lit [10, 65]), q := 0, a := 0, b := 3 }
  , { rope := .rep 3 (.lit [13, 10]), q := 0, a := 3, b := 2 }
  , { rope := .rep 2 (.lit [65]), q := 1, a := 1, b := 9 }
  , { rope := .rep 4 (.lit []), q := 2, a := 2, b := 2 }
  , { rope := .cat (.rep 2 (.lit [13, 10])) (.lit [13]), q := 0, a := 3, b := 2 }
  , { rope := .rep 2 (.cat (.lit [13]) (.lit [10])), q := 2, a := 1, b := 3 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (partialScan reader s.rope (s.a + s.b) s.q =
    (((expand s.rope).drop s.a).take s.b).foldl reader.step
      (partialScan reader s.rope s.a s.q))

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/













private theorem gc_prefixSeek_of_closed (r : Reader) (h : GcClosed r) :
    prefixSeek r := by
  intro x q n hq
  induction x generalizing q n with
  | lit s => rfl
  | cat a b iha ihb =>
      rw [partialScan]
      by_cases hn : n ≤ extent a
      · rw [ite_eq_left hn, iha q n hq]
        rw [expand, List.take_append_of_le_length (by simpa [gc_length_expand] using hn)]
      · rw [ite_eq_right hn, gc_compile_apply r h a q hq]
        rw [expand, List.take_append,
          List.take_of_length_le (by simpa [gc_length_expand] using Nat.le_of_not_ge hn),
          List.foldl_append]
        simpa [gc_length_expand] using
          ihb _ (n - extent a) (gc_foldl_closed r h (expand a) q hq)
  | rep k a iha =>
      rw [partialScan]
      by_cases hs : extent a = 0
      · rw [ite_eq_left (by simp [hs])]
        have hlen : (expand a).length = 0 := by rw [← gc_length_expand, hs]
        have hempty : expand a = [] := List.length_eq_zero_iff.mp hlen
        change q = (((List.replicate k (expand a)).flatten).take n).foldl r.step q
        rw [hempty]
        simp
      · rw [ite_eq_right (by simp [hs])]
        have hs0 : 0 < extent a := Nat.pos_of_ne_zero hs
        by_cases hfull : min k (n / extent a) = k
        · rw [ite_eq_left (by simpa using hfull), hfull]
          have hkdiv : k ≤ n / extent a := by
            cases Nat.le_total k (n / extent a) with
            | inl h => exact h
            | inr h =>
                have hmin := Nat.min_eq_right h
                omega
          have hnge : k * extent a ≤ n := by
            rw [Nat.mul_comm k (extent a)]
            have hmul := Nat.mul_le_mul_left (extent a) hkdiv
            have hdivle := Nat.mul_div_le n (extent a)
            omega
          rw [gc_power_apply r h a k q hq]
          rw [List.take_of_length_le (by
            rw [← gc_length_expand (Rope.rep k a)]
            simp only [extent, List.length_flatten, List.map_replicate,
              gc_sum_replicate_nat]
            exact hnge)]
          rfl
        · rw [ite_eq_right (by simpa using hfull)]
          have hnk : n / extent a < k := by
            cases Nat.le_total (n / extent a) k with
            | inl h =>
                have hmin := Nat.min_eq_right h
                omega
            | inr h =>
                have hmin := Nat.min_eq_left h
                exact False.elim (hfull hmin)
          have hnlt : n < k * extent a := by
            have hd := Nat.div_add_mod n (extent a)
            have hmod := Nat.mod_lt n hs0
            have hsucc := Nat.succ_le_of_lt hnk
            have hmul := Nat.mul_le_mul_left (extent a) hsucc
            calc n = extent a * (n / extent a) + n % extent a := hd.symm
              _ < extent a * (n / extent a) + extent a :=
                Nat.add_lt_add_left hmod _
              _ = extent a * (n / extent a).succ := by rw [Nat.mul_succ]
              _ ≤ extent a * k := hmul
              _ = k * extent a := Nat.mul_comm _ _
          rw [Nat.min_eq_right (Nat.le_of_lt hnk)]
          change partialScan r a (n % extent a)
            (applyT (power (n / extent a) (compile r a)) q) = _
          rw [gc_power_apply r h a (n / extent a) q hq, expand]
          rw [gc_take_flatten_replicate_part k n (expand a)
            (by simpa [gc_length_expand] using hs0) (by simpa [gc_length_expand] using hnlt)]
          rw [← gc_length_expand a, List.foldl_append]
          exact iha _ (n % extent a) (gc_foldl_closed r h
            ((List.replicate (n / extent a) (expand a)).flatten) q hq)


/-! ## `LineBoundary.reader` is closed on its three states. -/

private theorem gc_lb_closed : GcClosed reader := by
  intro q b hq
  by_cases h13 : b = 13
  · simp [reader, h13]
  · by_cases h10 : q = 1 ∧ b = 10
    · simp [reader, h13, h10]
    · simp [reader, h13, h10]

/-! ## The goal. -/

theorem sound_Checkpoint : LineBoundary.Checkpoint.Goal := by
  exact gc_checkpoint_of_prefixSeek reader
    (gc_prefixSeek_of_closed reader gc_lb_closed)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_LineBoundary_Checkpoint
