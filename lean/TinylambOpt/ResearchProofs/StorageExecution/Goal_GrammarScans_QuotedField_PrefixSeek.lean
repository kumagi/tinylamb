import TinylambOpt.ResearchProofs.SharedPairs.Pair_0f9d75fdea
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `QuotedField.PrefixSeek` — Only a partial final phrase needs to be interpreted to
  obtain the state at an offset.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_QuotedField_PrefixSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0f9d75fdea.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply_of gc_quoted_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.QuotedField

/-! ## Truth check on small inputs (all with q < reader.states = 2). -/

private structure Sample where
  rope : Rope
  q : Nat
  n : Nat

private def samples : List Sample :=
  [ { rope := .lit [], q := 0, n := 0 }
  , { rope := .lit [34], q := 0, n := 1 }
  , { rope := .lit [34, 65, 34], q := 1, n := 2 }
  , { rope := .lit [34, 65, 34, 66, 34], q := 0, n := 4 }
  , { rope := .cat (.lit [34]) (.lit [65, 34]), q := 0, n := 3 }
  , { rope := .cat (.lit [34]) (.lit [65, 34]), q := 1, n := 1 }
  , { rope := .rep 10001 (.lit [34]), q := 0, n := 9999 }
  , { rope := .rep 3 (.lit [34, 65]), q := 1, n := 5 }
  , { rope := .rep 2 (.lit [65]), q := 0, n := 100 }
  , { rope := .rep 4 (.lit []), q := 1, n := 3 }
  , { rope := .cat (.rep 2 (.lit [34, 66])) (.lit [34]), q := 0, n := 5 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (partialScan reader s.rope s.n s.q =
    ((expand s.rope).take s.n).foldl reader.step s.q)

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/











private theorem gc_power_apply (r : Reader) (h : GcClosed r) (x : Rope) (n : Nat)
    (q : Nat) (hq : q < r.states) :
    applyT (power n (compile r x)) q =
      ((List.replicate n (expand x)).flatten).foldl r.step q := by
  have hv := gc_compile_apply r h (Rope.rep n x) q hq
  simpa only [compile, expand] using hv


private theorem gc_prefixSeek_of_closed (r : Reader) (h : GcClosed r) :
    prefixSeek r := by
  intro x q n hq
  induction x generalizing q n with
  | lit s => rfl
  | cat a b iha ihb =>
      rw [partialScan]
      by_cases hn : n ≤ extent a
      · rw [if_pos hn, iha q n hq]
        rw [expand, List.take_append_of_le_length (by simpa [gc_length_expand] using hn)]
      · rw [if_neg hn, gc_compile_apply r h a q hq]
        rw [expand, List.take_append,
          List.take_of_length_le (by simpa [gc_length_expand] using Nat.le_of_not_ge hn),
          List.foldl_append]
        simpa [gc_length_expand] using
          ihb _ (n - extent a) (gc_foldl_closed r h (expand a) q hq)
  | rep k a iha =>
      rw [partialScan]
      by_cases hs : extent a = 0
      · rw [if_pos (by simp [hs])]
        have hlen : (expand a).length = 0 := by rw [← gc_length_expand, hs]
        have hempty : expand a = [] := List.length_eq_zero_iff.mp hlen
        change q = (((List.replicate k (expand a)).flatten).take n).foldl r.step q
        rw [hempty]
        simp
      · rw [if_neg (by simp [hs])]
        have hs0 : 0 < extent a := Nat.pos_of_ne_zero hs
        by_cases hfull : min k (n / extent a) = k
        · rw [if_pos (by simpa using hfull), hfull]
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
        · rw [if_neg (by simpa using hfull)]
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

/-! ## The step function of `QuotedField.reader` stays inside the two states. -/


/-! ## The goal. -/

theorem sound_PrefixSeek : QuotedField.PrefixSeek.Goal := by
  exact gc_prefixSeek_of_closed reader gc_quoted_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_QuotedField_PrefixSeek
