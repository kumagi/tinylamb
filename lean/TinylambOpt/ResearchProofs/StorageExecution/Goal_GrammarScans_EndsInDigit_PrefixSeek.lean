import TinylambOpt.ResearchProofs.SharedPairs.Pair_bc3d1a43c3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d8793f9f35
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dea9c188da
import TinylambOpt.ResearchProofs.SharedPairs.Sig_84566132e3

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `EndsInDigit.PrefixSeek` — Only a partial final phrase needs to be interpreted to
  obtain the state at an offset.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EndsInDigit_PrefixSeek
open TinylambOpt.ResearchProofs.SharedPairs.Sig_84566132e3.V1 (gs_compile_apply gs_power_apply_of)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dea9c188da.V1 (gs_foldl_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d8793f9f35.V1 (gs_flatten_replicate_add)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bc3d1a43c3.V1 (gs_chain_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_compile_length gs_length_expand gs_power_length gs_sum_replicate_nat gs_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EndsInDigit

/-! ## Small-input truth check (before the proof) -/

private def samples : List (Rope × Nat × Nat) :=
  [ (.lit [], 0, 0), (.lit [48], 1, 0), (.lit [65, 49, 66], 3, 1),
    (.cat (.lit [65]) (.lit [49, 66]), 5, 1),
    (.rep 3 (.lit [65, 49]), 4, 1), (.rep 2 (.lit [65]), 100, 1),
    (.cat (.rep 2 (.lit [65, 66])) (.lit [57]), 4, 0) ]

private def check : Bool :=
  samples.all fun p =>
    p.2.2 < reader.states &&
      partialScan reader p.1 p.2.1 p.2.2 ==
        ((expand p.1).take p.2.1).foldl reader.step p.2.2

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts (from GrammarScansA) -/









private theorem gs_compile_bound (r : Reader) (h : GsClosed r) (x : Rope) :
    ∀ q ∈ compile r x, q < r.states := by
  induction x with
  | lit s =>
      intro q hq
      simp only [compile, List.mem_map] at hq
      obtain ⟨i, hi, rfl⟩ := hq
      exact gs_foldl_closed r h s i (List.mem_range.mp hi)
  | cat a b iha ihb =>
      exact gs_chain_bound r h (compile r a) (compile r b) iha ihb
  | rep k a ih =>
      change ∀ q, q ∈ power k (compile r a) → q < r.states
      induction k using Nat.strongRecOn with
      | ind k ihk =>
          unfold power
          split
          · intro q hq
            exact List.mem_range.mp (by simpa [gs_compile_length] using hq)
          · rename_i hk
            split
            · exact gs_chain_bound r h _ _
                (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))
                (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))
            · exact gs_chain_bound r h (chain (power (k / 2) (compile r a))
                  (power (k / 2) (compile r a))) (compile r a)
                (gs_chain_bound r h _ _
                  (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))
                  (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))) ih




private theorem gs_power_apply (r : Reader) (h : GsClosed r) (x : Rope) (n : Nat)
    (q : Nat) (hq : q < r.states) :
    applyT (power n (compile r x)) q =
      ((List.replicate n (expand x)).flatten).foldl r.step q := by
  have hv := gs_compile_apply r h (Rope.rep n x) q hq
  simpa only [compile, expand] using hv


private theorem gs_prefixSeek_of_closed (r : Reader) (h : GsClosed r) :
    prefixSeek r := by
  intro x q n hq
  induction x generalizing q n with
  | lit s => rfl
  | cat a b iha ihb =>
      rw [partialScan]
      by_cases hn : n ≤ extent a
      · rw [if_pos hn, iha q n hq]
        rw [expand, List.take_append_of_le_length (by simpa [gs_length_expand] using hn)]
      · rw [if_neg hn, gs_compile_apply r h a q hq]
        rw [expand, List.take_append,
          List.take_of_length_le (by simpa [gs_length_expand] using Nat.le_of_not_ge hn),
          List.foldl_append]
        simpa [gs_length_expand] using
          ihb _ (n - extent a) (gs_foldl_closed r h (expand a) q hq)
  | rep k a iha =>
      rw [partialScan]
      by_cases hs : extent a = 0
      · rw [if_pos (by simp [hs])]
        have hlen : (expand a).length = 0 := by rw [← gs_length_expand, hs]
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
          rw [gs_power_apply r h a k q hq]
          rw [List.take_of_length_le (by
            rw [← gs_length_expand (Rope.rep k a)]
            simp only [extent, List.length_flatten, List.map_replicate,
              gs_sum_replicate_nat]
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
          rw [gs_power_apply r h a (n / extent a) q hq, expand]
          rw [gs_take_flatten_replicate_part k n (expand a)
            (by simpa [gs_length_expand] using hs0) (by simpa [gs_length_expand] using hnlt)]
          rw [← gs_length_expand a, List.foldl_append]
          exact iha _ (n % extent a) (gs_foldl_closed r h
            ((List.replicate (n / extent a) (expand a)).flatten) q hq)

/-! ## Goal -/

private theorem digit_closed : GsClosed EndsInDigit.reader := by
  intro q b hq
  change (decide (48 ≤ b ∧ b ≤ 57)).toNat < 2
  by_cases h1 : 48 ≤ b <;> by_cases h2 : b ≤ 57 <;> simp [h1, h2]

theorem sound_PrefixSeek : EndsInDigit.PrefixSeek.Goal := by
  exact gs_prefixSeek_of_closed EndsInDigit.reader digit_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EndsInDigit_PrefixSeek
