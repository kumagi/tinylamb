import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `BalancedNesting.PrefixRange` — Accepted completions of a fixed bitmap prefix occupy
  a contiguous interval of ranks.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_PrefixRange
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_succ descend_bound filter_false hiCount unrank_any_cons unrank_total)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.BalancedNesting

/-! Truth check on small inputs (n, q < 8, all prefixes and in-range ranks),
    confirmed by `#eval` / `native_decide`: true. -/







private theorem prefixRange_generic (m : Machine) : prefixRange m := by
  intro n q pre q' off r hdesc hr
  induction pre generalizing n q q' off r with
  | nil =>
    simp [descend] at hdesc
    rcases hdesc with ⟨rfl, rfl⟩
    obtain ⟨xs, hx⟩ := unrank_total m n q r hr
    simp [hx, hr, List.isPrefixOf]
  | cons b bs ih =>
    cases n with
    | zero => simp [descend] at hdesc
    | succ n =>
      simp only [descend] at hdesc
      cases hs : m.step q b with
      | none => simp [hs] at hdesc
      | some q1 =>
        simp only [hs, Option.bind_some] at hdesc
        cases hd : descend m n q1 bs with
        | none => simp [hd] at hdesc
        | some p =>
          rcases p with ⟨last, off1⟩
          simp [hd] at hdesc
          have hdb := descend_bound m bs n q1 last off1 hd
          have hsub : n + 1 - (b :: bs).length = n - bs.length := by simp
          rw [count_succ] at hr
          rw [hsub]
          cases b with
          | false =>
            simp only [Bool.false_eq_true, ite_false, Nat.add_zero] at hdesc
            rcases hdesc with ⟨rfl, rfl⟩
            by_cases hl : r < lowCount m n q
            · have hddec : decide (lowCount m n q ≤ r) = false := by simp [hl]
              rw [unrank_any_cons]
              simp only [hddec, Bool.false_eq_true, ite_false, hs,
                Option.map_some, Option.getD_some]
              have hr' : r < count m n q1 := by
                simpa [lowCount, hs] using hl
              exact ih n q1 last off1 r hd hr'
            · have hle : lowCount m n q ≤ r := by omega
              have hout : ¬ (off1 ≤ r ∧ r < off1 + count m (n - bs.length) last) := by
                have hb := hdb.2
                have hlow : lowCount m n q = count m n q1 := by simp [lowCount, hs]
                omega
              rw [unrank_any_cons]
              simp [hle, hout]
          | true =>
            simp only [ite_true] at hdesc
            rcases hdesc with ⟨rfl, rfl⟩
            by_cases hle : lowCount m n q ≤ r
            · have hddec : decide (lowCount m n q ≤ r) = true := by simp [hle]
              rw [unrank_any_cons]
              simp only [hddec, ite_true, hs, Option.map_some, Option.getD_some]
              have hr' : r - lowCount m n q < count m n q1 := by
                simp [hiCount, hs] at hr
                omega
              have hcond :
                  (off1 + lowCount m n q ≤ r ∧
                    r < off1 + lowCount m n q + count m (n - bs.length) last) ↔
                  (off1 ≤ r - lowCount m n q ∧
                    r - lowCount m n q < off1 + count m (n - bs.length) last) := by
                constructor <;> rintro ⟨h1, h2⟩ <;> constructor <;> omega
              have hdec : decide
                  (off1 + lowCount m n q ≤ r ∧
                    r < off1 + lowCount m n q + count m (n - bs.length) last) =
                  decide
                  (off1 ≤ r - lowCount m n q ∧
                    r - lowCount m n q < off1 + count m (n - bs.length) last) := by
                by_cases hh : off1 ≤ r - lowCount m n q ∧
                    r - lowCount m n q < off1 + count m (n - bs.length) last
                · have hh2 := hcond.mpr hh
                  simp [hh, hh2]
                · have hh2 : ¬ (off1 + lowCount m n q ≤ r ∧
                    r < off1 + lowCount m n q + count m (n - bs.length) last) := by
                    intro hc
                    exact hh (hcond.mp hc)
                  simp [hh, hh2]
              rw [hdec]
              exact ih n q1 last off1 (r - lowCount m n q) hd hr'
            · have hl : r < lowCount m n q := by omega
              have hout : ¬ (off1 + lowCount m n q ≤ r ∧
                  r < off1 + lowCount m n q + count m (n - bs.length) last) := by omega
              rw [unrank_any_cons]
              have hddec : decide (lowCount m n q ≤ r) = false := by simp [hl]
              simp [hddec, hout]

theorem sound_PrefixRange : BalancedNesting.PrefixRange.Goal := by
  exact prefixRange_generic model

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_BalancedNesting_PrefixRange
