import TinylambOpt.ResearchProofs.SharedPairs.Pair_3cc5549d09
import TinylambOpt.ResearchProofs.SharedPairs.Pair_e1b098b82d
import TinylambOpt.ResearchProofs.SharedPairs.Pair_04c0c5fa1c
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `RollingFingerprint.RunInput` — Consume the lengths on a run-encoded column directly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_RollingFingerprint_RunInput
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3cc5549d09.V1 (foldl_reference)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e1b098b82d.V1 (flatMap_eq_map_flatten)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_04c0c5fa1c.V1 (fold_mod fpHash fpHash_append fpHash_eq_raw_mod fpPow fpPow_append modulus rawHash raw_append raw_fold stitch_agg)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.RollingFingerprint

/-! Ground check on small inputs (the probe must return `true`). -/

private def probe : Bool :=
  (List.range 6).all (fun _n =>
    (List.range 6).all (fun v =>
      (List.range 6).all (fun k =>
        let rs := [(v, k), (v + 1, k), (v, k + 1)]
        (rs.map (fun (x, c) => repeatState agg (agg.reference [x]) c)).foldl agg.join
            (agg.reference []) ==
          agg.reference (rs.flatMap (fun (x, c) => List.replicate c x)))))

#eval probe

/-! Stitch for the polynomial fingerprint: work with the raw polynomial hash
and reduce modulo only at the end, so the append law needs no modular algebra. -/









private theorem replicate_add_eq {α : Type} (a b : Nat) (x : α) :
    List.replicate (a + b) x = List.replicate a x ++ List.replicate b x := by
  induction a with
  | zero => simp
  | succ a ih =>
      rw [Nat.succ_add, List.replicate_succ, List.replicate_succ, ih]
      simp

/-! `repeatState` computes the join-power of a state, hence on a reachable
one-element state it is the fingerprint of the corresponding run. -/

private theorem repeatState_single (v n : Nat) :
    repeatState agg (agg.reference [v]) n = agg.reference (List.replicate n v) := by
  let rep : Nat → Nat × Nat := fun k => agg.reference (List.replicate k v)
  have hdouble : ∀ k, agg.join (rep k) (rep k) = rep (k + k) := by
    intro k
    dsimp [rep]
    rw [stitch_agg]
    congr 1
    exact (replicate_add_eq k k v).symm
  have hsucc : ∀ k, agg.join (rep k) (agg.reference [v]) = rep (k + 1) := by
    intro k
    dsimp [rep]
    rw [stitch_agg]
    congr 1
    rw [replicate_add_eq k 1 v]
    simp
  exact Nat.strongRecOn n (fun n ih => by
    by_cases hn : n = 0
    · rw [repeatState]
      simp only [hn, dite_true]
      rfl
    · have hhalf : n / 2 < n := Nat.div_lt_self (by omega) (by decide)
      have ihh := ih (n / 2) hhalf
      rw [repeatState]
      simp only [hn, dite_false]
      rw [ihh]
      by_cases heven : n % 2 == 0
      · simp [heven]
        rw [hdouble]
        congr 1
        congr 1
        have hm : n % 2 = 0 := by simpa using heven
        have hdiv := Nat.mod_add_div n 2
        omega
      · simp [heven]
        rw [hdouble, hsucc]
        congr 1
        congr 1
        have hm_lt : n % 2 < 2 := Nat.mod_lt _ (by decide)
        have hm_ne : n % 2 ≠ 0 := by
          intro hzero
          apply heven
          simp [hzero]
        have hm : n % 2 = 1 := by omega
        have hdiv := Nat.mod_add_div n 2
        omega)



private theorem map_repeat_eq (rs : List (Nat × Nat)) :
    rs.map (fun (v, n) => repeatState agg (agg.reference [v]) n) =
      rs.map (fun (v, n) => agg.reference (List.replicate n v)) := by
  induction rs with
  | nil => simp
  | cons p rs ih =>
      rcases p with ⟨v, n⟩
      simp [repeatState_single]

theorem sound_RunInput : RunInput.Goal := by
  intro rs
  rw [map_repeat_eq, flatMap_eq_map_flatten]
  simpa [Function.comp_def] using
    (foldl_reference stitch_agg (rs.map (fun (v, n) => List.replicate n v)) [])

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_RollingFingerprint_RunInput
