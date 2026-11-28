import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_DistinctPinStorageCap. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_DistinctPinStorageCap

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.DistinctPinStorageCap.Goal := by
  intro vs pins hvsord
  unfold sparse
  let P : Version → Bool := fun v => pins.any (fun s => winner vs s == some v)
  let w : Version → Nat := fun v => (pins.find? (fun s => winner vs s == some v)).getD 0
  have hretained : ∀ {v}, v ∈ vs.filter P → ∃ s ∈ pins, winner vs s = some v := by
    intro v hv
    have hp : P v = true := (List.mem_filter.mp hv).2
    rw [List.any_eq_true] at hp
    rcases hp with ⟨s, hs, heq⟩
    exact ⟨s, hs, beq_iff_eq.mp heq⟩
  have hfind : ∀ {v}, v ∈ vs.filter P → pins.find? (fun s => winner vs s == some v) = some (w v) := by
    intro v hv
    rcases hretained hv with ⟨s, hs, hws⟩
    unfold w
    cases hf : pins.find? (fun s => winner vs s == some v) with
    | none =>
        rw [List.find?_eq_none] at hf
        have := hf s hs
        simp [hws] at this
    | some t => simp [hf]
  have hwin_w : ∀ {v}, v ∈ vs.filter P → winner vs (w v) = some v := by
    intro v hv
    have hf := hfind hv
    have hp := List.find?_some hf
    exact beq_iff_eq.mp hp
  have hnodup_sparse : (vs.filter P).Nodup := by
    rw [List.nodup_iff_pairwise_ne]
    unfold ordered at hvsord
    apply List.Pairwise.filter P
    exact hvsord.imp (fun {a b} hlt => by
      intro heq
      have hs : a.stamp = b.stamp := by rw [heq]
      omega)
  have hpairwise_map_ne : ∀ {l : List Version}, l.Pairwise (fun a b => a ≠ b) →
      (∀ a ∈ l, ∀ b ∈ l, w a = w b → a = b) →
      (l.map w).Pairwise (fun a b => a ≠ b) := by
    intro l hpw hinj
    have hpw' : l.Pairwise (fun a b : Version => a ∈ l ∧ b ∈ l ∧ a ≠ b) :=
      (List.Pairwise.and_mem (l := l) (R := fun a b : Version => a ≠ b)).1 hpw
    exact List.Pairwise.map (f := w) (S := fun a b : Nat => a ≠ b)
      (fun a b hab hwab => hab.2.2 (hinj a hab.1 b hab.2.1 hwab)) hpw'
  have hnodup_w : ((vs.filter P).map w).Nodup := by
    rw [List.nodup_iff_pairwise_ne]
    apply hpairwise_map_ne (List.nodup_iff_pairwise_ne.mp hnodup_sparse)
    intro a ha b hb hwab
    have hwa := hwin_w ha
    have hwb := hwin_w hb
    rw [← hwab] at hwb
    exact Option.some.inj (hwa.symm.trans hwb)
  have hsub : (vs.filter P).map w ⊆ pins.eraseDups := by
    intro s hs
    rw [List.mem_map] at hs
    rcases hs with ⟨v, hv, rfl⟩
    rw [List.mem_eraseDups]
    have hf := hfind hv
    exact List.mem_of_find?_eq_some hf
  have hlen := List.Nodup.length_le_of_subset hnodup_w hsub
  simpa using hlen
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_DistinctPinStorageCap
