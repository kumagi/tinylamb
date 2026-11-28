import TinylambOpt.ResearchProofs.SharedPairs.Pair_546baea20a
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `Versions.RunTournament` — `∀ (runs : List (List Event)) k t v, winner runs.flatten k
  t v = newest (runs.filterMap (fun r => winner r k t v))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Versions_RunTournament
open TinylambOpt.ResearchProofs.SharedPairs.Pair_546baea20a.V1 (dominated_by_maximal earlier_asym earlier_iff earlier_iff_false earlier_irrefl earlier_of_earlier_of_not_earlier earlier_of_le_of_earlier earlier_trans foldl_filter_eq_step_newest foldl_step_eq_acc foldl_step_mem le_total le_trans newest_cons newest_cons_drop newest_cons_keep newest_earlier_iff newest_eq_first_maximal newest_eq_foldl newest_eq_some_maximal newest_none_iff pairwise_append_head step stepOpt)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.Versions

























theorem sound_Versions_RunTournament : RunTournament.Goal := by
  intro runs k t v
  unfold winner
  let P : Event → Bool := eligible k t v
  change newest (runs.flatten.filter P) =
    newest (runs.filterMap (fun r => newest (r.filter P)))
  have hfoldruns : ∀ acc : Option Event, (runs.flatten.filter P).foldl step acc =
      runs.foldl (fun acc r => stepOpt acc (newest (r.filter P))) acc := by
    intro acc
    induction runs generalizing acc with
    | nil => simp
    | cons r rs ih =>
        rw [show (r :: rs).flatten.filter P = (r.filter P) ++ (rs.flatten.filter P) by
          simp [List.filter_append]]
        rw [List.foldl_append]
        rw [ih]
        simp only [List.foldl_cons]
        rw [foldl_filter_eq_step_newest r P acc]
  have hfoldw : ∀ acc : Option Event,
      (runs.filterMap (fun r => newest (r.filter P))).foldl step acc =
        runs.foldl (fun acc r => stepOpt acc (newest (r.filter P))) acc := by
    clear hfoldruns
    intro acc
    induction runs generalizing acc with
    | nil => simp
    | cons r rs ih =>
        cases h : newest (r.filter P) with
        | none => simpa [h, stepOpt] using ih acc
        | some m => simpa [h, stepOpt] using ih (step acc m)
  rw [newest_eq_foldl, hfoldruns none]
  rw [newest_eq_foldl]
  exact (hfoldw none).symm

end TinylambOpt.ResearchProofs.Atlas.Goal_Versions_RunTournament
