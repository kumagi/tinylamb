import TinylambOpt.ResearchProofs.SharedPairs.Pair_5a12979b87
import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_PinnedGenerationFileClosure
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5a12979b87.V1 (sweep_contains_eq)

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention


set_option maxRecDepth 10000

/-! Sweeping with every reader root keeps exactly the disk files that any root
still references. For a pinned generation, each of its files is such a root
reference, so its readiness check sees the same file set as the raw disk. -/

open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention


theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention.PinnedGenerationFileClosure.Goal := by
  intro disk roots g w hg
  unfold ready
  have hcs : g.files.all (fun f => (sweep disk roots).contains f) =
      g.files.all (fun f => disk.contains f) := by
    apply Bool.eq_iff_iff.mpr
    constructor
    · intro h
      apply List.all_eq_true.mpr
      intro f hf
      have hfbool : (sweep disk roots).contains f = true :=
        (List.all_eq_true.mp h) f hf
      rwa [sweep_contains_eq disk roots hg hf] at hfbool
    · intro h
      apply List.all_eq_true.mpr
      intro f hf
      have hfbool : disk.contains f = true := (List.all_eq_true.mp h) f hf
      rwa [sweep_contains_eq disk roots hg hf]
  rw [hcs]
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.CheckpointRetention.Goal_PinnedGenerationFileClosure
