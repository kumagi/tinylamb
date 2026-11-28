import TinylambOpt.ResearchProofs.SharedPairs.Pair_11164415f0
import Std
import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace TinylambOpt.ResearchProofs.ResourcePolicies.MorselRetirement.Goal_FrontierResumeOrderedOutput
open TinylambOpt.ResearchProofs.SharedPairs.Pair_11164415f0.V1 (lookup_append_of_isSome readyIds_cons readyIds_length_le readyIds_nil_of_none)

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement


/-!
Publishing the completed prefix now and resuming at the retirement frontier composes exactly with a later full dump, provided duplicate ids report the same snapshot rows.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false

open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement





theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement.FrontierResumeOrderedOutput.Goal := by
  intro old new start count hc
  induction count generalizing start with
  | zero => simp [emit, readyIds]
  | succ count ih =>
      by_cases h : (lookup old start).isSome = true
      · obtain ⟨rows, hrows⟩ := Option.isSome_iff_exists.mp h
        have happ := lookup_append_of_isSome old new start h
        have hrows' : lookup (old ++ new) start = some rows := by rw [happ, hrows]
        have hc' : consistent (old ++ new) := hc
        unfold emit
        rw [readyIds_cons old start count h, readyIds_cons (old ++ new) start count (by simp [hrows'])]
        simp [hrows, hrows']
        have hle : (readyIds old (start + 1) count).length ≤ count := readyIds_length_le old (start + 1) count
        have ih' := ih (start + 1)
        unfold emit at ih'
        rw [show start + ((readyIds old (start + 1) count).length + 1) =
            start + 1 + (readyIds old (start + 1) count).length by omega]
        exact ih'
      · have hnil := readyIds_nil_of_none old start (count + 1) (by simpa [h])
        simp [emit, hnil]
end TinylambOpt.ResearchProofs.ResourcePolicies.MorselRetirement.Goal_FrontierResumeOrderedOutput
