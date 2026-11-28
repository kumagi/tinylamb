import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a44718be5
import TinylambOpt.ResearchGoals.Atlas.ExecutorResources
import TinylambOpt.ResearchProofs.SharedPairs.Sig_fe569bac2f

/-!
SQL operators may batch or defer work under the modeled memory and resource ownership
conditions.

Proved

- `LaneCompaction.MaskCompose` — `∀ (v : List Int) m second, m.length = v.length →
  second.length = m.count true → pack second (pack m v) = pack ((recover m
  second).map (·.getD false)) v`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_LaneCompaction_MaskCompose
open TinylambOpt.ResearchProofs.SharedPairs.Sig_fe569bac2f.V1 (countTakeCons getElemAppendAdd packConsFalse packConsTrue recoverConsFalse recoverConsTrue recoverEqFrom recoverFromAppend recoverFromCons zipIdxShift zipIdxShiftOne)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a44718be5.V1 (recoverFrom)

open TinylambOpt.ResearchGoals.Atlas.ExecutorResources
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.LaneCompaction













theorem sound_LaneCompaction_MaskCompose : LaneCompaction.MaskCompose.Goal := by
  intro v m second hlen hsecond
  induction m generalizing v second with
  | nil =>
      cases v with
      | nil =>
          cases second with
          | nil => simp [pack, recover]
          | cons b bs => simp at hsecond
      | cons x xs => simp at hlen
  | cons ok m ih =>
      cases v with
      | nil => simp at hlen
      | cons x v' =>
          have hv : m.length = v'.length := by simpa using hlen
          cases ok
          · have hs : second.length = m.count true := by simpa using hsecond
            rw [packConsFalse, recoverConsFalse]
            simp [packConsFalse]
            exact ih v' second hv hs
          · cases second with
            | nil => simp at hsecond
            | cons b second' =>
                have hs : second'.length = m.count true := by simpa using hsecond
                rw [packConsTrue, recoverConsTrue]
                simp
                cases b
                · simp [packConsFalse]
                  exact ih v' second' hv hs
                · simp [packConsTrue]
                  exact ih v' second' hv hs

end TinylambOpt.ResearchProofs.Atlas.Goal_LaneCompaction_MaskCompose
