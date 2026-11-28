import TinylambOpt.ResearchProofs.SharedPairs.Pair_83ef4bbf26
import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `ConstantExceptions.ParallelEncode` — Independent workers may force a boundary;
  global optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_ConstantExceptions_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_83ef4bbf26.V1 (plan_mem_parts plan_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (mergeSort_head_min objective parts_ne_nil)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.ConstantExceptions






-- Appending two partitions of consecutive lists is a partition of the concatenation.
private theorem parts_append {a b : List Nat} {pa pb : List (List Nat)}
    (ha : pa ∈ parts a) (hb : pb ∈ parts b) : pa ++ pb ∈ parts (a ++ b) := by
  induction a generalizing pa with
  | nil =>
      have hpa : pa = [] := by simpa [parts] using ha
      subst pa
      simpa using hb
  | cons x xs ih =>
      simp only [parts] at ha ⊢
      rcases List.mem_flatMap.mp ha with ⟨ps, hps, hstep⟩
      cases hpsnil : ps with
      | nil =>
          have hpa : pa = [[x]] := by simpa [hpsnil] using hstep
          subst pa
          have hpbparts : pb ∈ parts (xs ++ b) := by
            simpa [hpsnil] using ih (pa := []) (by simpa [hpsnil] using hps)
          apply List.mem_flatMap.mpr
          refine ⟨pb, hpbparts, ?_⟩
          cases pb with
          | nil => simp
          | cons q rest => simp
      | cons q rest =>
          simp only [hpsnil] at hps hstep
          have hps'parts : (q :: rest) ++ pb ∈ parts (xs ++ b) := ih hps
          apply List.mem_flatMap.mpr
          refine ⟨(q :: rest) ++ pb, hps'parts, ?_⟩
          rcases List.mem_cons.mp hstep with hpa | hpa
          · have hpa' : pa = [x] :: q :: rest := by simpa using hpa
            subst pa
            cases pb with
            | nil => simp
            | cons r rs => simp
          · have hpa' : pa = (x :: q) :: rest := by simpa using hpa
            subst pa
            cases pb with
            | nil => simp
            | cons r rs => simp

-- The optimal charge of a concatenation is at most the sum of the optimal charges.
theorem sound_ParallelEncode : ConstantExceptions.ParallelEncode.Goal := by
  intro a b fee
  let pa := plan write fee 0 a
  let pb := plan write fee 0 b
  have hmem : pa ++ pb ∈ parts (a ++ b) :=
    parts_append (plan_mem_parts write fee 0 a) (plan_mem_parts write fee 0 b)
  have hmin : objective write fee 0 (plan write fee 0 (a ++ b)) ≤
      objective write fee 0 (pa ++ pb) :=
    plan_min write fee 0 (a ++ b) (pa ++ pb) hmem
  change charge write fee (plan write fee 0 (a ++ b)) ≤
    charge write fee (plan write fee 0 a) + charge write fee (plan write fee 0 b)
  dsimp [pa, pb] at hmin ⊢
  simp only [objective] at hmin
  simp at hmin
  simpa [charge, List.map_append] using hmin

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_ConstantExceptions_ParallelEncode
