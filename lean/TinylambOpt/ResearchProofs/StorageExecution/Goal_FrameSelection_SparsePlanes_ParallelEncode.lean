import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_7a28641168

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SparsePlanes.ParallelEncode` — Independent workers may force a boundary; global
  optimum is bounded by the sum of their plans.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_ParallelEncode
open TinylambOpt.ResearchProofs.SharedPairs.Sig_7a28641168.V1 (mergeSort_head_min objective parts_ne_nil plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes

-- Joining two partitions of adjacent chunks gives a partition of the concatenation.
private theorem parts_append (a b : List Nat) (pa pb : List (List Nat))
    (ha : pa ∈ parts a) (hb : pb ∈ parts b) : pa ++ pb ∈ parts (a ++ b) := by
  induction a generalizing pa with
  | nil =>
      simp [parts] at ha
      subst pa
      simpa using hb
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at ha
      rcases ha with ⟨ps', hps', hmem⟩
      have hrec : ps' ++ pb ∈ parts (xs ++ b) := ih ps' hps'
      rw [List.cons_append, parts]
      cases ps' with
      | nil =>
          dsimp only at hmem
          have hsing : pa = [[x]] := by simpa using hmem
          subst pa
          simp only [List.nil_append, List.cons_append]
          cases pb with
          | nil =>
              exact List.mem_flatMap.mpr ⟨[], by simpa using hrec, by simp⟩
          | cons b1 brest =>
              exact List.mem_flatMap.mpr ⟨b1 :: brest, by simpa using hrec, by simp⟩
      | cons a1 rest =>
          have hmem' : pa = [x] :: a1 :: rest ∨ pa = (x :: a1) :: rest := by
            simpa only [List.mem_cons, List.not_mem_nil, or_false] using hmem
          rcases hmem' with rfl | rfl
          · cases pb with
            | nil =>
                simp only [List.append_nil]
                exact List.mem_flatMap.mpr ⟨a1 :: rest, by simpa using hrec, by simp⟩
            | cons b1 brest =>
                simp only [List.cons_append]
                exact List.mem_flatMap.mpr ⟨a1 :: (rest ++ b1 :: brest), hrec, by simp⟩
          · cases pb with
            | nil =>
                simp only [List.append_nil]
                exact List.mem_flatMap.mpr ⟨a1 :: rest, by simpa using hrec, by simp⟩
            | cons b1 brest =>
                simp only [List.cons_append]
                exact List.mem_flatMap.mpr ⟨a1 :: (rest ++ b1 :: brest), hrec, by simp⟩

private theorem charge_append (f : Writer) (fee : Nat) (ps qs : List (List Nat)) :
    charge f fee (ps ++ qs) = charge f fee ps + charge f fee qs := by
  unfold charge
  simp [List.map_append, List.sum_append]




-- The head of the sorted partition list is an optimum (the cost order is total).


-- Concatenating the two independent optimal plans is a valid plan for the
-- whole stream, so the global optimum cannot cost more than their sum.
theorem sound_ParallelEncode : SparsePlanes.ParallelEncode.Goal := by
  unfold SparsePlanes.ParallelEncode.Goal parallelEncode
  intro a b fee
  have hp := plan_min write fee 0 (a ++ b) (plan write fee 0 a ++ plan write fee 0 b)
    (parts_append a b _ _ (plan_mem_parts write fee 0 a) (plan_mem_parts write fee 0 b))
  simpa [objective, charge_append, Nat.zero_mul, Nat.add_zero] using hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_ParallelEncode
