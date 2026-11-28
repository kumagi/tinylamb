import TinylambOpt.ResearchProofs.SharedPairs.Pair_3864f62e4a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_e3aa1f4bc0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_e1752afaa2
import TinylambOpt.ResearchGoals.JitKernels.DeltaLaneScan

/-!
The sum of a decoded delta column equals the base replicated by the row count
plus a triangular weighting of the deltas: each delta `ds[i]` contributes to
exactly the `length - i` rows at or after it, so
`(values b ds).sum = (ds.length : Int) * b + weighted ds`. SUM over a scanned
delta run may therefore be fused with decoding using per-lane reverse-ordinal
weights, with no row-by-row accumulation.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.DeltaLaneScan_TriangularDeltaSum
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3864f62e4a.V1 (values_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e3aa1f4bc0.V1 (map_congr' zipIdx_head zipIdx_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e1752afaa2.V1 (scanl_head)
open TinylambOpt.ResearchGoals.JitKernels.DeltaLaneScan






private theorem weighted_cons (d : Int) (t : List Int) :
    weighted (d::t) = ((t.length : Int) + 1) * d + weighted t := by
  unfold weighted
  rw [zipIdx_head]
  have hmerge : List.map (fun x : Int × Nat => match x with | (v, i) => v * ((List.length (d :: t) - i : Nat) : Int))
      (List.map (fun p : Int × Nat => (p.1, p.2 + 1)) (List.zipIdx t))
      = List.map (fun p : Int × Nat => p.1 * ((List.length (d :: t) - (p.2 + 1) : Nat) : Int))
        (List.zipIdx t) := by
    rw [List.map_map]
    refine map_congr' _ _ _ ?_
    intro x _
    obtain ⟨v, j⟩ := x
    simp
  rw [List.map_cons, hmerge, List.sum_cons]
  have hlen : ((d :: t).length : Nat) = t.length + 1 := rfl
  rw [hlen]
  have htail : List.map (fun p : Int × Nat => p.1 * ((t.length + 1 - (p.2 + 1) : Nat) : Int))
      (List.zipIdx t)
      = List.map (fun x : Int × Nat => match x with | (v, i) => v * ((List.length t - i : Nat) : Int))
        (List.zipIdx t) := by
    refine map_congr' _ _ _ ?_
    intro x hx
    obtain ⟨v, i⟩ := x
    simp [Nat.succ_sub_succ]
  rw [htail]
  simp [Int.mul_comm]

theorem sound : TriangularDeltaSum.Goal := by
  intro b ds
  induction ds generalizing b with
  | nil => simp [values, weighted]
  | cons d t ih =>
      rw [values_cons, List.sum_cons, ih, weighted_cons]
      have hL : (((d :: t).length : Nat) : Int) = (t.length : Int) + 1 := by simp
      rw [hL, Int.mul_add]
      have h1 : ((t.length : Int) + 1) * d = (t.length : Int) * d + d := by
        rw [Int.add_mul, Int.one_mul]
      have h2 : ((t.length : Int) + 1) * b = (t.length : Int) * b + b := by
        rw [Int.add_mul, Int.one_mul]
      rw [h1, h2]
      omega

end TinylambOpt.ResearchProofs.JitKernels.DeltaLaneScan_TriangularDeltaSum
