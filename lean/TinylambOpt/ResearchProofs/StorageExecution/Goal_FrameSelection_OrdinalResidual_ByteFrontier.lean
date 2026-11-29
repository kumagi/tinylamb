import TinylambOpt.ResearchProofs.SharedPairs.Pair_56f2bac0ec
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5c19ac39db
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_95949caac2
import TinylambOpt.ResearchProofs.SharedPairs.Sig_496cb12056

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `OrdinalResidual.ByteFrontier` — Use the actual codec and raw fallback in the
  size/seek optimum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_OrdinalResidual_ByteFrontier
open TinylambOpt.ResearchProofs.SharedPairs.Sig_496cb12056.V1 (plan_mem_parts plan_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_56f2bac0ec.V1 (charge_append dpStep exists_eq_min_getD foldl_range_suffixAt min?_eq_some_getD_of_mem_nat min?_getD_le_mem_nat seg seg_shift suffixAt suffixAt_get suffixAt_size)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_95949caac2.V1 (forIn_yield_eq_foldl)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5c19ac39db.V1 (intervalEdge intervalEdge_shift mergeSort_head_min objective objective_cons parts_decompose parts_flatten parts_ne_nil parts_prepend)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual

/-! The plan is a minimum of the very objective priced by the dynamic program,
so the byte frontier identity holds for every writer (in particular the
ordinal-residual bit-packed writer). -/











/-! Dynamic-programming facade: `seg n off edge` is the optimal suffix cost. -/








private theorem boundaryCost_eq_seg (n : Nat) (edge : Nat → Nat → Nat) :
    boundaryCost n edge = seg n 0 edge := by
  unfold boundaryCost
  change (Id.run (forIn (List.range n) #[0] fun done suffix =>
    pure (ForInStep.yield (dpStep edge n suffix done)))).back?.getD 0 = seg n 0 edge
  rw [forIn_yield_eq_foldl, foldl_range_suffixAt]
  rw [Array.back?_eq_getElem?, suffixAt_size, Nat.add_sub_cancel]
  rw [suffixAt_get edge n n (Nat.le_refl n) n (Nat.le_refl n)]
  simp







private theorem seg_interval_drop (f : Writer) (fee price : Nat) (xs : List Nat)
    (n k : Nat) :
    seg n k (intervalEdge f fee price xs) =
      seg n 0 (intervalEdge f fee price (xs.drop k)) := by
  rw [seg_shift, intervalEdge_shift]

/-! The dynamic program equals the minimum of the plan objective over `parts`. -/

private theorem seg_lower (f : Writer) (fee price : Nat) :
    ∀ n, ∀ xs : List Nat, xs.length = n →
      ∀ ps ∈ parts xs,
        seg n 0 (intervalEdge f fee price xs) ≤ objective f fee price ps := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro xs hlen ps hps
      cases n with
      | zero =>
          have hnil : xs = [] := by
            apply List.length_eq_zero_iff.mp
            simpa using hlen
          subst xs
          simp [parts] at hps
          subst ps
          simp [seg, objective]
      | succ m =>
          cases xs with
          | nil => simp at hlen
          | cons x xs' =>
              obtain ⟨k, hkpos, hklen, tail, hrfl, htail⟩ :=
                parts_decompose (x :: xs') (by simp) ps hps
              subst ps
              let ys : List Nat := (x :: xs').drop k
              have hyslen : ys.length = m + 1 - k := by
                dsimp [ys]
                rw [List.length_drop, hlen]
              have hlt : m + 1 - k < m + 1 := by omega
              have ihys : seg (m + 1 - k) 0 (intervalEdge f fee price ys) ≤
                  objective f fee price tail := ih (m + 1 - k) hlt ys hyslen tail htail
              let edge := intervalEdge f fee price (x :: xs')
              have hkmem : k - 1 ∈ List.range (m + 1) := by
                simp [List.mem_range]
                omega
              have hoptmem : edge 0 ((k - 1) + 1) + seg (m - (k - 1)) ((k - 1) + 1) edge ∈
                  (List.range (m + 1)).map (fun d =>
                    edge 0 (d + 1) + seg (m - d) (d + 1) edge) := by
                exact List.mem_map.mpr ⟨k - 1, hkmem, rfl⟩
              have hunfold : seg (m + 1) 0 edge =
                  ((List.range (m + 1)).map (fun d =>
                    edge 0 (d + 1) + seg (m - d) (d + 1) edge)).min?.getD 0 := by
                simp [seg]
              have hsegle : seg (m + 1) 0 edge ≤
                  edge 0 ((k - 1) + 1) + seg (m - (k - 1)) ((k - 1) + 1) edge := by
                rw [hunfold]
                exact min?_getD_le_mem_nat _ _ hoptmem
              have heqk : (k - 1) + 1 = k := by omega
              have hrest : m - (k - 1) = m + 1 - k := by omega
              have hsegle' : seg (m + 1) 0 edge ≤ edge 0 k + seg (m + 1 - k) k edge := by
                rw [heqk, hrest] at hsegle
                exact hsegle
              have hsegdrop : seg (m + 1 - k) k edge =
                  seg (m + 1 - k) 0 (intervalEdge f fee price ys) := by
                dsimp [edge, ys]
                exact seg_interval_drop f fee price (x :: xs') (m + 1 - k) k
              have hedge0 : edge 0 k =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 := by
                simp [edge, intervalEdge]
              have hobj : objective f fee price ((x :: xs').take k :: tail) =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 +
                    objective f fee price tail :=
                objective_cons f fee price (x :: xs') k tail hklen
              change seg (m + 1) 0 edge ≤ objective f fee price ((x :: xs').take k :: tail)
              rw [hsegdrop, hedge0] at hsegle'
              rw [hobj]
              omega

private theorem seg_achieved (f : Writer) (fee price : Nat) :
    ∀ n, ∀ xs : List Nat, xs.length = n →
      ∃ ps ∈ parts xs, objective f fee price ps = seg n 0 (intervalEdge f fee price xs) := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro xs hlen
      cases n with
      | zero =>
          have hnil : xs = [] := by
            apply List.length_eq_zero_iff.mp
            simpa using hlen
          subst xs
          refine ⟨[], by simp [parts], ?_⟩
          simp [seg, objective, charge, seekWork]
      | succ m =>
          cases xs with
          | nil => simp at hlen
          | cons x xs' =>
              let edge := intervalEdge f fee price (x :: xs')
              let opts := (List.range (m + 1)).map (fun d =>
                edge 0 (d + 1) + seg (m - d) (d + 1) edge)
              have hopts_ne : opts ≠ [] := by simp [opts]
              obtain ⟨v, hv_mem, hv_eq⟩ := exists_eq_min_getD opts hopts_ne
              rcases List.mem_map.mp hv_mem with ⟨d, hdmem, hv_val⟩
              have hdlt : d < m + 1 := by simpa [List.mem_range] using hdmem
              let k := d + 1
              have hkpos : 0 < k := by dsimp [k]; omega
              have hklen : k ≤ (x :: xs').length := by
                dsimp [k]
                simp only [List.length_cons] at hlen
                omega
              let ys : List Nat := (x :: xs').drop k
              have hyslen : ys.length = m + 1 - k := by
                dsimp [ys]
                rw [List.length_drop, hlen]
              obtain ⟨tail, htail, htail_eq⟩ := ih (m + 1 - k) (by omega) ys hyslen
              have hps_mem : (x :: xs').take k :: tail ∈ parts (x :: xs') :=
                parts_prepend (x :: xs') k tail hkpos hklen htail
              refine ⟨(x :: xs').take k :: tail, hps_mem, ?_⟩
              have hobj : objective f fee price ((x :: xs').take k :: tail) =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 +
                    objective f fee price tail :=
                objective_cons f fee price (x :: xs') k tail hklen
              have hedge0 : edge 0 k =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 := by
                simp [edge, intervalEdge]
              have hsegdrop : seg (m + 1 - k) k edge =
                  seg (m + 1 - k) 0 (intervalEdge f fee price ys) := by
                dsimp [edge, ys]
                exact seg_interval_drop f fee price (x :: xs') (m + 1 - k) k
              have hunfold : seg (m + 1) 0 edge = opts.min?.getD 0 := by
                simp [seg, opts]
              rw [hunfold, ← hv_eq, ← hv_val]
              have hdk : d + 1 = k := rfl
              have hmd : m - d = m + 1 - k := by
                dsimp [k]
                omega
              rw [hdk, hmd]
              rw [hobj, ← hedge0, hsegdrop, ← htail_eq]

theorem sound_ByteFrontier : OrdinalResidual.ByteFrontier.Goal := by
  intro xs fee price ps _hadm hps
  let f : Writer := OrdinalResidual.write
  let pick := plan f fee price xs
  let obj := objective f fee price
  change quotedOptimum f fee price xs = obj pick ∧
    quotedOptimum f fee price xs ≤ obj ps
  have hq0 : quotedOptimum f fee price xs =
      boundaryCost xs.length (intervalEdge f fee price xs) := by
    rfl
  have hq1 : boundaryCost xs.length (intervalEdge f fee price xs) =
      seg xs.length 0 (intervalEdge f fee price xs) :=
    boundaryCost_eq_seg xs.length (intervalEdge f fee price xs)
  have hq : quotedOptimum f fee price xs =
      seg xs.length 0 (intervalEdge f fee price xs) := hq0.trans hq1
  have hlower_pick : seg xs.length 0 (intervalEdge f fee price xs) ≤ obj pick :=
    seg_lower f fee price xs.length xs rfl pick (plan_mem_parts f fee price xs)
  obtain ⟨p0, hp0mem, hp0eq⟩ := seg_achieved f fee price xs.length xs rfl
  have hp0eq' : obj p0 = seg xs.length 0 (intervalEdge f fee price xs) := by
    simpa [obj] using hp0eq
  have hmin : obj pick ≤ obj p0 := plan_min f fee price xs p0 hp0mem
  have hupper : obj pick ≤ seg xs.length 0 (intervalEdge f fee price xs) := by
    rw [hp0eq'] at hmin
    exact hmin
  have heq : quotedOptimum f fee price xs = obj pick := by
    rw [hq]
    omega
  have hlower_ps : quotedOptimum f fee price xs ≤ obj ps := by
    rw [hq]
    exact seg_lower f fee price xs.length xs rfl ps hps
  exact ⟨heq, hlower_ps⟩

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_OrdinalResidual_ByteFrontier
