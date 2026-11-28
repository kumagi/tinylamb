import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8f5e44f8e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5c19ac39db
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_95949caac2

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `MinimumDelta.ByteFrontier` — Use the actual codec and raw fallback in the size/seek
  optimum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_ByteFrontier
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8f5e44f8e.V1 (dpStep foldl_range_suffixAt le_min?_of_all map_ne_nil min?_le_of_mem min?_some_of_ne_nil min?_witness seg seg_shift suffixAt suffixAt_get suffixAt_size)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_95949caac2.V1 (forIn_yield_eq_foldl)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5c19ac39db.V1 (intervalEdge intervalEdge_shift mergeSort_head_min objective objective_cons parts_flatten parts_ne_nil parts_prepend)

open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta





private theorem plan_mem_parts (f : Writer) (fee price : Nat) (xs : List Nat) :
    plan f fee price xs ∈ parts xs := by
  let le := fun a b => decide (objective f fee price a ≤ objective f fee price b)
  change ((parts xs).mergeSort le).head?.getD [] ∈ parts xs
  cases hm : (parts xs).mergeSort le with
  | nil =>
      have hlen := List.length_mergeSort (parts xs) (le := le)
      rw [hm] at hlen
      exact (parts_ne_nil xs (List.length_eq_zero_iff.mp hlen.symm)).elim
  | cons a t =>
      change a ∈ parts xs
      have hmem : a ∈ (parts xs).mergeSort le := by
        rw [hm]
        exact List.mem_cons_self
      exact List.mem_mergeSort.mp hmem

private theorem plan_min (f : Writer) (fee price : Nat) (xs : List Nat) (ps : List (List Nat))
    (hps : ps ∈ parts xs) :
    objective f fee price (plan f fee price xs) ≤ objective f fee price ps := by
  let le := fun a b => decide (objective f fee price a ≤ objective f fee price b)
  have htrans : ∀ a b c : List (List Nat), le a b = true → le b c = true → le a c = true := by
    intro a b c hab hbc
    exact decide_eq_true (Nat.le_trans (of_decide_eq_true hab) (of_decide_eq_true hbc))
  have htotal : ∀ a b : List (List Nat), (le a b || le b a) = true := by
    intro a b
    by_cases h : objective f fee price a ≤ objective f fee price b
    · simp [le, h]
    · have h' : objective f fee price b ≤ objective f fee price a := Nat.le_of_not_ge h
      simp [le, h, h']
  have hne : (parts xs).mergeSort le ≠ [] := by
    intro hm
    have hlen := List.length_mergeSort (parts xs) (le := le)
    rw [hm] at hlen
    exact parts_ne_nil xs (List.length_eq_zero_iff.mp hlen.symm)
  cases hm : (parts xs).mergeSort le with
  | nil => exact (hne hm).elim
  | cons a t =>
      have hle := mergeSort_head_min le htrans htotal hm ps hps
      have hnat : objective f fee price a ≤ objective f fee price ps :=
        of_decide_eq_true hle
      change objective f fee price (((parts xs).mergeSort le).head?.getD []) ≤
        objective f fee price ps
      rw [hm]
      exact hnat

private theorem parts_decompose (xs : List Nat) (hxs : xs ≠ []) (ps : List (List Nat))
    (h : ps ∈ parts xs) :
    ∃ k, 0 < k ∧ k ≤ xs.length ∧ ∃ tail,
      ps = xs.take k :: tail ∧ tail ∈ parts (xs.drop k) := by
  induction xs generalizing ps with
  | nil => exact (hxs rfl).elim
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨ps', hps', hmem⟩
      cases ps' with
      | nil =>
          have hxsnil : xs = [] := by simpa using parts_flatten xs [] hps'
          subst xs
          dsimp only at hmem
          have hsing : ps = [[x]] := by simpa using hmem
          subst ps
          exact ⟨1, by decide, by simp, [], by simp,
            by change ([] : List (List Nat)) ∈ [[]]; simp⟩
      | cons a rest =>
          have hxsne : xs ≠ [] := by
            intro hnil
            subst xs
            simp [parts] at hps'
          have hcases : ps = [x] :: a :: rest ∨ ps = (x :: a) :: rest := by
            simpa only [List.mem_cons, List.not_mem_nil, or_false] using hmem
          rcases hcases with rfl | rfl
          · exact ⟨1, by decide, by simp, a :: rest, by simp, hps'⟩
          · obtain ⟨k, hk, hklen, tail, hps, htail⟩ := ih hxsne (a :: rest) hps'
            have hcons : a :: rest = xs.take k :: tail := hps
            have ha : a = xs.take k := (List.cons.inj hcons).1
            have hrt : rest = tail := (List.cons.inj hcons).2
            subst a
            subst tail
            refine ⟨k + 1, by omega, by simp only [List.length_cons]; omega,
              rest, ?_, htail⟩
            simp [List.take_succ_cons]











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






private def minCost (f : Writer) (fee price : Nat) (xs : List Nat) : Nat :=
  ((parts xs).map (objective f fee price)).min?.getD 0

private theorem minCost_le_of_mem (f : Writer) (fee price : Nat) (xs : List Nat)
    (ps : List (List Nat)) (hps : ps ∈ parts xs) :
    minCost f fee price xs ≤ objective f fee price ps := by
  unfold minCost
  apply min?_le_of_mem
  exact List.mem_map.mpr ⟨ps, hps, rfl⟩

private theorem le_minCost_of_all (f : Writer) (fee price : Nat) (xs : List Nat)
    (c : Nat) (hall : ∀ ps ∈ parts xs, c ≤ objective f fee price ps) :
    c ≤ minCost f fee price xs := by
  unfold minCost
  apply le_min?_of_all
  · exact map_ne_nil _ _ (parts_ne_nil xs)
  · intro x hx
    rcases List.mem_map.mp hx with ⟨ps, hps, rfl⟩
    exact hall ps hps

private theorem intervalEdge_zero (f : Writer) (fee price : Nat) (ys : List Nat) (k : Nat) :
    intervalEdge f fee price ys 0 k = fee + chosen f (ys.take k) + price * k ^ 2 := by
  simp [intervalEdge]

private theorem objective_singleton (f : Writer) (fee price : Nat) (p : List Nat) :
    objective f fee price [p] = fee + chosen f p + price * p.length ^ 2 := by
  simp [objective, charge, seekWork]

private theorem minCost_cons (f : Writer) (fee price : Nat) (x : Nat) (xs : List Nat) :
    minCost f fee price (x :: xs) =
      ((List.range (xs.length + 1)).map (fun d =>
        intervalEdge f fee price (x :: xs) 0 (d + 1) +
          minCost f fee price (xs.drop d))).min?.getD 0 := by
  let ys := x :: xs
  let opts := (List.range (xs.length + 1)).map (fun d =>
        intervalEdge f fee price ys 0 (d + 1) + minCost f fee price (xs.drop d))
  have hopts_ne : opts ≠ [] := by
    simp [opts]
  apply Nat.le_antisymm
  · apply le_min?_of_all opts (minCost f fee price ys) hopts_ne
    intro o ho
    rcases List.mem_map.mp ho with ⟨d, hdmem, rfl⟩
    have hdle : d ≤ xs.length := by
      simp [List.mem_range] at hdmem
      omega
    let L := (parts (xs.drop d)).map (objective f fee price)
    have hLne : L ≠ [] := by
      intro hnil
      have hpn := parts_ne_nil (xs.drop d)
      rcases hparts : parts (xs.drop d) with _ | ⟨p, ps⟩
      · contradiction
      · simp [L, hparts] at hnil
    obtain ⟨t, htmem, htmin⟩ := min?_witness L hLne
    rcases List.mem_map.mp htmem with ⟨tail, htailparts, htval⟩
    have hmc : minCost f fee price (xs.drop d) = t := by
      change L.min?.getD 0 = t
      exact htmin
    rw [← htval] at hmc
    have htail_drop : tail ∈ parts (ys.drop (d + 1)) := by
      simpa [ys, List.drop_succ_cons] using htailparts
    have hps : ys.take (d + 1) :: tail ∈ parts ys :=
      parts_prepend ys (d + 1) tail (by omega) (by simp [ys]; omega) htail_drop
    have hle := minCost_le_of_mem f fee price ys (ys.take (d + 1) :: tail) hps
    rw [objective_cons f fee price ys (d + 1) tail (by simp [ys]; omega)] at hle
    rw [← hmc] at hle
    have hedge := intervalEdge_zero f fee price ys (d + 1)
    omega
  · apply le_min?_of_all ((parts ys).map (objective f fee price)) (opts.min?.getD 0)
      (map_ne_nil _ _ (parts_ne_nil ys))
    intro c hc
    rcases List.mem_map.mp hc with ⟨ps, hps, rfl⟩
    rcases parts_decompose ys (by simp [ys]) ps hps with
      ⟨k, hkpos, hklen, tail, hps_eq, htail⟩
    subst ps
    let d := k - 1
    have hdle : d ≤ xs.length := by
      dsimp [d]
      simp [ys] at hklen
      omega
    have hdmem : d ∈ List.range (xs.length + 1) := by
      simp [List.mem_range]
      omega
    have hdopt := min?_le_of_mem opts
      (intervalEdge f fee price ys 0 (d + 1) + minCost f fee price (xs.drop d))
      (List.mem_map.mpr ⟨d, hdmem, rfl⟩)
    have hopt_le : opts.min?.getD 0 ≤
        intervalEdge f fee price ys 0 k + minCost f fee price (ys.drop k) := by
      dsimp [d] at hdopt
      have hsucc : k - 1 + 1 = k := Nat.sub_add_cancel hkpos
      have hdrop : xs.drop (k - 1) = ys.drop k := by
        cases k with
        | zero => omega
        | succ k' => simp [ys, List.drop_succ_cons]
      rw [hsucc, hdrop] at hdopt
      exact hdopt
    have hmc_le : minCost f fee price (ys.drop k) ≤ objective f fee price tail :=
      minCost_le_of_mem f fee price (ys.drop k) tail htail
    have hedge := intervalEdge_zero f fee price ys k
    have hobj := objective_cons f fee price ys k tail hklen
    omega

private theorem seg_eq_minCost (f : Writer) (fee price : Nat) :
    ∀ (xs : List Nat) (off : Nat), off ≤ xs.length →
      seg (xs.length - off) off (intervalEdge f fee price xs) =
        minCost f fee price (xs.drop off) := by
  intro xs
  induction xs with
  | nil =>
      intro off hoff
      have hoff0 : off ≤ 0 := by simpa using hoff
      have : off = 0 := Nat.eq_zero_of_le_zero hoff0
      subst off
      simp [seg, minCost, parts, objective, charge, seekWork]
  | cons x xs ih =>
      intro off hoff
      cases off with
      | zero =>
          calc
            seg (xs.length + 1) 0 (intervalEdge f fee price (x :: xs))
                = ((List.range (xs.length + 1)).map (fun d =>
                    intervalEdge f fee price (x :: xs) 0 (d + 1) +
                      minCost f fee price (xs.drop d))).min?.getD 0 := by
                    unfold seg
                    simp only [Nat.zero_add]
                    congr 2
                    apply List.map_congr_left
                    intro d hd
                    have hdle : d ≤ xs.length := by
                      simp [List.mem_range] at hd
                      omega
                    have h1 : seg (xs.length - d) (d + 1)
                          (intervalEdge f fee price (x :: xs)) =
                        seg (xs.length - d) 0 (intervalEdge f fee price (xs.drop d)) := by
                      have hs := seg_interval_drop f fee price (x :: xs) (xs.length - d) (d + 1)
                      simpa [List.drop_succ_cons] using hs
                    have h2 : seg (xs.length - d) d (intervalEdge f fee price xs) =
                        seg (xs.length - d) 0 (intervalEdge f fee price (xs.drop d)) :=
                      seg_interval_drop f fee price xs (xs.length - d) d
                    rw [h1, ← h2, ih d hdle]
            _ = minCost f fee price (x :: xs) := (minCost_cons f fee price x xs).symm
      | succ off' =>
          simp only [List.length_cons] at hoff ⊢
          have hoff' : off' ≤ xs.length := by omega
          have hsub : xs.length + 1 - (off' + 1) = xs.length - off' := by omega
          rw [hsub]
          have h1 : seg (xs.length - off') (off' + 1)
                (intervalEdge f fee price (x :: xs)) =
              seg (xs.length - off') 0 (intervalEdge f fee price (xs.drop off')) := by
            have hs := seg_interval_drop f fee price (x :: xs) (xs.length - off') (off' + 1)
            simpa [List.drop_succ_cons] using hs
          have h2 : seg (xs.length - off') off' (intervalEdge f fee price xs) =
              seg (xs.length - off') 0 (intervalEdge f fee price (xs.drop off')) :=
            seg_interval_drop f fee price xs (xs.length - off') off'
          rw [h1, ← h2]
          simpa [List.drop_succ_cons] using ih off' hoff'

theorem sound_ByteFrontier : MinimumDelta.ByteFrontier.Goal := by
  intro xs fee price ps hadm hps
  by_cases hxnil : xs = []
  · subst xs
    have hp : plan write fee price [] = [] := by
      simp [plan, parts, List.mergeSort_singleton]
    simp [quotedOptimum, boundaryCost, hp, charge, seekWork] at hps ⊢
  · have hq : quotedOptimum write fee price xs = minCost write fee price xs := by
      unfold quotedOptimum
      change boundaryCost xs.length (intervalEdge write fee price xs) =
        minCost write fee price xs
      rw [boundaryCost_eq_seg]
      simpa using seg_eq_minCost write fee price xs 0 (by omega)
    have hpmem : plan write fee price xs ∈ parts xs := plan_mem_parts write fee price xs
    have hmin_le_pick : minCost write fee price xs ≤
        objective write fee price (plan write fee price xs) :=
      minCost_le_of_mem write fee price xs (plan write fee price xs) hpmem
    have hpick_le_min : objective write fee price (plan write fee price xs) ≤
        minCost write fee price xs :=
      le_minCost_of_all write fee price xs _ (fun q hq' =>
        plan_min write fee price xs q hq')
    constructor
    · change quotedOptimum write fee price xs =
        charge write fee (plan write fee price xs) + price * seekWork (plan write fee price xs)
      rw [hq]
      change minCost write fee price xs = objective write fee price (plan write fee price xs)
      exact Nat.le_antisymm hmin_le_pick hpick_le_min
    · change quotedOptimum write fee price xs ≤
        charge write fee ps + price * seekWork ps
      rw [hq]
      change minCost write fee price xs ≤ objective write fee price ps
      exact minCost_le_of_mem write fee price xs ps hps

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_ByteFrontier
