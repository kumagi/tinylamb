import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `BestFrame.PrefixDrawdown` — `∀ x, measure x = Drawdown.measure ((0::prefs
  x).reverse)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_BestFrame_PrefixDrawdown
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (cart_cons cart_singleton flatMap_map flatMap_range_succ le_max0_of_mem max0_cons max0_le max0_nonneg max0_perm pairs_append_perm pairs_cons pairs_map pairs_nil pairs_reverse_perm pairs_singleton prefs_cons range_map_succ windows_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-! Brute-force sanity check on all series of length <= 4 over [-3, 3]. -/
#eval do
  let vals : List Int := [-3, -2, -1, 0, 1, 2, 3]
  let rec lists : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => lists n ++ vals.flatMap (fun a => (lists n).map (fun xs => a :: xs))
  pure ((lists 4).filter (fun x : Series =>
    BestFrame.measure x != Drawdown.measure ((0 :: prefs x).reverse)) |>.length)

/-! ### List algebra: range, zipIdx, pairs, windows, prefs -/









private theorem map_add_sub (a : Int) (l : List Int) :
    (l.map (fun s => a + s)).map (fun b : Int => b - a) = l := by
  induction l with
  | nil => rfl
  | cons b bs ih => simp [ih]; omega

private theorem pairs_head_sub (a : Int) (ys : Series) :
    (ys.map (fun b : Int => (a, b))).map (fun p : Int × Int => p.2 - p.1) =
      ys.map (fun b : Int => b - a) := by
  induction ys with
  | nil => rfl
  | cons b bs ih => simp [ih]



private theorem wsums_cons (a : Int) (xs : Series) :
    (windows (a :: xs)).map List.sum =
      (a :: (prefs xs).map (fun s => a + s)) ++ (windows xs).map List.sum := by
  rw [windows_cons, List.map_append]
  apply congrArg (fun l => l ++ (windows xs).map List.sum)
  rw [range_map_succ]
  simp [List.take_succ_cons, prefs, List.map_map]

private theorem pairs_z_map (y : Series) :
    (pairs (0 :: y)).map (fun p : Int × Int => p.2 - p.1) =
      y ++ (pairs y).map (fun p : Int × Int => p.2 - p.1) := by
  rw [pairs_cons, List.map_append]
  have hfirst : (y.map (fun b : Int => (0, b))).map
      (fun p : Int × Int => p.2 - p.1) = y := by
    induction y with
    | nil => rfl
    | cons b bs ih => simp [ih]
  rw [hfirst]

private theorem wsums_perm (x : Series) :
    ((windows x).map List.sum).Perm
      ((pairs (0 :: prefs x)).map (fun p : Int × Int => p.2 - p.1)) := by
  induction x with
  | nil => simp [windows, prefs, pairs]
  | cons a xs ih =>
      rw [wsums_cons, prefs_cons, pairs_z_map]
      have ih' : ((windows xs).map List.sum).Perm
          (prefs xs ++ (pairs (prefs xs)).map (fun p : Int × Int => p.2 - p.1)) := by
        simpa [pairs_z_map] using ih
      have htail : (pairs (a :: (prefs xs).map (fun s => a + s))).map
          (fun p : Int × Int => p.2 - p.1) =
          prefs xs ++ (pairs (prefs xs)).map (fun p : Int × Int => p.2 - p.1) := by
        rw [pairs_cons, List.map_append]
        rw [pairs_head_sub]
        rw [map_add_sub]
        rw [pairs_map]
        rw [List.map_map]
        apply congrArg (fun l : List Int => prefs xs ++ l)
        apply List.map_congr_left
        intro p hp
        rcases p with ⟨u, v⟩
        simp
        omega
      rw [htail]
      simpa [List.append_assoc] using ih'.append_left (a :: (prefs xs).map (fun s => a + s))

/-! ### max0 respects permutations, and the reverse-pair identity -/










/-! ### Main theorem -/

theorem sound_BestFrame_PrefixDrawdown : BestFrame.PrefixDrawdown.Goal := by
  intro x
  unfold BestFrame.measure Drawdown.measure
  let z : Series := 0 :: prefs x
  have h₁ : max0 ((windows x).map List.sum) =
      max0 ((pairs z).map (fun p : Int × Int => p.2 - p.1)) := by
    exact max0_perm (wsums_perm x)
  have h₂ : max0 ((pairs z.reverse).map (fun p : Int × Int => p.1 - p.2)) =
      max0 ((pairs z).map (fun p : Int × Int => p.2 - p.1)) := by
    apply max0_perm
    have hp := (pairs_reverse_perm z).map (fun p : Int × Int => p.1 - p.2)
    simpa [List.map_map, Function.comp_def] using hp
  rw [h₁]
  exact h₂.symm

end TinylambOpt.ResearchProofs.Atlas.Goal_BestFrame_PrefixDrawdown
