import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `ZeroFrames.PrefixCollision` — `∀ x, measure x = TiePairs.measure (0::prefs x)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ZeroFrames_PrefixCollision
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (beq_comm_int countP_map_comp flatMap_map flatMap_range_succ pairs_cons prefs_cons range_map_succ tieCount tieCount_cons windows_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-! Brute-force sanity check: every series of length ≤ 5 over [-3, 3]. -/
#eval do
  let vals : List Int := [-3, -2, -1, 0, 1, 2, 3]
  let rec lists : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => lists n ++ vals.flatMap (fun a => (lists n).map (fun xs => a :: xs))
  pure ((lists 5).filter (fun x =>
    ZeroFrames.measure x != TiePairs.measure (0 :: prefs x)) |>.length)

/-! ### Counting helpers -/

private def zeroCount (x : Series) : Nat := (windows x).countP (fun w => w.sum == 0)


private theorem countP_beq_comm (a : Int) (ys : Series) :
    ys.countP (fun s => a == s) = ys.countP (fun s => s == a) := by
  apply List.countP_congr
  intro s hs
  simp only [beq_iff_eq]
  exact eq_comm








private theorem countP_map_add_left (a b : Int) (xs : Series) :
    (xs.map (fun s => a + s)).countP (fun s => s == b) = xs.countP (fun s => s == b - a) := by
  rw [countP_map_comp]
  apply List.countP_congr
  intro s hs
  simp only [beq_iff_eq]
  constructor <;> intro h <;> omega

private theorem countP_map_add_right (a b : Int) (xs : Series) :
    (xs.map (fun s => a + s)).countP (fun s => b == s) = xs.countP (fun s => b - a == s) := by
  rw [countP_map_comp]
  apply List.countP_congr
  intro s hs
  simp only [beq_iff_eq]
  constructor <;> intro h <;> omega


private theorem tieCount_map_add (a : Int) (x : Series) :
    tieCount (x.map (fun s => a + s)) = tieCount x := by
  induction x with
  | nil => rfl
  | cons b bs ih =>
      simp only [List.map_cons]
      rw [tieCount_cons, tieCount_cons, ih]
      rw [countP_map_add_right a (a + b) bs]
      have h : (a + b) - a = b := by omega
      rw [h]


private theorem zeroCount_cons (a : Int) (xs : Series) :
    zeroCount (a :: xs) = zeroCount xs +
      ((List.range (xs.length + 1)).map (fun j => a + (xs.take j).sum)).countP (fun s => s == 0) := by
  unfold zeroCount
  rw [windows_cons, List.countP_append]
  have hcongr :
      ((List.range (xs.length + 1)).map (fun j => (a :: xs).take (j + 1))).countP (fun w => w.sum == 0) =
      ((List.range (xs.length + 1)).map (fun j => a + (xs.take j).sum)).countP (fun s => s == 0) := by
    rw [countP_map_comp, countP_map_comp]
    apply List.countP_congr
    intro j hj
    simp only [beq_iff_eq]
    simp [List.take_succ_cons]
  rw [hcongr]
  omega

private theorem prefix_zero_count (a : Int) (xs : Series) :
    ((List.range (xs.length + 1)).map (fun j => a + (xs.take j).sum)).countP (fun s => s == 0) =
      (if a == 0 then 1 else 0) + (prefs xs).countP (fun s => s == -a) := by
  rw [range_map_succ]
  simp only [List.countP_cons, List.take_zero, List.sum_nil]
  have hfirst : (if (a + 0 == 0) = true then 1 else 0) = (if a == 0 then 1 else 0) := by simp
  rw [hfirst]
  have hmap : (List.range xs.length).map (fun i => a + (xs.take (i + 1)).sum) =
      (prefs xs).map (fun s => a + s) := by
    unfold prefs
    rw [List.map_map]
    rfl
  rw [hmap, countP_map_add_left a 0 (prefs xs)]
  have hneg : 0 - a = -a := by omega
  rw [hneg]
  omega

private theorem tieCount_zero_cons_shift (a : Int) (ys : Series) :
    tieCount (0 :: a :: (ys.map (fun s => a + s))) =
      (if a == 0 then 1 else 0) + ys.countP (fun s => s == -a) +
        ys.countP (fun s => s == 0) + tieCount ys := by
  simp only [tieCount_cons, List.countP_cons]
  rw [tieCount_map_add]
  rw [countP_map_add_right a 0 ys, countP_map_add_right a a ys]
  have hneg : 0 - a = -a := by omega
  have hzero : a - a = 0 := by omega
  rw [hneg, hzero]
  have hbeq : (if (0 == a) = true then 1 else 0) = (if a == 0 then 1 else 0) := by
    rw [beq_comm_int 0 a]
  rw [hbeq]
  rw [countP_beq_comm (-a) ys, countP_beq_comm 0 ys]
  omega

theorem sound_ZeroFrames_PrefixCollision : ZeroFrames.PrefixCollision.Goal := by
  intro x
  unfold ZeroFrames.measure TiePairs.measure
  change (zeroCount x : Int) = (tieCount (0 :: prefs x) : Int)
  have hnat : zeroCount x = tieCount (0 :: prefs x) := by
    induction x with
    | nil => simp [zeroCount, tieCount, windows, prefs, pairs]
    | cons a xs ih =>
        rw [zeroCount_cons, prefix_zero_count, prefs_cons]
        rw [tieCount_zero_cons_shift]
        rw [tieCount_cons] at ih
        have ih' : zeroCount xs = (prefs xs).countP (fun s => s == 0) + tieCount (prefs xs) := by
          rw [ih]
          rw [countP_beq_comm 0 (prefs xs)]
        rw [ih']
        omega
  exact_mod_cast hnat

end TinylambOpt.ResearchProofs.Atlas.Goal_ZeroFrames_PrefixCollision
