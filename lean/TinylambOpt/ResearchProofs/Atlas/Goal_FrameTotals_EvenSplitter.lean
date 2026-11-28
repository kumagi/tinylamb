import TinylambOpt.ResearchProofs.SharedPairs.Pair_621bf66ac1
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b094e3d51f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a773a7a866
import TinylambOpt.ResearchProofs.SharedPairs.Sig_9fc00d9a77
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6d80c06ae9

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `FrameTotals.EvenSplitter` — `∀ x, measure x.reverse = measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_FrameTotals_EvenSplitter
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6d80c06ae9.V1 (zipIdx_append)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_9fc00d9a77.V1 (sum_map_add_const)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a773a7a866.V1 (sum_map_add sum_map_const)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_621bf66ac1.V1 (prefs_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b094e3d51f.V1 (prefs_nil)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (windows_cons_prefix zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures



private theorem zipIdx_reverse (x : Series) :
    x.reverse.zipIdx = (x.zipIdx.reverse).map (fun (v, i) => (v, x.length - 1 - i)) := by
  induction x with
  | nil => rfl
  | cons a xs ih =>
      rw [List.reverse_cons, zipIdx_append, ih]
      simp only [List.length_reverse, List.zipIdx_cons, List.map_cons, List.map_nil,
        List.reverse_cons, List.reverse_nil, List.nil_append, List.map_append,
        List.map_reverse, List.map_map, Function.comp_def, List.length_cons]
      · simp [Nat.zero_add]
        have hz := zipIdx_add xs 0 1
        simp only [Nat.zero_add] at hz
        rw [hz, List.map_map]
        apply List.map_congr_left
        intro p hp
        cases p with
        | mk v i =>
            simp only [Function.comp_def]
            have h2 : xs.length - (i + 1) = xs.length - 1 - i := by omega
            rw [h2]






private theorem prefix_exposure_cons (a : Int) (xs : Series) :
    PrefixExposure.measure (a :: xs) =
      ((xs.length + 1 : Nat) : Int) * a + PrefixExposure.measure xs := by
  unfold PrefixExposure.measure
  rw [prefs_cons]
  simp only [List.sum_cons]
  rw [show ((prefs xs).map (fun v => a + v)).sum =
      (prefs xs).sum + (prefs xs).length * a by
    simpa [Int.add_comm] using sum_map_add_const (prefs xs) (fun v => v) a]
  have hlen : (prefs xs).length = xs.length := by simp [prefs]
  rw [hlen]
  simp
  grind

private theorem prefixExposure_multiplicities (x : Series) :
    PrefixExposure.measure x =
      (x.zipIdx.map (fun (v, i) => v * ((x.length - i : Nat) : Int))).sum := by
  induction x with
  | nil => simp [PrefixExposure.measure, prefs_nil]
  | cons a xs ih =>
      rw [prefix_exposure_cons]
      simp only [List.zipIdx_cons, List.map_cons, List.sum_cons, List.length_cons] at ih ⊢
      rw [ih]
      have hz := zipIdx_add xs 0 1
      simp only [Nat.zero_add] at hz
      rw [hz, List.map_map]
      simp only [Function.comp_def]
      have hweights :
          (xs.zipIdx.map (fun p => p.1 * ((xs.length + 1 - (p.2 + 1) : Nat) : Int))) =
            (xs.zipIdx.map (fun p => p.1 * ((xs.length - p.2 : Nat) : Int))) := by
        apply List.map_congr_left
        intro p hp
        have hi := (List.mem_zipIdx hp).2.1
        have hnat : xs.length + 1 - (p.2 + 1) = xs.length - p.2 := by omega
        rw [hnat]
      rw [hweights]
      grind


private theorem frameTotals_cons (a : Int) (xs : Series) :
    FrameTotals.measure (a :: xs) =
      FrameTotals.measure xs + PrefixExposure.measure xs +
        ((xs.length + 1 : Nat) : Int) * a := by
  unfold FrameTotals.measure
  rw [windows_cons_prefix]
  simp only [List.map_append, List.sum_append, List.map_cons, List.sum_cons,
    List.map_map, Function.comp_def]
  rw [sum_map_add, sum_map_const]
  simp only [List.length_map, List.length_range, List.sum_nil, Int.add_zero]
  unfold PrefixExposure.measure prefs
  simp only [Int.natCast_add, Int.natCast_one, Int.add_mul, Int.mul_add,
    Int.mul_one, Int.one_mul]
  ac_rfl

private theorem rowIncidence (x : Series) :
    FrameTotals.measure x =
      (x.zipIdx.map (fun (v, i) => v * ((i + 1 : Nat) : Int) *
        ((x.length - i : Nat) : Int))).sum := by
  induction x with
  | nil => rfl
  | cons a xs ih =>
      rw [frameTotals_cons, prefixExposure_multiplicities, ih]
      simp only [List.zipIdx_cons, List.map_cons, List.length_cons, List.sum_cons,
        Nat.zero_add, Nat.add_sub_cancel]
      have hsum :
          (xs.zipIdx.map (fun (v, i) => v * ((i + 1 : Nat) : Int) *
            ((xs.length - i : Nat) : Int))).sum +
          (xs.zipIdx.map (fun (v, i) => v * ((xs.length - i : Nat) : Int))).sum =
          ((xs.zipIdx (0 + 1)).map (fun (v, i) =>
            v * ((i + 1 : Nat) : Int) * ((xs.length + 1 - i : Nat) : Int))).sum := by
        rw [zipIdx_add, List.map_map, ← sum_map_add]
        congr 1
        apply List.map_congr_left
        intro p hp
        simp only [Function.comp_def]
        change p.1 * ((p.2 + 1 : Nat) : Int) * ((xs.length - p.2 : Nat) : Int) +
            p.1 * ((xs.length - p.2 : Nat) : Int) =
          p.1 * (((p.2 + 1) + 1 : Nat) : Int) *
            ((xs.length + 1 - (p.2 + 1) : Nat) : Int)
        have hidx : xs.length + 1 - (p.2 + 1) = xs.length - p.2 := by omega
        rw [hidx]
        push_cast
        simp only [Int.mul_add, Int.add_mul, Int.mul_one]
      rw [hsum]
      simp only [Int.natCast_add, Int.natCast_one, Int.mul_one]
      ac_rfl

theorem sound_FrameTotals_EvenSplitter : FrameTotals.EvenSplitter.Goal := by
  intro x
  rw [rowIncidence, rowIncidence, zipIdx_reverse,
    List.map_map, List.map_reverse, List.sum_reverse]
  apply congrArg List.sum
  apply List.map_congr_left
  intro p hp
  cases p with
  | mk v i =>
      have hi : i < x.length := List.snd_lt_of_mem_zipIdx hp
      have h1 : x.length - 1 - i + 1 = x.length - i := by omega
      have h2 : x.length - (x.length - 1 - i) = i + 1 := by omega
      simp only [Function.comp_def, List.length_reverse, h1, h2, Int.mul_comm]
      ac_rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_FrameTotals_EvenSplitter
