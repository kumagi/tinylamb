import TinylambOpt.ResearchProofs.SharedPairs.Pair_12a60ea468
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_b1766d569f

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SplitHigh.CommonUpper` — `∀ xs h, xs≠[] → (∀ x∈xs, x/256=h) → (write xs).length =
  xs.length+ubytes h+ubytes xs.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_CommonUpper
open TinylambOpt.ResearchProofs.SharedPairs.Sig_b1766d569f.V1 (uleb_len_le_iff uleb_len_le_one uleb_len_le_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12a60ea468.V1 (lt_two_pow_width ubytes_le_iff uleb_len_pos uleb_len_succ width_eq width_le_iff)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh










private theorem uleb_len (n : Nat) : (uleb n).length = ubytes n := by
  have hlenpos : 0 < (uleb n).length := uleb_len_pos n
  have hubpos : 0 < ubytes n := by unfold ubytes; omega
  apply Nat.le_antisymm
  · exact (uleb_len_le_iff n (ubytes n) hubpos).mpr
      ((ubytes_le_iff n (ubytes n) hubpos).mp (Nat.le_refl _))
  · exact (ubytes_le_iff n (uleb n).length hlenpos).mpr
      ((uleb_len_le_iff n (uleb n).length hlenpos).mp (Nat.le_refl _))

/-- A list whose every lane has upper byte `h` maps to the constant list. -/
private theorem map_div_eq_replicate {xs : List Nat} {h : Nat}
    (hall : ∀ x ∈ xs, x / 256 = h) :
    xs.map (fun x => x / 256) = List.replicate xs.length h := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.length_cons]
      simp only [List.replicate, List.cons.injEq]
      constructor
      · exact hall x (by simp)
      · apply ih
        intro y hy
        exact hall y (by simp [hy])

/-- Runs of a nonempty constant list form a single run. -/
private theorem runs_replicate_succ (h n : Nat) :
    runs (List.replicate (n + 1) h) = [(h, n + 1)] := by
  induction n with
  | zero => simp [runs]
  | succ n ih =>
      change runs (h :: List.replicate (n + 1) h) = [(h, n + 1 + 1)]
      rw [runs, ih]
      simp

private theorem runs_replicate (h n : Nat) (hn : 0 < n) :
    runs (List.replicate n h) = [(h, n)] := by
  obtain ⟨k, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt hn)
  exact runs_replicate_succ h k

/-- 入力確認: 共通 upper を持つ小さいリストで等式が成り立つ。 -/
private def gen (k n : Nat) : List (List Nat) :=
  match n with
  | 0 => [[]]
  | n + 1 => (gen k n).flatMap (fun xs => (List.range k).map (fun x => x :: xs))

#eval let hs : List Nat := [0, 1, 127, 128, 16384]
      let cs : List (Nat × List Nat) := hs.flatMap (fun h =>
        ((List.range 4).filter (fun n => 0 < n)).flatMap (fun n =>
          ((gen 3 n).filter (fun xs => xs ≠ [])).map (fun xs => (h, xs.map (fun v => h*256+v)))))
      cs.all (fun (h, xs) => (write xs).length == xs.length + ubytes h + ubytes xs.length)

theorem sound_CommonUpper : SplitHigh.CommonUpper.Goal := by
  intro xs h hne hall
  have hlen : 0 < xs.length := by
    cases xs with
    | nil => contradiction
    | cons x xs => simp
  have hmap : xs.map (fun x => x / 256) = List.replicate xs.length h :=
    map_div_eq_replicate hall
  have hruns : runs (xs.map (fun x => x / 256)) = [(h, xs.length)] := by
    rw [hmap]
    exact runs_replicate h xs.length hlen
  rw [write, hruns]
  simp [uleb_len]
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_CommonUpper
