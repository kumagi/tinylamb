import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a44718be5
import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_fe569bac2f
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a44718be5.V1 (recoverFrom)
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.LaneCompaction

namespace V1
theorem zipIdxShift (xs : List α) (k j : Nat) :
    xs.zipIdx (k + j) = (xs.zipIdx k).map (fun p => (p.1, p.2 + j)) := by
  induction xs generalizing k j with
  | nil => simp
  | cons a as ih =>
      rw [List.zipIdx_cons, List.zipIdx_cons]
      have hidx : (k + j) + 1 = (k + 1) + j := by omega
      rw [hidx, ih (k + 1) j]
      simp

theorem zipIdxShiftOne (xs : List α) :
    xs.zipIdx 1 = (xs.zipIdx).map (fun p => (p.1, p.2 + 1)) := by
  simpa using zipIdxShift xs 0 1

theorem countTakeCons (ok : Bool) (m : Flags) (i : Nat) :
    ((ok :: m).take (i + 1)).count true = (m.take i).count true + (if ok then 1 else 0) := by
  cases ok <;> simp

theorem recoverEqFrom {α : Type} (m : Flags) (dense : List α) :
    recover m dense = recoverFrom m dense 0 := by
  simp [recover, recoverFrom]

theorem recoverFromCons (ok : Bool) (m : Flags) {α : Type} (dense : List α) (shift : Nat) :
    recoverFrom (ok :: m) dense shift =
      (if ok then dense[shift]? else none) ::
        recoverFrom m dense (shift + (if ok then 1 else 0)) := by
  unfold recoverFrom
  rw [List.zipIdx_cons]
  simp only [List.map_cons]
  congr 1
  · cases ok <;> simp
  · rw [zipIdxShiftOne]
    simp only [List.map_map]
    apply List.map_congr_left
    intro p hp
    rcases p with ⟨ok', i⟩
    by_cases hok' : ok'
    · by_cases hok : ok <;> simp [hok', hok] <;> congr 1 <;> omega
    · simp [hok']

theorem getElemAppendAdd {α : Type} (pre xs : List α) (j : Nat) :
    (pre ++ xs)[pre.length + j]? = xs[j]? := by
  rw [List.getElem?_append]
  have hnot : ¬ pre.length + j < pre.length := by omega
  simp [hnot]

theorem recoverFromAppend (m : Flags) (pre second : List Bool) :
    recoverFrom m (pre ++ second) pre.length = recover m second := by
  rw [recoverEqFrom]
  unfold recoverFrom
  apply List.map_congr_left
  intro p hp
  rcases p with ⟨ok, i⟩
  by_cases hok : ok
  · simp [hok]
    rw [Nat.add_comm]
    exact getElemAppendAdd pre second ((m.take i).count true)
  · simp [hok]

theorem recoverConsFalse (m : Flags) (second : List Bool) :
    recover (false :: m) second = none :: recover m second := by
  rw [recoverEqFrom, recoverEqFrom]
  rw [recoverFromCons]
  simp

theorem recoverConsTrue (m : Flags) (b : Bool) (second : List Bool) :
    recover (true :: m) (b :: second) = some b :: recover m second := by
  rw [recoverEqFrom, recoverEqFrom]
  rw [recoverFromCons]
  simp
  rw [show b :: second = [b] ++ second by rfl]
  exact recoverFromAppend m [b] second

theorem packConsTrue {α : Type} (m : Flags) (x : α) (v : List α) :
    pack (true :: m) (x :: v) = x :: pack m v := by
  simp [pack]

theorem packConsFalse {α : Type} (m : Flags) (x : α) (v : List α) :
    pack (false :: m) (x :: v) = pack m v := by
  simp [pack]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_fe569bac2f
