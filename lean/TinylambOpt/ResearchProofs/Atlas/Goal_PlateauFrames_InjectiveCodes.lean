import TinylambOpt.ResearchProofs.SharedPairs.Pair_6eb15dfd95
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `PlateauFrames.InjectiveCodes` — `∀ x (f : Int → Int), (∀ a ∈ x, ∀ b ∈ x, f a = f b →
  a = b) → measure (x.map f) = measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_InjectiveCodes
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6eb15dfd95.V1 (countP_prefixWindows count_take_eq matchesFirst_cons measure_cons prefixWindows range_flatMap_succ range_succ_cons take_all_ne windows_cons)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures










private theorem measure_nil : PlateauFrames.measure ([] : Series) = 0 := by
  simp [PlateauFrames.measure, windows]

/-- f が先頭値 a と xs 内の値の間で単射なら、先頭の等値ラン長は保存される。 -/
private theorem leadCount_map_eq (f : Int → Int) (a : Int) (xs : Series)
    (hhead : ∀ b ∈ xs, f b = f a → b = a) :
    ((xs.map f).takeWhile (fun c => c == f a)).length =
      (xs.takeWhile (fun c => c == a)).length := by
  induction xs with
  | nil => simp
  | cons b bs ih =>
      have hhead' : ∀ c ∈ bs, f c = f a → c = a := by
        intro c hc heq
        exact hhead c (by simp [hc]) heq
      by_cases hba : b == a
      · have hbaeq : b = a := by simpa using hba
        subst b
        simp [ih hhead']
      · have hfb : f b ≠ f a := by
          intro heq
          exact hba (by simp [hhead b (by simp) heq])
        simp [hba, hfb]

private theorem matchesFirst_map_eq (f : Int → Int) (a : Int) (xs : Series)
    (hhead : ∀ b ∈ xs, f b = f a → b = a) :
    matchesFirst (f a :: xs.map f) = matchesFirst (a :: xs) := by
  rw [matchesFirst_cons, matchesFirst_cons]
  rw [leadCount_map_eq f a xs hhead]

theorem sound_PlateauFrames_InjectiveCodes : PlateauFrames.InjectiveCodes.Goal := by
  intro x f hf
  induction x with
  | nil => simp [measure_nil]
  | cons a xs ih =>
      have hf' : ∀ b ∈ xs, ∀ c ∈ xs, f b = f c → b = c := by
        intro b hb c hc heq
        exact hf b (by simp [hb]) c (by simp [hc]) heq
      have hhead : ∀ b ∈ xs, f b = f a → b = a := by
        intro b hb heq
        exact hf b (by simp [hb]) a (by simp) heq
      rw [List.map_cons]
      rw [measure_cons, ih hf', measure_cons, matchesFirst_map_eq f a xs hhead]

end TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_InjectiveCodes
