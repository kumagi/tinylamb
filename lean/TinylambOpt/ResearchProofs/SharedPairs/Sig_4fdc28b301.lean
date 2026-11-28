import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_4fdc28b301
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem prefs_cons (a : Int) (xs : Series) :
    prefs (a :: xs) = a :: (prefs xs).map (fun v => a + v) := by
  simp [prefs, List.range_succ_eq_map, List.take_succ_cons, List.map_map,
    Function.comp_def]

theorem suffs_cons (a : Int) (xs : Series) :
    suffs (a :: xs) = (a + xs.sum) :: suffs xs := by
  simp [suffs, List.range_succ_eq_map, List.drop_succ_cons, List.map_map,
    Function.comp_def]

theorem windows_cons_prefix (a : Int) (xs : Series) :
    windows (a :: xs) =
      [[a]] ++ ((List.range xs.length).map (fun i => a :: xs.take (i + 1))) ++ windows xs := by
  unfold windows
  rw [List.length_cons, List.range_succ_eq_map]
  simp only [List.flatMap_cons, List.flatMap_map, Nat.succ_eq_add_one]
  congr 2
  · simp [List.range_succ_eq_map, List.drop_zero, List.take_succ_cons, List.take_zero]
  · funext i
    simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_4fdc28b301
