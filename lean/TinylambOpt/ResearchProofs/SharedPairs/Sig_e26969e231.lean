import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_e26969e231
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.BucketRuns

namespace V1
theorem width_pos (c : Config) : 0 < width c := by dsimp [width]; omega

theorem sum_map_flatMap {α β : Type} (l : List α) (f : α → List β) (g : β → Int) :
    ((l.flatMap f).map g).sum = (l.map (fun a => ((f a).map g).sum)).sum := by
  induction l with
  | nil => simp
  | cons a as ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_e26969e231
