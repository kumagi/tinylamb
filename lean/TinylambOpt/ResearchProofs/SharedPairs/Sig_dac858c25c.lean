import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_dac858c25c
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign

namespace V1
def altTerm (c : Config) (i : Nat) : Int :=
  (if i % 2 == 0 then (1 : Int) else -1) * (c.base + c.step * (i : Int))

theorem rows_alt (c : Config) :
    (rows layout c).map Prod.snd = (List.range c.n).map (altTerm c) := by
  unfold rows
  simp [layout, altTerm]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_dac858c25c
