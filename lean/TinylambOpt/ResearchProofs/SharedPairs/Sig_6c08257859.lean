import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_6c08257859
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem min?_some_le_of_mem {l : List Nat} {s : Nat} (hs : s ∈ l) :
    ∃ t, l.min? = some t ∧ t ≤ s := by
  cases l with
  | nil => simp at hs
  | cons x xs =>
      let t := xs.min?.elim x (min x)
      have hmin : (x :: xs).min? = some t := by
        simp [t]
      exact ⟨t, hmin, (List.min?_eq_some_iff.mp hmin).2 s hs⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_6c08257859
