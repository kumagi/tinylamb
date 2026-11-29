import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_9c39aaffb3
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

namespace V1
theorem optional_eq (a b : Nat) : optional a b = if a < b then [(a, b)] else [] := rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_9c39aaffb3
