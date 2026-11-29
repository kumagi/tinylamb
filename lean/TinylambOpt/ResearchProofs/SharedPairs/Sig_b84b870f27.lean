import TinylambOpt.ResearchGoals.ClickstreamLayout.Execution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b84b870f27
open TinylambOpt.ResearchGoals.ClickstreamLayout.Execution
open LengthRollup

namespace V1
abbrev byteLen (v : Option Word) : Nat := (v.getD []).length

abbrev nonemptyFlag (v : Option Word) : Nat := ((v.getD []).length != 0).toNat

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b84b870f27
