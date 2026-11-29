
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_16fbeb3841

namespace V1
theorem min?_none_iff (l : List Int) : l.min? = none ↔ l = [] := by
  cases l <;> simp [List.min?]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_16fbeb3841
