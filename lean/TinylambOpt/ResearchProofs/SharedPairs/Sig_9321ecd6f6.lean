
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_9321ecd6f6

namespace V1
theorem beq_comm_int (a b : Int) : (a == b) = (b == a) := by
  cases h1 : (a == b) <;> cases h2 : (b == a) <;> simp_all [beq_iff_eq]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_9321ecd6f6
