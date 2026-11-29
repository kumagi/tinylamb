
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ea283b34c7

namespace V1
theorem sum_map_zero {β : Type} (bs : List β) : (bs.map (fun _ => (0 : Int))).sum = 0 := by
  induction bs with
  | nil => rfl
  | cons b bs ih => simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ea283b34c7
