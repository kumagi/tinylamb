
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_44f3f9e2ce

namespace V1
theorem filter_true_gen {α : Type} (xs : List α) : xs.filter (fun _ => true) = xs := by
  exact List.filter_eq_self.mpr (fun _ _ => rfl)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_44f3f9e2ce
