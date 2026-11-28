import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_fdb146ee0a
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.ExceptionOverlay

namespace V1
theorem lookup_none_iff_not_mem_fst (es : List (Nat × Nat)) (i : Nat) :
    es.lookup i = none ↔ i ∉ es.map Prod.fst := by
  induction es with
  | nil => simp
  | cons r es ih =>
      obtain ⟨j, v⟩ := r
      by_cases hij : i == j
      · have hij' : i = j := beq_iff_eq.mp hij
        subst j
        simp
      · have hne : i ≠ j := by
          intro h
          exact hij (beq_iff_eq.mpr h)
        simp [List.lookup_cons, hij, hne, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_fdb146ee0a
