import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_713c4a4518
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.ExceptionOverlay

namespace V1
theorem eraseDups_nodup (l : List Nat) : l.eraseDups.Nodup := by
  induction hl : l.length using Nat.strongRecOn generalizing l with
  | ind n ih =>
    cases l with
    | nil => simp
    | cons a as =>
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro hb
        rw [List.mem_eraseDups, List.mem_filter] at hb
        have hneq : (!a == a) = true := hb.2
        simp at hneq
      · apply ih (as.filter (fun b => !b == a)).length
        · have hle := List.length_filter_le (fun b => !b == a) as
          simp only [List.length_cons] at hl
          omega
        · rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_713c4a4518
