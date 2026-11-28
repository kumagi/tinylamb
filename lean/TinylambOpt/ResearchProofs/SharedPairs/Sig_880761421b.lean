import TinylambOpt.ResearchProofs.SharedPairs.Pair_fc9e82dc29
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_880761421b
open TinylambOpt.ResearchProofs.SharedPairs.Pair_fc9e82dc29.V1 (massFrom)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices

namespace V1
theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  let motive : Nat → Prop := fun n => ∀ l : List α, l.length = n → l.eraseDups.Nodup
  have h : motive l.length := Nat.strongRecOn l.length (fun n ih l hl => by
    cases l with
    | nil => simp [List.eraseDups_nil]
    | cons b bs =>
        rw [List.eraseDups_cons, List.nodup_cons]
        constructor
        · intro hb
          rw [List.mem_eraseDups] at hb
          have hb' := (List.mem_filter.mp hb).2
          simp at hb'
        · apply ih (bs.filter (fun x => !x == b)).length
          · have hle := List.length_filter_le (fun x => !x == b) bs
            simp only [List.length_cons] at hl
            omega
          · rfl)
  exact h l rfl

theorem massFrom_cons (i a k : Nat) (t : List Nat) :
    massFrom i (a :: t) k = (if a == k then i + 1 else 0) + massFrom (i + 1) t k := by
  by_cases h : a = k <;> simp [massFrom, List.zipIdx_cons, h]

theorem nodup_live (xs : List Nat) : (live bag xs).Nodup := by
  unfold live
  exact List.Pairwise.filter _ (nodup_eraseDups (bag.keys xs))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_880761421b
