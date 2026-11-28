import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_430be05e84
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem nodup_eraseDups (l : List Nat) : l.eraseDups.Nodup := by
  induction hl : l.length using Nat.strongRecOn generalizing l with
  | ind n ih =>
    cases l with
    | nil => simp
    | cons a as =>
      have hlen : as.length + 1 = n := by simpa using hl
      rw [List.eraseDups_cons]
      apply List.Pairwise.cons
      · intro b hb
        have hbmem : b ∈ as.filter (fun c => ! c == a) := by
          simpa using hb
        have hne : !(b == a) = true := (List.mem_filter.mp hbmem).2
        have hba : b ≠ a := by
          intro heq
          subst heq
          simp at hne
        exact hba.symm
      · apply ih (as.filter (fun c => ! c == a)).length
        · have hle := List.length_filter_le (fun c => ! c == a) as
          omega
        · rfl

theorem count_eraseDups (l : List Nat) (k : Nat) :
    l.eraseDups.count k = if k ∈ l then 1 else 0 := by
  rw [List.nodup_iff_count_eq_ite.mp (nodup_eraseDups l)]
  simp [List.mem_eraseDups]

theorem eraseDups_perm_of_same_mem {l₁ l₂ : List Nat}
    (h : ∀ k, k ∈ l₁ ↔ k ∈ l₂) : l₁.eraseDups.Perm l₂.eraseDups := by
  rw [List.perm_iff_count]
  intro k
  rw [count_eraseDups, count_eraseDups]
  simp [h k]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_430be05e84
