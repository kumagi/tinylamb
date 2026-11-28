import TinylambOpt.ResearchGoals.ResourcePolicies.MaintenanceDebt

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b4f528ae9c
open TinylambOpt.ResearchGoals.ResourcePolicies.MaintenanceDebt CoalescedRequestOrder

namespace V1
theorem nodup_eraseDups (l : List Nat) : l.eraseDups.Nodup := by
  induction hn : l.length using Nat.strongRecOn generalizing l with
  | _ n ih =>
    match l with
    | [] => simp [List.eraseDups]
    | a :: as =>
      rw [List.eraseDups_cons, List.nodup_cons, List.mem_eraseDups, List.mem_filter]
      refine ⟨?_, ?_⟩
      · intro ⟨_, h⟩; simp at h
      · apply ih (List.filter (fun b => !b == a) as).length
        · have hle := List.length_filter_le (fun b => !b == a) as
          simp [List.length_cons] at hn
          omega
        · rfl

theorem nodup_eraseDups_id (l : List Nat) (h : l.Nodup) : l.eraseDups = l := by
  induction l with
  | nil => simp [List.eraseDups]
  | cons a as ih =>
    rw [List.nodup_cons] at h
    rw [List.eraseDups_cons]
    have hfa : List.filter (fun b => !b == a) as = as := by
      apply List.filter_eq_self.mpr
      intro b hb
      simp only [Bool.not_eq_true', bne_iff_ne, ne_eq, beq_eq_false_iff_ne, decide_eq_true_eq]
      intro hba
      exact h.1 (hba ▸ hb)
    rw [hfa, ih h.2]

theorem eraseDups_idem (l : List Nat) : l.eraseDups.eraseDups = l.eraseDups :=
  nodup_eraseDups_id _ (nodup_eraseDups l)

theorem removeAll_eraseDups (r l : List Nat) :
    r.removeAll l.eraseDups = r.removeAll l := by
  induction r with
  | nil => simp [List.removeAll]
  | cons x xs ih =>
    simp [List.removeAll, ih]

theorem eraseDups_append_eraseDups (l r : List Nat) :
    (l.eraseDups ++ r).eraseDups = (l ++ r).eraseDups := by
  rw [List.eraseDups_append, eraseDups_idem, removeAll_eraseDups]
  rw [List.eraseDups_append]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b4f528ae9c
