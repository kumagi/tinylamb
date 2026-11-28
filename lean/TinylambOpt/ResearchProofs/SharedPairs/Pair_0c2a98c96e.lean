import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0c2a98c96e
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace V1
theorem sum_map_partition (f : Symbol → Nat) (p : Symbol → Bool) :
    ∀ l : List Symbol,
      ((l.filter p).map f).sum + ((l.filter (fun s => !p s)).map f).sum = (l.map f).sum := by
  intro l
  induction l with
  | nil => rfl
  | cons a as ih =>
      by_cases hpa : p a
      · rw [List.filter_cons_of_pos hpa,
          List.filter_cons_of_neg (by simpa using hpa)]
        have h := ih
        simp only [List.map_cons, List.sum_cons] at h ⊢
        omega
      · rw [List.filter_cons_of_neg hpa,
          List.filter_cons_of_pos (by simpa using hpa)]
        have h := ih
        simp only [List.map_cons, List.sum_cons] at h ⊢
        omega

theorem nodup_filter (p : Symbol → Bool) {l : List Symbol} :
    l.Nodup → (l.filter p).Nodup := List.Pairwise.filter p

theorem nodup_eraseDups_filter : ∀ (p : Symbol → Bool) (l : List Symbol),
    (l.filter p).eraseDups.Nodup := by
  intro p l
  induction l generalizing p with
  | nil => simp
  | cons a as ih =>
      by_cases hpa : p a
      · rw [List.filter_cons_of_pos hpa, List.eraseDups_cons, List.filter_filter]
        refine List.nodup_cons.mpr ⟨?_, ih (fun b => !(b == a) && p b)⟩
        intro hmem
        rw [List.mem_eraseDups, List.mem_filter] at hmem
        simp at hmem
      · rw [List.filter_cons_of_neg hpa]
        exact ih p

theorem nodup_eraseDups (l : List Symbol) : l.eraseDups.Nodup := by
  have h := nodup_eraseDups_filter (fun _ => true) l
  have hfl : l.filter (fun _ => true) = l := List.filter_eq_self.mpr (by simp)
  rwa [hfl] at h

theorem mem_removeAll_iff (xs ys : List Symbol) (s : Symbol) :
    s ∈ xs.removeAll ys ↔ s ∈ xs ∧ s ∉ ys := by
  show s ∈ xs.filter (fun x => !(ys.elem x)) ↔ s ∈ xs ∧ s ∉ ys
  rw [List.mem_filter]
  simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0c2a98c96e
