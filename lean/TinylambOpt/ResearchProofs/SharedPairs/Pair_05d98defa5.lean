import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_05d98defa5
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem count_eq_one_of_mem_nodup {α : Type} [BEq α] [LawfulBEq α]
    {l : List α} {a : α} (hn : l.Nodup) (ha : a ∈ l) : l.count a = 1 := by
  induction l with
  | nil => cases ha
  | cons b bs ih =>
      rw [List.nodup_cons] at hn
      simp only [List.mem_cons] at ha
      rw [List.count_cons]
      by_cases hba : b = a
      · subst b
        rw [List.count_eq_zero_of_not_mem hn.1]
        simp
      · have ha' : a ∈ bs := by cases ha <;> simp_all
        have hbeq : (b == a) = false := by simp [hba]
        simp [hbeq, ih hn.2 ha']

theorem nodup_filter_eraseDups {α : Type} [BEq α] [LawfulBEq α]
    (l : List α) (p : α → Bool) : (l.filter p).eraseDups.Nodup := by
  induction l generalizing p with
  | nil => simp
  | cons b bs ih =>
      by_cases hb : p b = true
      · simp only [List.filter_cons, hb, ite_true]
        rw [List.eraseDups_cons, List.nodup_cons]
        constructor
        · simp [List.mem_eraseDups]
        · simpa [List.filter_filter] using ih (fun x => (! x == b) && p x)
      · simp only [List.filter_cons, hb]
        exact ih p

theorem filter_const_true {α : Type} (l : List α) : l.filter (fun _ => true) = l := by
  induction l with
  | nil => simp
  | cons a as ih => simp [ih]

theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  rw [← filter_const_true l]
  exact nodup_filter_eraseDups l (fun _ => true)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_05d98defa5
