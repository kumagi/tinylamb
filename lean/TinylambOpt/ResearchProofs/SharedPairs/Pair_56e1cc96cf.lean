import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_56e1cc96cf
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.NameDayBitmapTriplePopulation

namespace V1
theorem eraseDups_filter_eq {α : Type} [BEq α] [LawfulBEq α] (l : List α) (p : α → Bool)
    (hl : l.Nodup) : (l.filter p).eraseDups = l.filter p := by
  induction l with
  | nil => simp
  | cons a as ih =>
      have hnd_as : as.Nodup := (List.nodup_cons.mp hl).2
      have ih' := ih hnd_as
      by_cases hp : p a = true
      · have ha_not : a ∉ as.filter p := fun ha => (List.nodup_cons.mp hl).1 (List.mem_filter.mp ha).1
        simp only [List.filter_cons, hp, ite_true]
        rw [List.eraseDups_cons]
        congr 1
        have hfilter : List.filter (fun b => !b == a) (as.filter p) = as.filter p := by
          rw [List.filter_eq_self]
          intro b hb
          have hne : b ≠ a := by intro heq; subst heq; exact ha_not hb
          simp [beq_eq_false_iff_ne.mpr hne]
        rw [hfilter, ih']
      · have hp' : p a = false := by cases h : p a <;> simp_all
        simp [List.filter_cons, hp', ih']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_56e1cc96cf
