
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_e9f3413063

namespace V1
theorem nodup_filter {α : Type} (p : α → Bool) {l : List α} (h : l.Nodup) :
    (l.filter p).Nodup := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hxnot : x ∉ xs := (List.nodup_cons.mp h).1
      have hxs : xs.Nodup := (List.nodup_cons.mp h).2
      have hi := ih hxs
      by_cases hx : p x = true
      · rw [List.filter_cons, if_pos hx]
        exact List.nodup_cons.mpr ⟨by
          intro hxmem
          exact hxnot (List.mem_filter.mp hxmem).1, hi⟩
      · rw [List.filter_cons, if_neg hx]
        exact hi

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_e9f3413063
