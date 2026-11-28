
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a848407afc

namespace V1
theorem nodup_filter_local {α : Type} (p : α → Bool) {l : List α}
    (h : l.Nodup) : (l.filter p).Nodup := by
  induction l with
  | nil => exact List.nodup_nil
  | cons x xs ih =>
      have hx : x ∉ xs := (List.nodup_cons.mp h).1
      have hxs : xs.Nodup := (List.nodup_cons.mp h).2
      by_cases hp : p x
      · simp [List.filter, hp, List.nodup_cons, hx, ih hxs]
      · simpa [List.filter, hp] using ih hxs

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a848407afc
