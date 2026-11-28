
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_9dff00a398

namespace V1
theorem zipIdx_eq_map_range (ys : List Nat) (off : Nat) :
    ys.zipIdx off = (List.range ys.length).map (fun i => (ys.getD i 0, off + i)) := by
  induction ys generalizing off with
  | nil => simp [List.zipIdx]
  | cons y ys ih =>
      rw [List.zipIdx_cons, ih (off + 1)]
      rw [show (y :: ys).length = ys.length + 1 by simp, List.range_succ_eq_map]
      simp only [List.map_cons]
      apply congrArg (List.cons (y, off))
      rw [List.map_map]
      apply List.map_congr_left
      intro i hi
      simp [Nat.succ_eq_add_one]
      omega

theorem countP_range_getD (ys : List Nat) (p : Nat → Bool) :
    (List.range ys.length).countP (fun i => p (ys.getD i 0)) = ys.countP p := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      rw [show (y :: ys).length = ys.length + 1 by simp, List.range_succ_eq_map,
        List.countP_cons, List.countP_map]
      change (List.countP (fun i => p (ys.getD i 0)) (List.range ys.length) +
        (if p y = true then 1 else 0)) = List.countP p (y :: ys)
      rw [ih, List.countP_cons]

theorem rhs_eq_range (ys ds : List Nat) (p : Nat → Bool) :
    ((ys.zipIdx.filter (fun q => !ds.contains q.2)).map Prod.fst).countP p =
      (List.range ys.length).countP (fun i => p (ys.getD i 0) && !ds.contains i) := by
  rw [zipIdx_eq_map_range ys 0]
  simp [List.filter_map, List.map_map, List.countP_eq_length_filter, List.filter_filter,
    Function.comp_apply, Prod.fst]

theorem filter_mem_length_eq (xs ys : List Nat) (p : Nat → Bool)
    (hxs : xs.Nodup) (hys : ys.Nodup) :
    (xs.filter (fun i => p i && decide (i ∈ ys))).length =
      (ys.filter (fun i => p i && decide (i ∈ xs))).length := by
  have hm : (xs.filter (fun i => decide (i ∈ ys))).Perm
      (ys.filter (fun i => decide (i ∈ xs))) := by
    apply (List.perm_ext_iff_of_nodup (hxs.filter _) (hys.filter _)).2
    intro i
    simp only [List.mem_filter]
    constructor
    · intro h
      exact ⟨of_decide_eq_true h.2, decide_eq_true h.1⟩
    · intro h
      exact ⟨of_decide_eq_true h.2, decide_eq_true h.1⟩
  have hp := hm.filter p
  simpa only [List.filter_filter] using hp.length_eq

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_9dff00a398
