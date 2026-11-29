import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
import TinylambOpt.ResearchProofs.SharedPairs.Sig_89108d11b3

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_69eaa54a79
open TinylambOpt.ResearchProofs.SharedPairs.Sig_89108d11b3.V1 (flatMap_map max_cons_eq_of_ne_nil mem_flatten_replicate min_cons_eq_of_ne_nil pairs_nil rp_pairs_cons rp_pairs_singleton zipIdx_add)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem pairs_map (f : Int → Int) (x : Series) :
    pairs (x.map f) = (pairs x).map (fun p => (f p.1, f p.2)) := by
  induction x with
  | nil => rfl
  | cons a xs ih =>
      simp only [List.map_cons, rp_pairs_cons, ih, List.map_append, List.map_map,
        Function.comp_def]

theorem mem_of_mem_pairs {x : Series} {a b : Int} (h : (a, b) ∈ pairs x) :
    a ∈ x ∧ b ∈ x := by
  induction x with
  | nil => simp [pairs] at h
  | cons c cs ih =>
      rw [rp_pairs_cons] at h
      rcases List.mem_append.mp h with h | h
      · rcases List.mem_map.mp h with ⟨d, hd, heq⟩
        cases heq
        simp [hd]
      · have hh := ih h
        exact ⟨by simp [hh.1], by simp [hh.2]⟩

theorem pairs_filter_sublist (x : Series) (keep : Int → Bool) :
    (pairs (x.filter keep)).Sublist (pairs x) := by
  induction x with
  | nil => simp [pairs]
  | cons a xs ih =>
      by_cases h : keep a
      · simp [h, rp_pairs_cons]
        exact List.Sublist.append
          ((List.Sublist.map (fun b : Int => (a, b)) (List.filter_sublist : (xs.filter keep).Sublist xs))) ih
      · simp [h]
        refine ih.trans ?_
        rw [rp_pairs_cons]
        simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_69eaa54a79
