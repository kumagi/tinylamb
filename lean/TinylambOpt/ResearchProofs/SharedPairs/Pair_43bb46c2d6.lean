import TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_43bb46c2d6
open TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem min?_le_min?_append_left
    {a b : List Nat} {mn mn' : Nat} (hmn : a.min? = some mn) (hmn' : (a ++ b).min? = some mn') :
    mn' ≤ mn := by
  have hmem : mn ∈ a ++ b := List.mem_append_left b ((List.min?_eq_some_iff.mp hmn).1)
  exact (List.min?_eq_some_iff.mp hmn').2 mn hmem

theorem max?_le_max?_append_left
    {a b : List Nat} {mx mx' : Nat} (hmx : a.max? = some mx) (hmx' : (a ++ b).max? = some mx') :
    mx ≤ mx' := by
  have hmem : mx ∈ a ++ b := List.mem_append_left b ((List.max?_eq_some_iff.mp hmx).1)
  exact (List.max?_eq_some_iff.mp hmx').2 mx hmem

theorem min?_le_min?_append_right
    {a b : List Nat} {mn mn' : Nat} (hmn : b.min? = some mn) (hmn' : (a ++ b).min? = some mn') :
    mn' ≤ mn := by
  have hmem : mn ∈ a ++ b := List.mem_append_right a ((List.min?_eq_some_iff.mp hmn).1)
  exact (List.min?_eq_some_iff.mp hmn').2 mn hmem

theorem max?_le_max?_append_right
    {a b : List Nat} {mx mx' : Nat} (hmx : b.max? = some mx) (hmx' : (a ++ b).max? = some mx') :
    mx ≤ mx' := by
  have hmem : mx ∈ a ++ b := List.mem_append_right a ((List.max?_eq_some_iff.mp hmx).1)
  exact (List.max?_eq_some_iff.mp hmx').2 mx hmem

theorem candidate_merge_left {lo hi : Nat} {a b : Page}
    (ha : candidate lo hi a = true) : candidate lo hi ⟨a.keys ++ b.keys, a.bytes + b.bytes⟩ = true := by
  unfold candidate at *
  simp only [Bool.and_eq_true, Option.any_eq_true] at ha ⊢
  obtain ⟨⟨mn, hmn, hmnle⟩, ⟨mx, hmx, hlo⟩⟩ := ha
  have hne : a.keys ≠ [] := by intro h; simp [h] at hmn
  have hne' : (a.keys ++ b.keys) ≠ [] := List.append_ne_nil_of_left_ne_nil hne b.keys
  have hsome : (a.keys ++ b.keys).min?.isSome = true := (List.isSome_min?_iff).mpr hne'
  obtain ⟨mn', hmn'⟩ := Option.isSome_iff_exists.mp hsome
  have hsome2 : (a.keys ++ b.keys).max?.isSome = true := (List.isSome_max?_iff).mpr hne'
  obtain ⟨mx', hmx'⟩ := Option.isSome_iff_exists.mp hsome2
  refine ⟨⟨mn', hmn', ?_⟩, ⟨mx', hmx', ?_⟩⟩
  · exact decide_eq_true_iff.mpr (Nat.le_trans (min?_le_min?_append_left hmn hmn') (decide_eq_true_iff.mp hmnle))
  · exact decide_eq_true_iff.mpr (Nat.le_trans (decide_eq_true_iff.mp hlo) (max?_le_max?_append_left hmx hmx'))

theorem candidate_merge_right {lo hi : Nat} {a b : Page}
    (hb : candidate lo hi b = true) : candidate lo hi ⟨a.keys ++ b.keys, a.bytes + b.bytes⟩ = true := by
  unfold candidate at *
  simp only [Bool.and_eq_true, Option.any_eq_true] at hb ⊢
  obtain ⟨⟨mn, hmn, hmnle⟩, ⟨mx, hmx, hlo⟩⟩ := hb
  have hne : b.keys ≠ [] := by intro h; simp [h] at hmn
  have hne' : (a.keys ++ b.keys) ≠ [] := List.append_ne_nil_of_right_ne_nil a.keys hne
  have hsome : (a.keys ++ b.keys).min?.isSome = true := (List.isSome_min?_iff).mpr hne'
  obtain ⟨mn', hmn'⟩ := Option.isSome_iff_exists.mp hsome
  have hsome2 : (a.keys ++ b.keys).max?.isSome = true := (List.isSome_max?_iff).mpr hne'
  obtain ⟨mx', hmx'⟩ := Option.isSome_iff_exists.mp hsome2
  refine ⟨⟨mn', hmn', ?_⟩, ⟨mx', hmx', ?_⟩⟩
  · exact decide_eq_true_iff.mpr (Nat.le_trans (min?_le_min?_append_right hmn hmn') (decide_eq_true_iff.mp hmnle))
  · exact decide_eq_true_iff.mpr (Nat.le_trans (decide_eq_true_iff.mp hlo) (max?_le_max?_append_right hmx hmx'))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_43bb46c2d6
