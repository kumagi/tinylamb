import Std
import TinylambOpt.ProposedGoals.OrderedSetPercentile
import TinylambOpt.ResearchProofs.SharedPairs.Sig_03512d3e46

/-!
Proved

- `Goal` — `∀ (rows : List V) (num den : Nat), den > 0 → num <= den → sortedPick rows
  num den = rankPick rows num den`

The reference model is defined in `TinylambOpt.ProposedGoals.OrderedSetPercentile`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_OrderedSetPercentile
open TinylambOpt.ResearchProofs.SharedPairs.Sig_03512d3e46.V1 (countLe_ge_rank countLt_lt_rank countP_filter filter_eq_nil_of_all_false filter_take_drop perm_counts rankOf_le rank_unique sorted_nonNull)

open TinylambOpt.ProposedGoals.OrderedSetPercentile

-- Exhaustive check (rows over {none, -1, 0, 1, 2} of length <= 3,
-- num, den <= 4) confirms the goal for all small inputs.












theorem sound_OrderedSetPercentile : TinylambOpt.ProposedGoals.OrderedSetPercentile.Goal := by
  intro rows num den hden hnum
  let xs := nonNull rows
  let ys := xs.mergeSort (fun a b : Int => a <= b)
  let r := rankOf num den xs.length
  have hrle : r ≤ xs.length := by simpa [r] using (rankOf_le num den xs.length hden hnum)
  have hperm : ys.Perm xs := by simpa [ys] using (List.mergeSort_perm xs (fun a b : Int => a <= b))
  have hyslen : ys.length = xs.length := hperm.length_eq
  have hs : ys.Pairwise (fun a b => a ≤ b) := by simpa [ys] using (sorted_nonNull xs)
  have hct : ∀ v : Int, countLe ys v = countLe xs v ∧ countLt ys v = countLt xs v :=
    fun v => perm_counts hperm v
  by_cases hr0 : r = 0
  · have hcond : (r == 0 || xs.length < r) = true := by simp [hr0]
    unfold sortedPick rankPick
    simp [xs, ys, r, hr0, hcond]
  · have hrpos : 0 < r := by omega
    have hrlen : r ≤ ys.length := by omega
    have hidx : r - 1 < ys.length := by omega
    have hwMemYs : ys[r - 1] ∈ ys := List.mem_iff_getElem.mpr ⟨r - 1, hidx, rfl⟩
    have hwMem : ys[r - 1] ∈ xs := hperm.mem_iff.mp hwMemYs
    have hpW : ((fun v : Int => countLt xs v < r && r <= countLe xs v) (ys[r - 1])) = true := by
      have hlt := countLt_lt_rank ys hs r hrpos hrlen
      have hle := countLe_ge_rank ys hs r hrpos hrlen
      rw [(hct (ys[r - 1])).2] at hlt
      rw [(hct (ys[r - 1])).1] at hle
      simp [hlt, hle]
    have huniq : ∀ v ∈ xs, ((fun v : Int => countLt xs v < r && r <= countLe xs v) v) = true →
        v = ys[r - 1] := by
      intro v hv hpv
      have hpv' : countLt xs v < r ∧ r ≤ countLe xs v := by simpa using hpv
      apply rank_unique ys hs r hrpos hrlen v
      · rw [(hct v).2]; exact hpv'.1
      · rw [(hct v).1]; exact hpv'.2
    have hfind : xs.find? (fun v : Int => countLt xs v < r && r <= countLe xs v) = some (ys[r - 1]) := by
      cases hf : xs.find? (fun v : Int => countLt xs v < r && r <= countLe xs v) with
      | none =>
          have hn := List.find?_eq_none.mp hf
          exact False.elim (hn (ys[r - 1]) hwMem hpW)
      | some y =>
          have hyMem : y ∈ xs := by
            rcases List.find?_eq_some_iff_getElem.mp hf with ⟨_, j, hj, hjy, _⟩
            exact List.mem_iff_getElem.mpr ⟨j, hj, hjy⟩
          rcases List.find?_eq_some_iff_getElem.mp hf with ⟨hpy, _, _, _, _⟩
          have hyEq := huniq y hyMem hpy
          simpa [hyEq]
    have hcond : (r == 0 || xs.length < r) = false := by simp [hr0, show ¬ xs.length < r by omega]
    have hget : ys[r - 1]? = some ys[r - 1] := List.getElem?_eq_some_iff.mpr ⟨hidx, rfl⟩
    unfold sortedPick rankPick
    simp [xs, ys, r, hyslen, hcond, hfind, hget]

end TinylambOpt.ResearchProofs.Atlas.Goal_OrderedSetPercentile
