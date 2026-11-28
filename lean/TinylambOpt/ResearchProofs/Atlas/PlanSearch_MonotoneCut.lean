import TinylambOpt.ResearchProofs.SharedPairs.Pair_74e16c2f76
import TinylambOpt.ResearchGoals.Atlas.PlanSearch

/-!
The SQL optimizer can prune or reorganize its plan search only under the relevant
ordering and cost assumptions.

Proved

- `AlphabeticMerge.MonotoneCut` — `∀ ws v, 2 ≤ ws.length → cut ws ≤ cut (ws++[v])`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.PlanSearch_MonotoneCut
open TinylambOpt.ResearchProofs.SharedPairs.Pair_74e16c2f76.V1 (best_formula best_le_cand best_qi best_qi_aux best_qi_singleton best_qi_singleton_aux best_superadd best_superadd_aux cand cand_append_mono cutCands cutCands_nodup cutRel cut_eq cut_least cut_mem cut_min cut_strict dp_eq_best dp_stable exists_best_split sublist_pair_range_succ)

open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.AlphabeticMerge


-- `dp` stabilizes once the fuel exceeds the list length.





















theorem sound_MonotoneCut : AlphabeticMerge.MonotoneCut.Goal := by
  intro ws v h2
  let L := ws ++ [v]
  have hL2 : 2 ≤ L.length := by dsimp [L]; simp; omega
  have hkws := cut_mem ws h2
  have hkL : cut ws ∈ cutCands L := by
    unfold cutCands at hkws ⊢
    dsimp [L]
    simp at hkws ⊢
    rcases hkws with ⟨j, hj, hji⟩
    refine ⟨j, ?_, ?_⟩
    · omega
    · simpa [L] using hji
  have hlmem := cut_mem L hL2
  have hkltws : cut ws < ws.length := by
    unfold cutCands at hkws
    rcases List.mem_map.mp hkws with ⟨j, hj, hji⟩
    simp at hj
    omega
  by_cases hln : cut L = ws.length
  · dsimp [L] at hln
    rw [hln]
    exact Nat.le_of_lt hkltws
  · have hllt : cut L < ws.length := by
      unfold cutCands at hlmem
      dsimp [L] at hlmem
      simp at hlmem
      rcases hlmem with ⟨j, hj, hji⟩
      have hji' : j + 1 = cut L := by simpa [L] using hji
      have hleL : cut L ≤ ws.length := by omega
      exact Nat.lt_of_le_of_ne hleL hln
    by_cases hle : cut ws ≤ cut L
    · exact hle
    · have hpq : cut L < cut ws := by omega
      have hl1 : 1 ≤ cut L := by
        unfold cutCands at hlmem
        rcases List.mem_map.mp hlmem with ⟨j, hj, hji⟩
        omega
      have hcost : cand L (cut L) ≤ cand L (cut ws) := cut_min L hL2 (cut ws) hkL
      have hcw : cand ws (cut L) ≤ cand ws (cut ws) :=
        cand_append_mono ws v (cut L) (cut ws) hl1 hllt hpq hkltws hcost
      have hlmemws : cut L ∈ cutCands ws := by
        unfold cutCands at hlmem ⊢
        dsimp [L] at hlmem
        simp at hlmem ⊢
        rcases hlmem with ⟨j, hj, hji⟩
        have hji' : j + 1 = cut L := by simpa [L] using hji
        have hjlt : j + 1 < ws.length := by rw [hji']; exact hllt
        refine ⟨j, ?_, ?_⟩
        · omega
        · simpa [L] using hji
      exact cut_least ws h2 (cut L) hlmemws hcw

end TinylambOpt.ResearchProofs.Atlas.PlanSearch_MonotoneCut
