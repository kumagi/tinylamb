import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `LatestPerKey` — Keep only the latest mutation for a key when checking a historical
  change, regardless of multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_LatestPerKey
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : LatestPerKey.Goal := by
  intro q cs
  let P := touches q
  let Q : Change → Bool := fun c => P c &&
    !(cs.any (fun d => d.root == c.root && d.key == c.key && c.ts < d.ts))
  change cs.any P = cs.any Q
  by_cases hp : cs.any P = true
  · have hcand : (cs.filter P) ≠ [] := by
      intro hnil
      have hfalse : cs.any P = false := by
        apply List.any_eq_false.mpr
        intro x hx hpx
        have hxmem : x ∈ cs.filter P := List.mem_filter.mpr ⟨hx, hpx⟩
        simp [hnil] at hxmem
      simp [hp] at hfalse
    have hmapped : (cs.filter P).map Change.ts ≠ [] := by
      intro hnil
      apply hcand
      cases h : cs.filter P with
      | nil => rfl
      | cons c cl =>
          simp [h] at hnil
    cases hmts : ((cs.filter P).map Change.ts).max? with
    | none =>
        exfalso
        exact hmapped (List.max?_eq_none_iff.mp hmts)
    | some T =>
        have hmemT : T ∈ (cs.filter P).map Change.ts := (List.max?_eq_some_iff.mp hmts).1
        rcases List.mem_map.mp hmemT with ⟨c, hcP, hcT⟩
        have hPc : P c = true := (List.mem_filter.mp hcP).2
        have hno : cs.any (fun d : Change => d.root == c.root && d.key == c.key && c.ts < d.ts) = false := by
          apply List.any_eq_false.mpr
          intro d hdcs hdparts
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hdparts
          have hdroot := hdparts.1.1
          have hdkey := hdparts.1.2
          have hdts := hdparts.2
          have hroot : d.root = c.root := by simpa using hdroot
          have hkey : d.key = c.key := by simpa using hdkey
          have hcParts : (((c.root == q.root) = true ∧ q.lo ≤ c.key) ∧ c.key < q.hi) ∧ q.snap < c.ts := by
            simpa only [P, touches, Bool.and_eq_true, decide_eq_true_eq] using hPc
          have hPd : P d = true := by
            simp only [P, touches, Bool.and_eq_true, decide_eq_true_eq]
            exact ⟨⟨⟨by rw [hroot]; exact hcParts.1.1.1,
                     by rw [hkey]; exact hcParts.1.1.2⟩,
                     by rw [hkey]; exact hcParts.1.2⟩,
                   by omega⟩
          have hdmem : d ∈ cs.filter P := List.mem_filter.mpr ⟨hdcs, hPd⟩
          have hdT : d.ts ≤ T := (List.max?_eq_some_iff.mp hmts).2 d.ts (List.mem_map.mpr ⟨d, hdmem, rfl⟩)
          omega
        have hQc : Q c = true := by simp [Q, hPc, hno]
        have hq : cs.any Q = true := List.any_eq_true.mpr ⟨c, (List.mem_filter.mp hcP).1, hQc⟩
        simp [hp, hq]
  · have hq : cs.any Q = false := by
      by_cases hqt : cs.any Q = true
      · rcases List.any_eq_true.mp hqt with ⟨c, hc, hQc⟩
        have hPc : P c = true := by
          have hh := hQc
          simp only [Q, Bool.and_eq_true] at hh
          exact hh.1
        exact False.elim (hp (List.any_eq_true.mpr ⟨c, hc, hPc⟩))
      · cases hb : cs.any Q <;> simp_all
    simp [hp, hq]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_LatestPerKey
