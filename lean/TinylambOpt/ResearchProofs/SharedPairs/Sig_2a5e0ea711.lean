import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_2a5e0ea711
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V4 (choose2_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (filterMap_congr' filterMap_some_eq_map squares_succ sum_map_eq_zero sum_prod sum_range_succ tri_succ)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem bezout_spec (a b : Nat) :
    (a.gcd b : Int) = (a : Int) * (bezout a b).1 + (b : Int) * (bezout a b).2 := by
  induction b using Nat.strongRecOn generalizing a with
  | ind b ih =>
      by_cases hb : b = 0
      · subst b; simp [bezout]
      · have hmod : a % b < b := Nat.mod_lt a (Nat.pos_of_ne_zero hb)
        have hrec := ih (a % b) hmod b
        have hfst : (bezout a b).1 = (bezout b (a % b)).2 := by rw [bezout.eq_1]; simp [hb]
        have hsnd : (bezout a b).2 =
            (bezout b (a % b)).1 - ((a / b : Nat) : Int) * (bezout b (a % b)).2 := by
          rw [bezout.eq_1]; simp [hb]
        rw [hfst, hsnd]
        rcases hbez : bezout b (a % b) with ⟨x, y⟩
        have hgcd : a.gcd b = b.gcd (a % b) := by
          rw [Nat.gcd_comm a b, Nat.gcd_rec b a, Nat.gcd_comm]
        rw [hgcd, hrec]
        have hd' : (a : Int) = (b : Int) * ((a / b : Nat) : Int) + ((a % b : Nat) : Int) := by
          exact_mod_cast (Nat.div_add_mod a b).symm
        rw [hd']
        grind

theorem bezout_one_coeff (d : Nat) :
    (1 : Int) = (bezout 1 d).1 + (d : Int) * (bezout 1 d).2 := by
  have h := bezout_spec 1 d
  simpa using h

theorem sum_range_single (n target : Nat) (v : Int) :
    ((List.range n).map (fun i => if i = target then v else 0)).sum =
      if target < n then v else 0 := by
  induction n generalizing target with
  | zero => simp
  | succ n ih =>
      rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append, List.sum_append]
      simp only [List.map_singleton, List.sum_singleton]
      rw [ih]
      by_cases ht : target = n
      · subst target; simp
      · have hne : n ≠ target := by omega
        by_cases hlt : target < n
        · have htn : target < n + 1 := by omega
          simp [hne, hlt, htn]
        · have htn : ¬ target < n + 1 := by omega
          simp [hne, show ¬ target < n by omega, htn]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_2a5e0ea711
