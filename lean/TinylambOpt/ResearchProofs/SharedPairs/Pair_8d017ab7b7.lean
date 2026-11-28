
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8d017ab7b7

namespace V1
theorem testBit_foldl_generic {α : Type} (step : Nat → α → Nat) (contrib : α → Nat → Bool)
    (hstep : ∀ a z q, (step a z).testBit q = (a.testBit q || contrib z q))
    (ps : List α) (a q : Nat) :
    (ps.foldl step a).testBit q = (a.testBit q || ps.any (fun z => contrib z q)) := by
  induction ps generalizing a with
  | nil => simp
  | cons z zs ih =>
      rw [List.foldl_cons, ih, hstep]
      simp [Bool.or_assoc]

theorem zipIdx_ge {xs : List Nat} {k : Nat} {p : Nat × Nat} (hp : p ∈ xs.zipIdx k) : k ≤ p.2 := by
  induction xs generalizing k with
  | nil => simp at hp
  | cons x xs ih =>
      simp only [List.zipIdx_cons, List.mem_cons] at hp
      rcases hp with rfl | hp
      · simp
      · have := ih hp
        omega

theorem sum_testBit_eq_mod (x w : Nat) :
    ((List.range w).map (fun b => if x.testBit b then 2 ^ b else 0)).sum = x % 2 ^ w := by
  induction w with
  | zero => simp [Nat.mod_one]
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.map_cons, List.map_nil, List.sum_append, List.sum_cons,
        List.sum_nil, Nat.add_zero]
      have hdiv : x / 2 ^ w % 2 = if x.testBit w then 1 else 0 := by
        rw [Nat.testBit_eq_decide_div_mod_eq]
        by_cases h : x / 2 ^ w % 2 = 1
        · simp [h]
        · have h0 : x / 2 ^ w % 2 = 0 := by omega
          simp [h0]
      have hmod2 : x % 2 ^ (w + 1) = x % 2 ^ w + 2 ^ w * (x / 2 ^ w % 2) := by
        simpa [Nat.pow_succ, Nat.mul_comm] using (Nat.mod_mul (a := 2 ^ w) (b := 2) (x := x))
      rw [ih, hmod2, hdiv]
      split <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8d017ab7b7
