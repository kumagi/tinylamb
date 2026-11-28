import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c920de6604
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
def laneFold (w off : Nat) (x a : Nat) : Nat :=
  (lanes w).foldl (fun acc b => if x.testBit b then acc ||| 2 ^ (off + b) else acc) a

theorem testBit_foldl_generic {α : Type} (step : Nat → α → Nat) (contrib : α → Nat → Bool)
    (hstep : ∀ a z q, (step a z).testBit q = (a.testBit q || contrib z q))
    (ps : List α) (a q : Nat) :
    (ps.foldl step a).testBit q = (a.testBit q || ps.any (fun z => contrib z q)) := by
  induction ps generalizing a with
  | nil => simp
  | cons z zs ih =>
      rw [List.foldl_cons, ih, hstep]
      simp [Bool.or_assoc]

theorem laneFold_testBit (w off x a q : Nat) :
    (laneFold w off x a).testBit q =
      (a.testBit q || (lanes w).any (fun b => x.testBit b && decide (off + b = q))) := by
  unfold laneFold
  apply testBit_foldl_generic
  intro acc b r
  by_cases hb : x.testBit b = true
  · simp [hb, Nat.testBit_or, Nat.testBit_two_pow]
  · simp [hb]

theorem zipIdx_ge {xs : List Nat} {k : Nat} {p : Nat × Nat} (hp : p ∈ xs.zipIdx k) : k ≤ p.2 := by
  induction xs generalizing k with
  | nil => simp at hp
  | cons x xs ih =>
      simp only [List.zipIdx_cons, List.mem_cons] at hp
      rcases hp with rfl | hp
      · simp
      · have := ih hp
        omega

theorem lanes_any_same (w off b : Nat) (x : Nat) (hb : b < w) :
    (lanes w).any (fun z => x.testBit z && decide (off + z = off + b)) = x.testBit b := by
  by_cases hxb : x.testBit b = true
  · have htrue : (lanes w).any (fun z => x.testBit z && decide (off + z = off + b)) = true := by
      rw [List.any_eq_true]
      refine ⟨b, by simp [lanes, hb], ?_⟩
      simp [hxb]
    rw [hxb]
    exact htrue
  · have hxb' : x.testBit b = false := by cases h : x.testBit b <;> simp_all
    have hfalse : (lanes w).any (fun z => x.testBit z && decide (off + z = off + b)) = false := by
      rw [List.any_eq_false]
      intro z hz hz'
      have hzw : z < w := by simpa [lanes] using hz
      simp only [Bool.and_eq_true] at hz'
      have heq0 : off + z = off + b := by simpa using (decide_eq_true_eq.mp hz'.2)
      have hzb : z = b := by omega
      subst z
      exact hxb hz'.1
    rw [hxb']
    exact hfalse

theorem byte_testBit (v j r : Nat) (hr : r < 8) :
    ((v / 256 ^ j) % 256).testBit r = v.testBit (8 * j + r) := by
  have h256 : (256 : Nat) = 2 ^ 8 := by decide
  have hpow : 256 ^ j = 2 ^ (8 * j) := by rw [h256, Nat.pow_mul]
  rw [hpow, h256]
  rw [Nat.testBit_mod_two_pow]
  simp [hr]
  rw [← Nat.testBit_add]
  congr 1 <;> omega

theorem sum_powers_lt (f : Nat → Bool) (w : Nat) :
    ((lanes w).map (fun z => if f z then 2 ^ z else 0)).sum < 2 ^ w := by
  induction w with
  | zero => simp [lanes]
  | succ w ih =>
      simp only [lanes, List.range_succ, List.map_append, List.sum_append,
        List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero] at ih ⊢
      by_cases hfw : f w = true
      · simp [hfw]
        rw [Nat.pow_succ']
        omega
      · simp [hfw]
        exact Nat.lt_trans ih (Nat.pow_lt_pow_right (by decide : 1 < 2) (by omega))

theorem testBit_sum_powers (f : Nat → Bool) (w b : Nat) (hb : b < w) :
    ((lanes w).map (fun z => if f z then 2 ^ z else 0)).sum.testBit b = f b := by
  induction w with
  | zero => omega
  | succ w ih =>
      simp only [lanes, List.range_succ, List.map_append, List.sum_append,
        List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      by_cases hbw : b < w
      · have hi := ih hbw
        by_cases hfw : f w = true
        · simp [hfw]
          rw [Nat.add_comm, Nat.testBit_two_pow_add_gt hbw]
          exact hi
        · simp [hfw, show ((List.range w).map (fun z => if f z then 2 ^ z else 0)).sum.testBit b = f b by simpa [lanes] using hi]
      · have hb_eq : b = w := by omega
        subst b
        by_cases hfw : f w = true
        · simp [hfw]
          rw [Nat.add_comm]
          have hlt := sum_powers_lt f w
          have hdiv : ((List.range w).map (fun z => if f z then 2 ^ z else 0)).sum / 2 ^ w = 0 := Nat.div_eq_of_lt hlt
          have hdivsum : (2 ^ w + ((List.range w).map (fun z => if f z then 2 ^ z else 0)).sum) / 2 ^ w = 1 := by
            apply Nat.div_eq_of_lt_le
            · omega
            · have hlt' : ((List.range w).map (fun z => if f z then 2 ^ z else 0)).sum < 2 ^ w := by simpa [lanes] using hlt
              omega
          rw [show w = 0 + w by omega, Nat.testBit_add]
          simp only [Nat.zero_add]
          rw [hdivsum]
          simp
        · simp [hfw]
          have hlt := sum_powers_lt f w
          exact Nat.testBit_lt_two_pow (by simpa [lanes] using hlt)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c920de6604
