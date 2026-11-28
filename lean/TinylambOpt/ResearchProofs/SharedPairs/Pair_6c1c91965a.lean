import TinylambOpt.ResearchProofs.SharedPairs.Pair_e49627e134
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5826ea2b
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6c1c91965a
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e49627e134.V1 (support_any)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5826ea2b.V1 (F4 bind4 const_mul_rsum4 countP_eq_rsum ind ind_le_one ind_nonneg ite_and_comm list_cast_sum list_sum_congr list_sum_mul_right rsum rsum4_ext rsum4_swap12 rsum4_swap23 rsum4_swap34 rsum4_zero rsum_add rsum_chain1 rsum_chain2 rsum_chain3 rsum_comm rsum_congr rsum_const_mul rsum_const_zero rsum_eq_zero_of_nonneg rsum_le rsum_mul_const rsum_nonneg rsum_product rsum_single rsum_succ rsum_zero rsum_zero_of_all_zero sum_rsum4)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle

namespace V1
def constOnB (bs : List (List Nat)) (a c d e : Nat) : Bool :=
  let x := bind4 (fun _ => 0) a c d e
  pattern.freeVars.all (fun v =>
    x v == x (((bs.find? (fun w => decide (v ∈ w))).bind List.head?).getD v))

theorem support_supp (n : Nat) (db : DB) (r : Nat) (b : Bind) :
    rsum n (fun x => rsum n (fun y => ind db r x y)) =
      (support n db ⟨r, 0, 1⟩ pattern b : Int) := by
  simp [support, pattern]
  rw [list_cast_sum]
  rw [show (fun x : Nat => ((List.range n).countP (fun y => db r x y != 0) : Int)) =
      (fun x : Nat => rsum n (fun y => ind db r x y)) by
        funext x
        rw [countP_eq_rsum]
        apply rsum_congr
        intro y hy
        by_cases h : db r x y = 0 <;> simp [ind, h]]
  rfl

theorem reference_reply (n : Nat) (db : DB) (b : Bind) :
    reference pattern n (ind db) b =
      rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x0 =>
        ind db 0 x0 x1 * ind db 0 x1 x2 * ind db 0 x2 x3 * ind db 0 x3 x0)))) := by
  simp [reference, integrate, pattern, value, put, rsum, Function.comp_def, Int.mul_assoc]

theorem ref_nonneg (n : Nat) (db : DB) (b : Bind) :
    0 ≤ reference pattern n (ind db) b := by
  rw [reference_reply]
  apply rsum_nonneg
  intro x1 hx1
  apply rsum_nonneg
  intro x2 hx2
  apply rsum_nonneg
  intro x3 hx3
  apply rsum_nonneg
  intro x0 hx0
  exact Int.mul_nonneg (Int.mul_nonneg (Int.mul_nonneg
    (ind_nonneg db 0 x0 x1) (ind_nonneg db 0 x1 x2))
    (ind_nonneg db 0 x2 x3)) (ind_nonneg db 0 x3 x0)

theorem support_supp_atom (n : Nat) (db : DB) (b : Bind) (src dst : Nat)
    (hs : src ∈ pattern.freeVars) (hd : dst ∈ pattern.freeVars) :
    rsum n (fun x => rsum n (fun y => ind db 0 x y)) =
      (support n db ⟨0, src, dst⟩ pattern b : Int) := by
  rw [support_any n db b src dst hs hd]
  exact support_supp n db 0 b

theorem ref_le_supp02 (n : Nat) (db : DB) (b : Bind) :
    reference pattern n (ind db) b ≤
      (support n db ⟨0, 0, 1⟩ pattern b : Int) * (support n db ⟨0, 2, 3⟩ pattern b : Int) := by
  rw [reference_reply]
  calc
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x0 =>
        ind db 0 x0 x1 * ind db 0 x1 x2 * ind db 0 x2 x3 * ind db 0 x3 x0))))
      ≤ rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x0 =>
          ind db 0 x0 x1 * ind db 0 x2 x3)))) := by
            apply rsum_le
            intro x1 hx1
            apply rsum_le
            intro x2 hx2
            apply rsum_le
            intro x3 hx3
            apply rsum_le
            intro x0 hx0
            let A := ind db 0 x0 x1
            let B := ind db 0 x1 x2
            let C := ind db 0 x2 x3
            let D := ind db 0 x3 x0
            have hA : 0 ≤ A := by dsimp only [A]; exact ind_nonneg db 0 x0 x1
            have hB : 0 ≤ B := by dsimp only [B]; exact ind_nonneg db 0 x1 x2
            have hC : 0 ≤ C := by dsimp only [C]; exact ind_nonneg db 0 x2 x3
            have hD : 0 ≤ D := by dsimp only [D]; exact ind_nonneg db 0 x3 x0
            have hB1 : B ≤ 1 := by dsimp only [B]; exact ind_le_one db 0 x1 x2
            have hD1 : D ≤ 1 := by dsimp only [D]; exact ind_le_one db 0 x3 x0
            have hAB : A * B ≤ A * 1 := Int.mul_le_mul (by omega) hB1 hB hA
            have hCD : C * D ≤ C * 1 := Int.mul_le_mul (by omega) hD1 hD hC
            have hm : A * B * (C * D) ≤ A * 1 * (C * 1) :=
              Int.mul_le_mul hAB hCD (Int.mul_nonneg hC hD) (Int.mul_nonneg hA (by decide))
            simpa [Int.mul_assoc] using hm
    _ = rsum n (fun x0 => rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
          ind db 0 x0 x1 * ind db 0 x2 x3)))) := by
            rw [rsum4_swap34]
            rw [rsum4_swap23]
            rw [rsum4_swap12]
    _ = (rsum n (fun x0 => rsum n (fun x1 => ind db 0 x0 x1))) *
        (rsum n (fun x2 => rsum n (fun x3 => ind db 0 x2 x3))) := by
            let K := rsum n (fun x2 => rsum n (fun x3 => ind db 0 x2 x3))
            calc
              rsum n (fun x0 => rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
                  ind db 0 x0 x1 * ind db 0 x2 x3))))
                  = rsum n (fun x0 => rsum n (fun x1 => ind db 0 x0 x1 * K)) := by
                      apply rsum_congr
                      intro x0 hx0
                      apply rsum_congr
                      intro x1 hx1
                      dsimp only [K]
                      rw [show (fun x2 => rsum n (fun x3 => ind db 0 x0 x1 * ind db 0 x2 x3)) =
                          (fun x2 => ind db 0 x0 x1 * rsum n (fun x3 => ind db 0 x2 x3)) by
                            funext x2
                            exact rsum_const_mul n (ind db 0 x0 x1) (fun x3 => ind db 0 x2 x3)]
                      exact rsum_const_mul n (ind db 0 x0 x1) (fun x2 => rsum n (fun x3 => ind db 0 x2 x3))
              _ = (rsum n (fun x0 => rsum n (fun x1 => ind db 0 x0 x1))) * K := by
                      calc
                        rsum n (fun x0 => rsum n (fun x1 => ind db 0 x0 x1 * K))
                            = rsum n (fun x0 => (rsum n (fun x1 => ind db 0 x0 x1)) * K) := by
                                apply rsum_congr
                                intro x0 hx0
                                exact rsum_mul_const n (fun x1 => ind db 0 x0 x1) K
                        _ = (rsum n (fun x0 => rsum n (fun x1 => ind db 0 x0 x1))) * K := by
                                exact rsum_mul_const n
                                  (fun x0 => rsum n (fun x1 => ind db 0 x0 x1)) K
    _ = (support n db ⟨0, 0, 1⟩ pattern b : Int) * (support n db ⟨0, 2, 3⟩ pattern b : Int) := by
            rw [← support_supp_atom n db b 0 1 (by simp [pattern]) (by simp [pattern]),
            ← support_supp_atom n db b 2 3 (by simp [pattern]) (by simp [pattern])]

theorem ref_le_supp13 (n : Nat) (db : DB) (b : Bind) :
    reference pattern n (ind db) b ≤
      (support n db ⟨0, 1, 2⟩ pattern b : Int) * (support n db ⟨0, 3, 0⟩ pattern b : Int) := by
  rw [reference_reply]
  calc
    rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x0 =>
        ind db 0 x0 x1 * ind db 0 x1 x2 * ind db 0 x2 x3 * ind db 0 x3 x0))))
      ≤ rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x0 =>
          ind db 0 x1 x2 * ind db 0 x3 x0)))) := by
            apply rsum_le
            intro x1 hx1
            apply rsum_le
            intro x2 hx2
            apply rsum_le
            intro x3 hx3
            apply rsum_le
            intro x0 hx0
            let A := ind db 0 x0 x1
            let B := ind db 0 x1 x2
            let C := ind db 0 x2 x3
            let D := ind db 0 x3 x0
            have hA : 0 ≤ A := by dsimp only [A]; exact ind_nonneg db 0 x0 x1
            have hB : 0 ≤ B := by dsimp only [B]; exact ind_nonneg db 0 x1 x2
            have hC : 0 ≤ C := by dsimp only [C]; exact ind_nonneg db 0 x2 x3
            have hD : 0 ≤ D := by dsimp only [D]; exact ind_nonneg db 0 x3 x0
            have hA1 : A ≤ 1 := by dsimp only [A]; exact ind_le_one db 0 x0 x1
            have hC1 : C ≤ 1 := by dsimp only [C]; exact ind_le_one db 0 x2 x3
            have hAB : A * B ≤ 1 * B := Int.mul_le_mul hA1 (by omega) hB (by decide)
            have hCD : C * D ≤ 1 * D := Int.mul_le_mul hC1 (by omega) hD (by decide)
            have hm : A * B * (C * D) ≤ 1 * B * (1 * D) :=
              Int.mul_le_mul hAB hCD (Int.mul_nonneg hC hD) (Int.mul_nonneg (by decide) hB)
            simpa [Int.mul_assoc] using hm
    _ = (rsum n (fun x1 => rsum n (fun x2 => ind db 0 x1 x2))) *
        (rsum n (fun x3 => rsum n (fun x0 => ind db 0 x3 x0))) := by
            let K := rsum n (fun x3 => rsum n (fun x0 => ind db 0 x3 x0))
            calc
              rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x0 =>
                  ind db 0 x1 x2 * ind db 0 x3 x0))))
                  = rsum n (fun x1 => rsum n (fun x2 => ind db 0 x1 x2 * K)) := by
                      apply rsum_congr
                      intro x1 hx1
                      apply rsum_congr
                      intro x2 hx2
                      dsimp only [K]
                      rw [show (fun x3 => rsum n (fun x0 => ind db 0 x1 x2 * ind db 0 x3 x0)) =
                          (fun x3 => ind db 0 x1 x2 * rsum n (fun x0 => ind db 0 x3 x0)) by
                            funext x3
                            exact rsum_const_mul n (ind db 0 x1 x2) (fun x0 => ind db 0 x3 x0)]
                      exact rsum_const_mul n (ind db 0 x1 x2) (fun x3 => rsum n (fun x0 => ind db 0 x3 x0))
              _ = (rsum n (fun x1 => rsum n (fun x2 => ind db 0 x1 x2))) * K := by
                      calc
                        rsum n (fun x1 => rsum n (fun x2 => ind db 0 x1 x2 * K))
                            = rsum n (fun x1 => (rsum n (fun x2 => ind db 0 x1 x2)) * K) := by
                                apply rsum_congr
                                intro x1 hx1
                                exact rsum_mul_const n (fun x2 => ind db 0 x1 x2) K
                        _ = (rsum n (fun x1 => rsum n (fun x2 => ind db 0 x1 x2))) * K := by
                                exact rsum_mul_const n
                                  (fun x1 => rsum n (fun x2 => ind db 0 x1 x2)) K
    _ = (support n db ⟨0, 1, 2⟩ pattern b : Int) * (support n db ⟨0, 3, 0⟩ pattern b : Int) := by
            rw [← support_supp_atom n db b 1 2 (by simp [pattern]) (by simp [pattern]),
            ← support_supp_atom n db b 3 0 (by simp [pattern]) (by simp [pattern])]

theorem ind_zero_of_support_zero (n : Nat) (db : DB) (b : Bind) (src dst : Nat)
    (hs : src ∈ pattern.freeVars) (hd : dst ∈ pattern.freeVars)
    (hz : support n db ⟨0, src, dst⟩ pattern b = 0) :
    ∀ x y, x < n → y < n → ind db 0 x y = 0 := by
  have hz' : support n db ⟨0, 0, 1⟩ pattern b = 0 := by
    rw [← support_any n db b src dst hs hd]
    exact hz
  have hs0 : rsum n (fun u => rsum n (fun v => ind db 0 u v)) = 0 := by
    rw [support_supp n db 0 b]
    simp [hz']
  intro x y hx hy
  have hout := rsum_eq_zero_of_nonneg n (fun u => rsum n (fun v => ind db 0 u v))
    (fun u hu => rsum_nonneg n (fun v => ind db 0 u v) (fun v hv => ind_nonneg db 0 u v)) hs0 x hx
  exact rsum_eq_zero_of_nonneg n (fun v => ind db 0 x v)
    (fun v hv => ind_nonneg db 0 x v) hout y hy

theorem ref_zero_of_edge_zero (n : Nat) (db : DB) (b : Bind) (src dst : Nat)
    (hs : src ∈ pattern.freeVars) (hd : dst ∈ pattern.freeVars)
    (hz : support n db ⟨0, src, dst⟩ pattern b = 0) : reference pattern n (ind db) b = 0 := by
  have hall := ind_zero_of_support_zero n db b src dst hs hd hz
  rw [reference_reply]
  apply rsum_zero_of_all_zero
  intro x1 hx1
  apply rsum_zero_of_all_zero
  intro x2 hx2
  apply rsum_zero_of_all_zero
  intro x3 hx3
  apply rsum_zero_of_all_zero
  intro x0 hx0
  simp [hall x0 x1 hx0 hx1]

theorem collapsed_eq_full (bs : List (List Nat)) (hmem : bs ∈ partitions pattern.freeVars)
    (n : Nat) (db : DB) (b : Bind) :
  collapsed pattern n db b bs =
  rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e =>
    if constOnB bs a c d e then F4 db b a c d e else 0)))) := by
  simp [partitions, pattern] at hmem
  rcases hmem with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => F4 db b a c d e)))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => F4 db b a c d e))))
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro c hc
    apply rsum_congr
    intro d hd
    apply rsum_congr
    intro e he
    rfl
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun d => rsum n (fun e => F4 db b a a d e))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if c = a then F4 db b a c d e else 0))))
    rw [rsum4_swap23, rsum4_swap34]
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro d hd
    apply rsum_congr
    intro e he
    simpa using (rsum_chain1 n a ha (fun c => F4 db b a c d e)).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun c => rsum n (fun a => rsum n (fun e => F4 db b a c a e))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if d = a then F4 db b a c d e else 0))))
    rw [rsum4_swap12, rsum4_swap34]
    apply rsum_congr
    intro c hc
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro e he
    simpa using (rsum_chain1 n a ha (fun d => F4 db b a c d e)).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun c => rsum n (fun d => rsum n (fun a => F4 db b a c d a))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if e = a then F4 db b a c d e else 0))))
    rw [rsum4_swap12, rsum4_swap23]
    apply rsum_congr
    intro c hc
    apply rsum_congr
    intro d hd
    apply rsum_congr
    intro a ha
    simpa using (rsum_chain1 n a ha (fun e => F4 db b a c d e)).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun c => rsum n (fun e => F4 db b a c c e))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if d = c then F4 db b a c d e else 0))))
    rw [rsum4_swap34]
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro c hc
    apply rsum_congr
    intro e he
    simpa using (rsum_chain1 n c hc (fun d => F4 db b a c d e)).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun e => F4 db b a a a e)) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if c = a ∧ d = a then F4 db b a c d e else 0))))
    rw [rsum4_swap34, rsum4_swap23]
    simp only [ite_and_comm]
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro e he
    simpa using (rsum_chain2 n a a ha ha (fun c => (fun d => F4 db b a c d e))).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun c => rsum n (fun a => F4 db b a c c a)) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if d = c ∧ e = a then F4 db b a c d e else 0))))
    rw [rsum4_swap12]
    simp only [ite_and_comm]
    apply rsum_congr
    intro c hc
    apply rsum_congr
    intro a ha
    simpa using (rsum_chain2 n c a hc ha (fun d => (fun e => F4 db b a c d e))).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun d => rsum n (fun c => F4 db b a c d c))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if e = c then F4 db b a c d e else 0))))
    rw [rsum4_swap23]
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro d hd
    apply rsum_congr
    intro c hc
    simpa using (rsum_chain1 n c hc (fun e => F4 db b a c d e)).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun c => F4 db b a c a c)) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if d = a ∧ e = c then F4 db b a c d e else 0))))
    simp only [ite_and_comm]
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro c hc
    simpa using (rsum_chain2 n a c ha hc (fun d => (fun e => F4 db b a c d e))).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun d => rsum n (fun a => F4 db b a a d a)) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if c = a ∧ e = a then F4 db b a c d e else 0))))
    rw [rsum4_swap23, rsum4_swap12]
    simp only [ite_and_comm]
    apply rsum_congr
    intro d hd
    apply rsum_congr
    intro a ha
    simpa using (rsum_chain2 n a a ha ha (fun c => (fun e => F4 db b a c d e))).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun c => rsum n (fun d => F4 db b a c d d))) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if e = d then F4 db b a c d e else 0))))
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro c hc
    apply rsum_congr
    intro d hd
    simpa using (rsum_chain1 n d hd (fun e => F4 db b a c d e)).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun d => F4 db b a a d d)) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if c = a ∧ e = d then F4 db b a c d e else 0))))
    rw [rsum4_swap23]
    simp only [ite_and_comm]
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro d hd
    simpa using (rsum_chain2 n a d ha hd (fun c => (fun e => F4 db b a c d e))).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun c => rsum n (fun a => F4 db b a c a a)) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if d = a ∧ e = a then F4 db b a c d e else 0))))
    rw [rsum4_swap12]
    simp only [ite_and_comm]
    apply rsum_congr
    intro c hc
    apply rsum_congr
    intro a ha
    simpa using (rsum_chain2 n a a ha ha (fun d => (fun e => F4 db b a c d e))).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => rsum n (fun c => F4 db b a c c c)) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if d = c ∧ e = c then F4 db b a c d e else 0))))
    simp only [ite_and_comm]
    apply rsum_congr
    intro a ha
    apply rsum_congr
    intro c hc
    simpa using (rsum_chain2 n c c hc hc (fun d => (fun e => F4 db b a c d e))).symm
  · simp [collapsed, integrate, pattern, value, bind4, put, constOnB]
    change rsum n (fun a => F4 db b a a a a) =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e => if c = a ∧ d = a ∧ e = a then F4 db b a c d e else 0))))
    simp only [ite_and_comm]
    apply rsum_congr
    intro a ha
    simpa using (rsum_chain3 n a a a ha ha ha (fun c => (fun d => (fun e => F4 db b a c d e)))).symm

theorem coeff_id (a c d e : Nat) :
    ((partitions pattern.freeVars).map (fun bs =>
      mobius bs * (if constOnB bs a c d e then (1 : Int) else 0))).sum =
    (if [a, c, d, e].Nodup then (1 : Int) else 0) := by
  by_cases hac : c = a <;> by_cases had : d = a <;> by_cases hae : e = a <;>
    by_cases hcd : d = c <;> by_cases hce : e = c <;> by_cases hde : e = d
  all_goals
    simp [*, constOnB, bind4, pattern, put, partitions, mobius, factorial] <;> omega

theorem injective_eq_full (n : Nat) (db : DB) (b : Bind) :
    injective pattern n db b =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e =>
        if [a, c, d, e].Nodup then F4 db b a c d e else 0)))) := by
  simp [injective, integrate, pattern, value, put, F4, bind4, rsum]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6c1c91965a
