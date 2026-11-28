import TinylambOpt.ResearchProofs.SharedPairs.Pair_092936caac
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7625bc2442
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `CoLikes.CollisionCorrection` — `∀ n db b, injective pattern n db b = ((partitions
  pattern.freeVars).map (fun bs => mobius bs * collapsed pattern n db b bs)).sum`
- `CoLikes.FractionalCap` — `∀ n db b weights den, cover pattern weights den →
  (reference pattern n (fun r x y => if db r x y == 0 then 0 else 1) b).toNat ^ den ≤
  ((pattern.atoms.zip weights).map (fun (a,w) => support n db a pattern b ^ w)).prod`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.CoLikesCapsAndCollisionCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_092936caac.V1 (nodup3)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7625bc2442.V1 (T T_add T_congr T_const_mul T_distinct T_sub bin binding_domain_mem bindings bindings_fixed bindings_head bindings_nodup bindings_range bindings_sum carts carts_length carts_mem_cons carts_nodup domain domain_nodup e0 e1 encode encode_injective encode_mem_carts map_eq_on_mem nat_sum_congr nat_sum_const nodup_filter nodup_flatMap nodup_map ordinary_cover_bound pow_mono_of_pos prod_indicator put_get_other put_self reference_bin_count rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_ite_eq_single rsum_sub rsum_succ rsum_zero satBindings satisfies sum_congr sum_filter_indicator sum_flatMap supportList supportList_length supportList_mem supportList_nodup triple_ie_point)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.CoLikes

/-!
  The two remaining CoLikes goals.  `FractionalCap` is the fractional
  edge-cover (AGM) bound and `CollisionCorrection` is the Möbius inversion
  formula for equality partitions.  Both are true; the proofs below are
  self-contained and use only Std lists and finite sums.
-/

/-! ## Finite-sum infrastructure -/


















/-- The product of the five CoLikes edge indicators at a binding. -/
private def Fdb (db : DB) (bd : Bind) (a c d : Nat) : Int :=
  db 0 d a * db 0 (bd 1) a * db 0 (bd 1) c * db 0 d c * db 2 d (bd 1)

private theorem injective_as_T (n : Nat) (db : DB) (bd : Bind) :
    injective pattern n db bd =
      T n (fun a c d =>
        if a ≠ c ∧ a ≠ d ∧ c ≠ d then Fdb db bd a c d else 0) := by
  unfold injective T rsum
  simp [Fdb, pattern, integrate, value, put, nodup3, Int.mul_assoc, and_assoc]

private theorem collapsed_all (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[2], [3], [0]] = T n (Fdb db bd) := by
  unfold collapsed T rsum
  simp [Fdb, pattern, integrate, value, put, Int.mul_assoc]

private theorem T_eq12 (n : Nat) (F : Nat → Nat → Nat → Int) :
    T n (fun a c d => if c = a then F a c d else 0) =
      rsum n (fun a => rsum n (fun d => F a a d)) := by
  unfold T
  apply rsum_congr
  intro a ha
  rw [show (fun c => rsum n (fun d => if c = a then F a c d else 0)) =
      (fun c => if c = a then rsum n (fun d => F a c d) else 0) by
    funext c
    by_cases h : c = a
    · simp [h]
    · simp [h]
      rw [rsum_zero]]
  rw [rsum_ite_eq_single n a ha]

private theorem T_eq13 (n : Nat) (F : Nat → Nat → Nat → Int) :
    T n (fun a c d => if d = a then F a c d else 0) =
      rsum n (fun a => rsum n (fun c => F a c a)) := by
  unfold T
  apply rsum_congr
  intro a ha
  rw [show (fun c => rsum n (fun d => if d = a then F a c d else 0)) =
      (fun c => rsum n (fun d => if d = a then F a c d else 0)) by rfl]
  apply rsum_congr
  intro c hc
  exact rsum_ite_eq_single n a ha (fun d => F a c d)

private theorem T_eq23 (n : Nat) (F : Nat → Nat → Nat → Int) :
    T n (fun a c d => if d = c then F a c d else 0) =
      rsum n (fun a => rsum n (fun c => F a c c)) := by
  unfold T
  apply rsum_congr
  intro a ha
  apply rsum_congr
  intro c hc
  exact rsum_ite_eq_single n c hc (fun d => F a c d)

private theorem T_eqall (n : Nat) (F : Nat → Nat → Nat → Int) :
    T n (fun a c d => if a = c ∧ a = d ∧ c = d then F a c d else 0) =
      rsum n (fun a => F a a a) := by
  unfold T
  apply rsum_congr
  intro a ha
  rw [show (fun c => rsum n (fun d =>
      if a = c ∧ a = d ∧ c = d then F a c d else 0)) =
      (fun c => if c = a then rsum n (fun d => if d = a then F a c d else 0) else 0) by
    funext c
    by_cases hca : c = a
    · subst c
      simp only [if_true, and_self]
      apply rsum_congr
      intro d hd
      by_cases hda : d = a
      · simp [hda]
      · have had : a ≠ d := by omega
        simp [hda, had]
    · simp [hca, Ne.symm hca]
      rw [rsum_zero]]
  rw [rsum_ite_eq_single n a ha]
  exact rsum_ite_eq_single n a ha (fun d => F a a d)

private theorem collapsed_pair12_raw (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[2, 3], [0]] =
      rsum n (fun a => rsum n (fun d => Fdb db bd a a d)) := by
  unfold collapsed rsum
  simp [Fdb, pattern, integrate, value, put, Int.mul_assoc]

private theorem collapsed_pair12 (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[2, 3], [0]] =
      T n (fun a c d => if c = a then Fdb db bd a c d else 0) := by
  rw [collapsed_pair12_raw, T_eq12]

private theorem collapsed_pair13_raw (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[3], [2, 0]] =
      rsum n (fun c => rsum n (fun a => Fdb db bd a c a)) := by
  unfold collapsed rsum
  simp [Fdb, pattern, integrate, value, put, Int.mul_assoc]

private theorem collapsed_pair13 (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[3], [2, 0]] =
      T n (fun a c d => if d = a then Fdb db bd a c d else 0) := by
  rw [collapsed_pair13_raw, rsum_comm, T_eq13]

private theorem collapsed_pair23_raw (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[2], [3, 0]] =
      rsum n (fun a => rsum n (fun c => Fdb db bd a c c)) := by
  unfold collapsed rsum
  simp [Fdb, pattern, integrate, value, put, Int.mul_assoc]

private theorem collapsed_pair23 (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[2], [3, 0]] =
      T n (fun a c d => if d = c then Fdb db bd a c d else 0) := by
  rw [collapsed_pair23_raw, T_eq23]

private theorem collapsed_triple_raw (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[2, 3, 0]] = rsum n (fun a => Fdb db bd a a a) := by
  unfold collapsed rsum
  simp [Fdb, pattern, integrate, value, put, Int.mul_assoc]

private theorem collapsed_triple (n : Nat) (db : DB) (bd : Bind) :
    collapsed pattern n db bd [[2, 3, 0]] =
      T n (fun a c d => if a = c ∧ a = d ∧ c = d then Fdb db bd a c d else 0) := by
  rw [collapsed_triple_raw, T_eqall]

private theorem partitions_CoLikes :
    partitions pattern.freeVars =
      [[[2], [3], [0]], [[2, 3], [0]], [[3], [2, 0]], [[2], [3, 0]], [[2, 3, 0]]] := by
  decide

private theorem mobius_singleton : mobius [[2], [3], [0]] = 1 := by decide
private theorem mobius_pair12 : mobius [[2, 3], [0]] = -1 := by decide
private theorem mobius_pair13 : mobius [[3], [2, 0]] = -1 := by decide
private theorem mobius_pair23 : mobius [[2], [3, 0]] = -1 := by decide
private theorem mobius_triple : mobius [[2, 3, 0]] = 2 := by decide

/-! ## Finite-support injection machinery for cover bounds -/




































theorem sound_CollisionCorrection :
    TinylambOpt.ResearchGoals.Atlas.JoinPlans.CoLikes.CollisionCorrection.Goal := by
  intro n db bd
  rw [injective_as_T n db bd, T_distinct n (Fdb db bd)]
  rw [partitions_CoLikes]
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
  rw [collapsed_all n db bd, collapsed_pair12 n db bd, collapsed_pair13 n db bd,
    collapsed_pair23 n db bd, collapsed_triple n db bd]
  rw [mobius_singleton, mobius_pair12, mobius_pair13, mobius_pair23, mobius_triple]
  simp only [Int.mul_one, Int.neg_one_mul, Int.ofNat_eq_coe, Int.reduceMul, Int.reduceNeg]
  omega

/-! ## FractionalCap: AGM bound via integral covers -/

private theorem list5_of_length5 {α : Type} (l : List α) (h : l.length = 5) :
    ∃ a b c d e, l = [a, b, c, d, e] := by
  cases l with
  | nil => simp at h
  | cons a l =>
      cases l with
      | nil => simp at h
      | cons b l =>
          cases l with
          | nil => simp at h
          | cons c l =>
              cases l with
              | nil => simp at h
              | cons d l =>
                  cases l with
                  | nil => simp at h
                  | cons e l =>
                      cases l with
                      | nil => exact ⟨a, b, c, d, e, rfl⟩
                      | cons f l => simp at h

private def e2 : Atom := ⟨0, 1, 3⟩
private def e3 : Atom := ⟨0, 0, 3⟩
private def e4 : Atom := ⟨2, 0, 1⟩

private def C1 : List Atom := [e0, e2]
private def C2 : List Atom := [e0, e3]
private def C3 : List Atom := [e1, e3]
private def C4 : List Atom := [e1, e2, e4]


theorem sound_FractionalCap :
    TinylambOpt.ResearchGoals.Atlas.JoinPlans.CoLikes.FractionalCap.Goal := by
  intro n db bd weights den hcov
  rcases hcov with ⟨hdenpos, hlen, hc⟩
  rcases list5_of_length5 weights (by simpa [pattern] using hlen) with
    ⟨w0, w1, w2, w3, w4, rfl⟩
  have h0 : den ≤ w0 + w1 := by
    have hh := hc 2 (by simp [pattern])
    simpa [pattern] using hh
  have h2 : den ≤ w2 + w3 := by
    have hh := hc 3 (by simp [pattern])
    simpa [pattern] using hh
  have h3 : den ≤ w0 + w3 + w4 := by
    have hh := hc 0 (by simp [pattern])
    have hh' : den ≤ w0 + (w3 + w4) := by simpa [pattern] using hh
    omega
  let A := den - min den w0
  let B := den - min den w3
  let dd := (A + B) - den
  let aa := B - dd
  let cc := A - dd
  let bb := den - B - cc
  have harith : aa + bb + cc + dd = den ∧
      aa + bb ≤ w0 ∧ cc + dd ≤ w1 ∧ aa + dd ≤ w2 ∧ bb + cc ≤ w3 ∧ dd ≤ w4 := by
    dsimp [aa, bb, cc, dd, A, B]
    omega
  let S (e : Atom) := support n db e pattern bd
  let L := (satBindings pattern n db bd).length
  have hb1 : L ≤ S e0 * S e2 := by
    dsimp [L, S]
    simpa [C1] using
      (ordinary_cover_bound pattern n db bd C1
        (by
          intro v hv
          simp [pattern] at hv
          rcases hv with rfl | rfl | rfl <;> simp [C1, e0, e1, e2, e3, e4])
        (by
          intro a ha
          simp [C1] at ha ⊢
          rcases ha with rfl | rfl <;> simp [e0, e2, pattern])
        (by decide))
  have hb2 : L ≤ S e0 * S e3 := by
    dsimp [L, S]
    simpa [C2] using
      (ordinary_cover_bound pattern n db bd C2
        (by
          intro v hv
          simp [pattern] at hv
          rcases hv with rfl | rfl | rfl <;> simp [C2, e0, e1, e2, e3, e4])
        (by
          intro a ha
          simp [C2] at ha ⊢
          rcases ha with rfl | rfl <;> simp [e0, e3, pattern])
        (by decide))
  have hb3 : L ≤ S e1 * S e3 := by
    dsimp [L, S]
    simpa [C3] using
      (ordinary_cover_bound pattern n db bd C3
        (by
          intro v hv
          simp [pattern] at hv
          rcases hv with rfl | rfl | rfl <;> simp [C3, e0, e1, e2, e3, e4])
        (by
          intro a ha
          simp [C3] at ha ⊢
          rcases ha with rfl | rfl <;> simp [e1, e3, pattern])
        (by decide))
  have hb4 : L ≤ S e1 * S e2 * S e4 := by
    dsimp [L, S]
    simpa [C4, Nat.mul_assoc] using
      (ordinary_cover_bound pattern n db bd C4
        (by
          intro v hv
          simp [pattern] at hv
          rcases hv with rfl | rfl | rfl <;> simp [C4, e0, e1, e2, e3, e4])
        (by
          intro a ha
          simp [C4] at ha ⊢
          rcases ha with rfl | rfl | rfl <;> simp [e1, e2, e4, pattern])
        (by decide))
  have href : (reference pattern n (fun r x y => if db r x y == 0 then 0 else 1) bd).toNat = L := by
    have hbin : (fun r x y : Nat => if db r x y == 0 then (0 : Int) else 1) = bin db := by
      funext r x y
      simp [bin, beq_iff_eq]
    rw [hbin]
    dsimp [L]
    exact congrArg Int.toNat (reference_bin_count pattern n db bd)
  have hRHS :
      ((pattern.atoms.zip [w0, w1, w2, w3, w4]).map
        (fun (a, w) => support n db a pattern bd ^ w)).prod =
      S e0 ^ w0 * S e1 ^ w1 * S e2 ^ w2 * S e3 ^ w3 * S e4 ^ w4 := by
    simp [pattern, S, e0, e1, e2, e3, e4, Nat.mul_assoc]
  rw [href, hRHS]
  by_cases hL0 : L = 0
  · rw [hL0]
    simp [hdenpos]
  · have hLpos : 0 < L := Nat.pos_of_ne_zero hL0
    have hSpos : ∀ e ∈ pattern.atoms, 0 < support n db e pattern bd := by
      intro e he
      have hlenpos : 0 < (satBindings pattern n db bd).length := by simpa [L] using hLpos
      obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil _ ((List.length_pos_iff).mp hlenpos)
      have hxbind : x ∈ bindings n pattern.freeVars bd := (List.mem_filter.mp hx).1
      have hsat : satisfies pattern (bin db) x = true := (List.mem_filter.mp hx).2
      have hnz : db e.rel (x e.src) (x e.dst) != 0 := by
        have hall : pattern.atoms.all (fun t => value (bin db) t x != 0) = true := hsat
        simpa [value, bin, beq_iff_eq] using (List.all_eq_true.mp hall e he)
      have hmemsl := supportList_mem pattern n db bd e x hxbind hnz
      have hslne : supportList pattern n db bd e ≠ [] := by
        intro hnil
        have hnot : (x e.src, x e.dst) ∉ supportList pattern n db bd e := by simp [hnil]
        exact hnot hmemsl
      have hslpos : 0 < (supportList pattern n db bd e).length :=
        (List.length_pos_iff).mpr hslne
      rw [supportList_length] at hslpos
      exact hslpos
    have hS0p : 0 < S e0 := by
      dsimp [S]
      exact hSpos e0 (by simp [e0, pattern])
    have hS1p : 0 < S e1 := by
      dsimp [S]
      exact hSpos e1 (by simp [e1, pattern])
    have hS2p : 0 < S e2 := by
      dsimp [S]
      exact hSpos e2 (by simp [e2, pattern])
    have hS3p : 0 < S e3 := by
      dsimp [S]
      exact hSpos e3 (by simp [e3, pattern])
    have hS4p : 0 < S e4 := by
      dsimp [S]
      exact hSpos e4 (by simp [e4, pattern])
    have hm0 : S e0 ^ (aa + bb) ≤ S e0 ^ w0 := pow_mono_of_pos hS0p harith.2.1
    have hm1 : S e1 ^ (cc + dd) ≤ S e1 ^ w1 := pow_mono_of_pos hS1p harith.2.2.1
    have hm2 : S e2 ^ (aa + dd) ≤ S e2 ^ w2 := pow_mono_of_pos hS2p harith.2.2.2.1
    have hm3 : S e3 ^ (bb + cc) ≤ S e3 ^ w3 := pow_mono_of_pos hS3p harith.2.2.2.2.1
    have hm4 : S e4 ^ dd ≤ S e4 ^ w4 := pow_mono_of_pos hS4p harith.2.2.2.2.2
    have hpow : L ^ den ≤ (S e0 * S e2)^aa * (S e0 * S e3)^bb *
        (S e1 * S e3)^cc * (S e1 * S e2 * S e4)^dd := by
      calc
        L ^ den = L^aa * L^bb * L^cc * L^dd := by
          rw [← harith.1]
          repeat rw [Nat.pow_add]
        _ ≤ (S e0 * S e2)^aa * (S e0 * S e3)^bb *
            (S e1 * S e3)^cc * (S e1 * S e2 * S e4)^dd := by
          apply Nat.mul_le_mul
          · apply Nat.mul_le_mul
            · apply Nat.mul_le_mul
              · exact Nat.pow_le_pow_left hb1 aa
              · exact Nat.pow_le_pow_left hb2 bb
            · exact Nat.pow_le_pow_left hb3 cc
          · exact Nat.pow_le_pow_left hb4 dd
    have hprod :
        (S e0 * S e2)^aa * (S e0 * S e3)^bb *
          (S e1 * S e3)^cc * (S e1 * S e2 * S e4)^dd =
        S e0 ^ (aa + bb) * S e1 ^ (cc + dd) * S e2 ^ (aa + dd) *
          S e3 ^ (bb + cc) * S e4 ^ dd := by
      calc
        (S e0 * S e2)^aa * (S e0 * S e3)^bb *
            (S e1 * S e3)^cc * (S e1 * S e2 * S e4)^dd
            = (S e0^aa * S e0^bb) * (S e1^cc * S e1^dd) *
                (S e2^aa * S e2^dd) * (S e3^bb * S e3^cc) * S e4^dd := by
                  simp only [Nat.mul_pow]
                  ac_rfl
        _ = S e0 ^ (aa + bb) * S e1 ^ (cc + dd) * S e2 ^ (aa + dd) *
              S e3 ^ (bb + cc) * S e4 ^ dd := by
              rw [Nat.pow_add, Nat.pow_add, Nat.pow_add, Nat.pow_add]
    calc
      L ^ den ≤ (S e0 * S e2)^aa * (S e0 * S e3)^bb *
          (S e1 * S e3)^cc * (S e1 * S e2 * S e4)^dd := hpow
      _ = S e0 ^ (aa + bb) * S e1 ^ (cc + dd) * S e2 ^ (aa + dd) *
          S e3 ^ (bb + cc) * S e4 ^ dd := hprod
      _ ≤ S e0 ^ w0 * S e1 ^ w1 * S e2 ^ w2 * S e3 ^ w3 * S e4 ^ w4 := by
          apply Nat.mul_le_mul
          · apply Nat.mul_le_mul
            · apply Nat.mul_le_mul
              · apply Nat.mul_le_mul
                · exact hm0
                · exact hm1
              · exact hm2
            · exact hm3
          · exact hm4

end TinylambOpt.ResearchProofs.Atlas.JoinPlans.CoLikesCapsAndCollisionCorrection
