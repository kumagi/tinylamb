import TinylambOpt.ResearchProofs.SharedPairs.Pair_f05c50277a
import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d3b6da1347

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `PromoInventory.FractionalCap` — `∀ n db b weights den, cover pattern weights den →
  (reference pattern n (fun r x y => if db r x y == 0 then 0 else 1) b).toNat ^ den ≤
  ((pattern.atoms.zip weights).map (fun (a,w) => support n db a pattern b ^ w)).prod`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.PromoInventoryFractionalCap
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d3b6da1347.V1 (e0 e1)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f05c50277a.V1 (bin binding_domain_mem bindings bindings_fixed bindings_nodup bindings_range bindings_sum carts carts_length carts_mem_cons domain domain_nodup encode encode_injective encode_mem_carts list6_of_length6 map_eq_on_mem nat_sum_congr nat_sum_const nodup_filter nodup_flatMap nodup_map ordinary_cover_bound pow_mono_of_pos prod_indicator put_get_other put_self reference_bin_count rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_sub rsum_succ rsum_zero satBindings satisfies sum_congr sum_filter_indicator sum_flatMap supportList supportList_length supportList_mem supportList_nodup)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.PromoInventory









private theorem rsum_ite_eq_single (n a : Nat) (ha : a < n) (f : Nat → Int) :
    rsum n (fun x => if x = a then f x else 0) = f a := by
  induction n with
  | zero => omega
  | succ n ih =>
      rw [rsum_succ]
      by_cases h : a = n
      · subst a
        have hzero : rsum n (fun x => if x = n then f x else 0) =
            rsum n (fun _ => (0 : Int)) := by
          apply rsum_congr
          intro x hx
          have hxn : x ≠ n := by omega
          simp [hxn]
        rw [hzero, rsum_zero]
        simp
      · have han : a < n := by omega
        rw [ih han]
        have hne : ¬ n = a := by omega
        simp [h, hne]

/-- Triple sum in the physical elimination order of `pattern.freeVars = [2,3,0]`. -/
private def T (n : Nat) (F : Nat → Nat → Nat → Int) : Int :=
  rsum n (fun a => rsum n (fun c => rsum n (fun d => F a c d)))

private theorem T_add (n : Nat) (F G : Nat → Nat → Nat → Int) :
    T n (fun a c d => F a c d + G a c d) = T n F + T n G := by
  unfold T
  rw [show (fun a => rsum n (fun c => rsum n (fun d =>
      F a c d + G a c d))) =
      (fun a => rsum n (fun c => rsum n (fun d => F a c d)) +
        rsum n (fun c => rsum n (fun d => G a c d))) by
    funext a
    rw [show (fun c => rsum n (fun d => F a c d + G a c d)) =
        (fun c => rsum n (fun d => F a c d) + rsum n (fun d => G a c d)) by
      funext c
      rw [rsum_add]]
    rw [rsum_add]]
  rw [rsum_add]

private theorem T_sub (n : Nat) (F G : Nat → Nat → Nat → Int) :
    T n (fun a c d => F a c d - G a c d) = T n F - T n G := by
  unfold T
  rw [show (fun a => rsum n (fun c => rsum n (fun d =>
      F a c d - G a c d))) =
      (fun a => rsum n (fun c => rsum n (fun d => F a c d)) -
        rsum n (fun c => rsum n (fun d => G a c d))) by
    funext a
    rw [show (fun c => rsum n (fun d => F a c d - G a c d)) =
        (fun c => rsum n (fun d => F a c d) - rsum n (fun d => G a c d)) by
      funext c
      rw [rsum_sub]]
    rw [rsum_sub]]
  rw [rsum_sub]

private theorem T_const_mul (n : Nat) (c0 : Int) (F : Nat → Nat → Nat → Int) :
    T n (fun a c d => c0 * F a c d) = c0 * T n F := by
  unfold T
  rw [show (fun a => rsum n (fun c => rsum n (fun d =>
      c0 * F a c d))) =
      (fun a => c0 * rsum n (fun c => rsum n (fun d => F a c d))) by
    funext a
    rw [show (fun c => rsum n (fun d => c0 * F a c d)) =
        (fun c => c0 * rsum n (fun d => F a c d)) by
      funext c
      rw [rsum_const_mul]]
    rw [rsum_const_mul]]
  rw [rsum_const_mul]

private theorem T_congr (n : Nat) {F G : Nat → Nat → Nat → Int}
    (h : ∀ a c d, F a c d = G a c d) : T n F = T n G := by
  unfold T
  apply rsum_congr
  intro a ha
  apply rsum_congr
  intro c hc
  apply rsum_congr
  intro d hd
  exact h a c d

private theorem triple_ie_point (a c d : Nat) (F : Int) :
    (if a ≠ c ∧ a ≠ d ∧ c ≠ d then F else 0) =
      F - (if c = a then F else 0) - (if d = a then F else 0) -
        (if d = c then F else 0) +
          2 * (if a = c ∧ a = d ∧ c = d then F else 0) := by
  by_cases hac : a = c
  · by_cases had : a = d
    · have hcd : c = d := by omega
      simp [hac, had, hcd, eq_comm] <;> omega
    · by_cases hcd : c = d
      · have : a = d := by omega
        contradiction
      · simp [hac, had, hcd, eq_comm] <;> omega
  · by_cases had : a = d
    · by_cases hcd : c = d
      · have : a = c := by omega
        contradiction
      · simp [hac, had, hcd, eq_comm] <;> omega
    · by_cases hcd : c = d
      · simp [hac, had, hcd, eq_comm] <;> omega
      · simp [hac, had, hcd, eq_comm] <;> omega

private theorem T_distinct (n : Nat) (F : Nat → Nat → Nat → Int) :
    T n (fun a c d => if a ≠ c ∧ a ≠ d ∧ c ≠ d then F a c d else 0) =
      T n F - T n (fun a c d => if c = a then F a c d else 0) -
        T n (fun a c d => if d = a then F a c d else 0) -
          T n (fun a c d => if d = c then F a c d else 0) +
            2 * T n (fun a c d =>
              if a = c ∧ a = d ∧ c = d then F a c d else 0) := by
  rw [show (fun a c d =>
      (if a ≠ c ∧ a ≠ d ∧ c ≠ d then F a c d else 0)) =
      (fun a c d =>
        F a c d - (if c = a then F a c d else 0) -
          (if d = a then F a c d else 0) - (if d = c then F a c d else 0) +
            2 * (if a = c ∧ a = d ∧ c = d then F a c d else 0)) by
    funext a c d
    exact triple_ie_point a c d (F a c d)]
  rw [T_add]
  rw [T_sub, T_sub, T_sub, T_const_mul]

/-! ## Finite-support injection machinery for cover bounds -/









private theorem bindings_head (n : Nat) (v : Nat) (vs : List Nat) (b : Bind)
    (hvs : v ∉ vs) : ∀ y ∈ bindings n (v :: vs) b, ∃ x ∈ List.range n, y v = x := by
  intro y hy
  rcases List.mem_flatMap.mp hy with ⟨x, hx, hy⟩
  exact ⟨x, hx, (bindings_fixed n vs (put b v x) y hy v hvs).trans (put_self b v x)⟩












private theorem carts_nodup {α} (ls : List (List α)) (h : ∀ l ∈ ls, l.Nodup) :
    (carts ls).Nodup := by
  induction ls with
  | nil => simp [carts]
  | cons l ls ih =>
      rw [carts]
      apply nodup_flatMap
      · exact h l (by simp)
      · intro x hx
        apply nodup_map
        · intro a ha b hb hab
          exact List.cons.inj hab |>.2
        · exact ih (fun k hk => h k (by simp [hk]))
      · intro x hx y hy hxy a ha b hb hab
        rcases List.mem_map.mp ha with ⟨as, _, has⟩
        rcases List.mem_map.mp hb with ⟨bs, _, hbs⟩
        rw [← has, ← hbs] at hab
        exact hxy (List.cons.inj hab).1














/-! ## FractionalCap: seven integral covers decompose every fractional cover -/


private def e2 : Atom := ⟨0, 2, 3⟩
private def e3 : Atom := ⟨0, 3, 0⟩
private def e4 : Atom := ⟨2, 0, 2⟩
private def e5 : Atom := ⟨1, 1, 3⟩

private def C1 : List Atom := [e0, e2]
private def C2 : List Atom := [e1, e3]
private def C3 : List Atom := [e1, e2, e4]
private def C4 : List Atom := [e0, e3, e4]
private def C5 : List Atom := [e0, e1, e5]
private def C6 : List Atom := [e2, e3, e5]
private def C7 : List Atom := [e4, e5]

private theorem cover_of_C1 : ∀ v ∈ pattern.freeVars, ∃ a ∈ C1, a.src = v ∨ a.dst = v := by
  intro v hv
  simp [pattern] at hv
  rcases hv with rfl | rfl | rfl | rfl <;> simp [C1, e0, e1, e2, e3, e4, e5]
private theorem cover_of_C2 : ∀ v ∈ pattern.freeVars, ∃ a ∈ C2, a.src = v ∨ a.dst = v := by
  intro v hv
  simp [pattern] at hv
  rcases hv with rfl | rfl | rfl | rfl <;> simp [C2, e0, e1, e2, e3, e4, e5]
private theorem cover_of_C3 : ∀ v ∈ pattern.freeVars, ∃ a ∈ C3, a.src = v ∨ a.dst = v := by
  intro v hv
  simp [pattern] at hv
  rcases hv with rfl | rfl | rfl | rfl <;> simp [C3, e0, e1, e2, e3, e4, e5]
private theorem cover_of_C4 : ∀ v ∈ pattern.freeVars, ∃ a ∈ C4, a.src = v ∨ a.dst = v := by
  intro v hv
  simp [pattern] at hv
  rcases hv with rfl | rfl | rfl | rfl <;> simp [C4, e0, e1, e2, e3, e4, e5]
private theorem cover_of_C5 : ∀ v ∈ pattern.freeVars, ∃ a ∈ C5, a.src = v ∨ a.dst = v := by
  intro v hv
  simp [pattern] at hv
  rcases hv with rfl | rfl | rfl | rfl <;> simp [C5, e0, e1, e2, e3, e4, e5]
private theorem cover_of_C6 : ∀ v ∈ pattern.freeVars, ∃ a ∈ C6, a.src = v ∨ a.dst = v := by
  intro v hv
  simp [pattern] at hv
  rcases hv with rfl | rfl | rfl | rfl <;> simp [C6, e0, e1, e2, e3, e4, e5]
private theorem cover_of_C7 : ∀ v ∈ pattern.freeVars, ∃ a ∈ C7, a.src = v ∨ a.dst = v := by
  intro v hv
  simp [pattern] at hv
  rcases hv with rfl | rfl | rfl | rfl <;> simp [C7, e0, e1, e2, e3, e4, e5]

private theorem atoms_of_C1 : ∀ a ∈ C1, a ∈ pattern.atoms := by
  intro a ha
  simp [C1, e0, e2, pattern] at ha ⊢
  rcases ha with rfl | rfl <;> simp
private theorem atoms_of_C2 : ∀ a ∈ C2, a ∈ pattern.atoms := by
  intro a ha
  simp [C2, e1, e3, pattern] at ha ⊢
  rcases ha with rfl | rfl <;> simp
private theorem atoms_of_C3 : ∀ a ∈ C3, a ∈ pattern.atoms := by
  intro a ha
  simp [C3, e1, e2, e4, pattern] at ha ⊢
  rcases ha with rfl | rfl | rfl <;> simp
private theorem atoms_of_C4 : ∀ a ∈ C4, a ∈ pattern.atoms := by
  intro a ha
  simp [C4, e0, e3, e4, pattern] at ha ⊢
  rcases ha with rfl | rfl | rfl <;> simp
private theorem atoms_of_C5 : ∀ a ∈ C5, a ∈ pattern.atoms := by
  intro a ha
  simp [C5, e0, e1, e5, pattern] at ha ⊢
  rcases ha with rfl | rfl | rfl <;> simp
private theorem atoms_of_C6 : ∀ a ∈ C6, a ∈ pattern.atoms := by
  intro a ha
  simp [C6, e2, e3, e5, pattern] at ha ⊢
  rcases ha with rfl | rfl | rfl <;> simp
private theorem atoms_of_C7 : ∀ a ∈ C7, a ∈ pattern.atoms := by
  intro a ha
  simp [C7, e4, e5, pattern] at ha ⊢
  rcases ha with rfl | rfl <;> simp

private theorem pattern_fv_nodup : pattern.freeVars.Nodup := by native_decide

private theorem cover_decomp : ∀ den w0 w1 w2 w3 w4 w5 : Nat,
    den ≤ w0 + w3 + w4 → den ≤ w0 + w1 + w5 →
    den ≤ w1 + w2 + w4 → den ≤ w2 + w3 + w5 →
    ∃ t1 t2 t3 t4 t5 t6 t7 : Nat,
      t1 + t2 + t3 + t4 + t5 + t6 + t7 = den ∧
      t1 + t4 + t5 ≤ w0 ∧ t2 + t3 + t5 ≤ w1 ∧
      t1 + t3 + t6 ≤ w2 ∧ t2 + t4 + t6 ≤ w3 ∧
      t3 + t4 + t7 ≤ w4 ∧ t5 + t6 + t7 ≤ w5 := by
  intro den
  induction den with
  | zero =>
      intro w0 w1 w2 w3 w4 w5 h0 h1 h2 h3
      exact ⟨0, 0, 0, 0, 0, 0, 0, by simp⟩
  | succ den ih =>
      intro w0 w1 w2 w3 w4 w5 h0 h1 h2 h3
      by_cases hC1 : 0 < w0 ∧ 0 < w2
      · rcases ih (w0-1) w1 (w2-1) w3 w4 w5 (by omega) (by omega) (by omega) (by omega)
          with ⟨a, b, c, d, e, f, g, hs, hu0, hu1, hu2, hu3, hu4, hu5⟩
        refine ⟨a+1, b, c, d, e, f, g, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega
      · by_cases hC2 : 0 < w1 ∧ 0 < w3
        · rcases ih w0 (w1-1) w2 (w3-1) w4 w5 (by omega) (by omega) (by omega) (by omega)
            with ⟨a, b, c, d, e, f, g, hs, hu0, hu1, hu2, hu3, hu4, hu5⟩
          refine ⟨a, b+1, c, d, e, f, g, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega
        · by_cases hC3 : 0 < w1 ∧ 0 < w2 ∧ 0 < w4
          · rcases ih w0 (w1-1) (w2-1) w3 (w4-1) w5 (by omega) (by omega) (by omega) (by omega)
              with ⟨a, b, c, d, e, f, g, hs, hu0, hu1, hu2, hu3, hu4, hu5⟩
            refine ⟨a, b, c+1, d, e, f, g, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega
          · by_cases hC4 : 0 < w0 ∧ 0 < w3 ∧ 0 < w4
            · rcases ih (w0-1) w1 w2 (w3-1) (w4-1) w5 (by omega) (by omega) (by omega) (by omega)
                with ⟨a, b, c, d, e, f, g, hs, hu0, hu1, hu2, hu3, hu4, hu5⟩
              refine ⟨a, b, c, d+1, e, f, g, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega
            · by_cases hC5 : 0 < w0 ∧ 0 < w1 ∧ 0 < w5
              · rcases ih (w0-1) (w1-1) w2 w3 w4 (w5-1) (by omega) (by omega) (by omega) (by omega)
                  with ⟨a, b, c, d, e, f, g, hs, hu0, hu1, hu2, hu3, hu4, hu5⟩
                refine ⟨a, b, c, d, e+1, f, g, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega
              · by_cases hC6 : 0 < w2 ∧ 0 < w3 ∧ 0 < w5
                · rcases ih w0 w1 (w2-1) (w3-1) w4 (w5-1) (by omega) (by omega) (by omega) (by omega)
                    with ⟨a, b, c, d, e, f, g, hs, hu0, hu1, hu2, hu3, hu4, hu5⟩
                  refine ⟨a, b, c, d, e, f+1, g, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega
                · have hC7 : 0 < w4 ∧ 0 < w5 := by omega
                  rcases ih w0 w1 w2 w3 (w4-1) (w5-1) (by omega) (by omega) (by omega) (by omega)
                    with ⟨a, b, c, d, e, f, g, hs, hu0, hu1, hu2, hu3, hu4, hu5⟩
                  refine ⟨a, b, c, d, e, f, g+1, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;> omega


theorem sound_FractionalCap :
    TinylambOpt.ResearchGoals.Atlas.JoinPlans.PromoInventory.FractionalCap.Goal := by
  intro n db b weights den hcov
  rcases hcov with ⟨hdenpos, hlen, hc⟩
  rcases list6_of_length6 weights (by simpa [pattern] using hlen) with
    ⟨w0, w1, w2, w3, w4, w5, rfl⟩
  have h0 : den ≤ w0 + w3 + w4 := by
    have hh := hc 0 (by simp [pattern])
    simp [pattern] at hh
    omega
  have h1 : den ≤ w0 + w1 + w5 := by
    have hh := hc 1 (by simp [pattern])
    simp [pattern] at hh
    omega
  have h2 : den ≤ w1 + w2 + w4 := by
    have hh := hc 2 (by simp [pattern])
    simp [pattern] at hh
    omega
  have h3 : den ≤ w2 + w3 + w5 := by
    have hh := hc 3 (by simp [pattern])
    simp [pattern] at hh
    omega
  rcases cover_decomp den w0 w1 w2 w3 w4 w5 h0 h1 h2 h3 with
    ⟨t1, t2, t3, t4, t5, t6, t7, hsum, hu0, hu1, hu2, hu3, hu4, hu5⟩
  let S (e : Atom) := support n db e pattern b
  let L := (satBindings pattern n db b).length
  have hb1 : L ≤ S e0 * S e2 := by
    dsimp [L, S]
    simpa [C1] using
      (ordinary_cover_bound pattern n db b C1 cover_of_C1 atoms_of_C1 pattern_fv_nodup)
  have hb2 : L ≤ S e1 * S e3 := by
    dsimp [L, S]
    simpa [C2] using
      (ordinary_cover_bound pattern n db b C2 cover_of_C2 atoms_of_C2 pattern_fv_nodup)
  have hb3 : L ≤ S e1 * S e2 * S e4 := by
    dsimp [L, S]
    simpa [C3, Nat.mul_assoc] using
      (ordinary_cover_bound pattern n db b C3 cover_of_C3 atoms_of_C3 pattern_fv_nodup)
  have hb4 : L ≤ S e0 * S e3 * S e4 := by
    dsimp [L, S]
    simpa [C4, Nat.mul_assoc] using
      (ordinary_cover_bound pattern n db b C4 cover_of_C4 atoms_of_C4 pattern_fv_nodup)
  have hb5 : L ≤ S e0 * S e1 * S e5 := by
    dsimp [L, S]
    simpa [C5, Nat.mul_assoc] using
      (ordinary_cover_bound pattern n db b C5 cover_of_C5 atoms_of_C5 pattern_fv_nodup)
  have hb6 : L ≤ S e2 * S e3 * S e5 := by
    dsimp [L, S]
    simpa [C6, Nat.mul_assoc] using
      (ordinary_cover_bound pattern n db b C6 cover_of_C6 atoms_of_C6 pattern_fv_nodup)
  have hb7 : L ≤ S e4 * S e5 := by
    dsimp [L, S]
    simpa [C7] using
      (ordinary_cover_bound pattern n db b C7 cover_of_C7 atoms_of_C7 pattern_fv_nodup)
  have href : (reference pattern n (fun r x y => if db r x y == 0 then 0 else 1) b).toNat = L := by
    have hbin : (fun r x y : Nat => if db r x y == 0 then (0 : Int) else 1) = bin db := by
      funext r x y
      simp [bin, beq_iff_eq]
    rw [hbin]
    dsimp [L]
    exact congrArg Int.toNat (reference_bin_count pattern n db b)
  have hRHS :
      ((pattern.atoms.zip [w0, w1, w2, w3, w4, w5]).map
        (fun (a, w) => support n db a pattern b ^ w)).prod =
      S e0 ^ w0 * S e1 ^ w1 * S e2 ^ w2 * S e3 ^ w3 * S e4 ^ w4 * S e5 ^ w5 := by
    simp [pattern, S, e0, e1, e2, e3, e4, e5, Nat.mul_assoc]
  rw [href, hRHS]
  by_cases hL0 : L = 0
  · rw [hL0]
    simp [hdenpos]
  · have hLpos : 0 < L := Nat.pos_of_ne_zero hL0
    have hSpos : ∀ e ∈ pattern.atoms, 0 < support n db e pattern b := by
      intro e he
      have hlenpos : 0 < (satBindings pattern n db b).length := by simpa [L] using hLpos
      obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil _ ((List.length_pos_iff).mp hlenpos)
      have hxbind : x ∈ bindings n pattern.freeVars b := (List.mem_filter.mp hx).1
      have hsat : satisfies pattern (bin db) x = true := (List.mem_filter.mp hx).2
      have hnz : db e.rel (x e.src) (x e.dst) != 0 := by
        have hall : pattern.atoms.all (fun t => value (bin db) t x != 0) = true := hsat
        simpa [value, bin, beq_iff_eq] using (List.all_eq_true.mp hall e he)
      have hmemsl := supportList_mem pattern n db b e x hxbind hnz
      have hslne : supportList pattern n db b e ≠ [] := by
        intro hnil
        have hnot : (x e.src, x e.dst) ∉ supportList pattern n db b e := by simp [hnil]
        exact hnot hmemsl
      have hslpos : 0 < (supportList pattern n db b e).length :=
        (List.length_pos_iff).mpr hslne
      rw [supportList_length] at hslpos
      exact hslpos
    have hS0p : 0 < S e0 := by dsimp [S]; exact hSpos e0 (by simp [e0, pattern])
    have hS1p : 0 < S e1 := by dsimp [S]; exact hSpos e1 (by simp [e1, pattern])
    have hS2p : 0 < S e2 := by dsimp [S]; exact hSpos e2 (by simp [e2, pattern])
    have hS3p : 0 < S e3 := by dsimp [S]; exact hSpos e3 (by simp [e3, pattern])
    have hS4p : 0 < S e4 := by dsimp [S]; exact hSpos e4 (by simp [e4, pattern])
    have hS5p : 0 < S e5 := by dsimp [S]; exact hSpos e5 (by simp [e5, pattern])
    have hp1 : S e0 ^ (t1 + t4 + t5) ≤ S e0 ^ w0 := pow_mono_of_pos hS0p hu0
    have hp2 : S e1 ^ (t2 + t3 + t5) ≤ S e1 ^ w1 := pow_mono_of_pos hS1p hu1
    have hp3 : S e2 ^ (t1 + t3 + t6) ≤ S e2 ^ w2 := pow_mono_of_pos hS2p hu2
    have hp4 : S e3 ^ (t2 + t4 + t6) ≤ S e3 ^ w3 := pow_mono_of_pos hS3p hu3
    have hp5 : S e4 ^ (t3 + t4 + t7) ≤ S e4 ^ w4 := pow_mono_of_pos hS4p hu4
    have hp6 : S e5 ^ (t5 + t6 + t7) ≤ S e5 ^ w5 := pow_mono_of_pos hS5p hu5
    have hpow : L ^ den ≤
        (S e0 * S e2) ^ t1 * (S e1 * S e3) ^ t2 *
        (S e1 * S e2 * S e4) ^ t3 * (S e0 * S e3 * S e4) ^ t4 *
        (S e0 * S e1 * S e5) ^ t5 * (S e2 * S e3 * S e5) ^ t6 *
        (S e4 * S e5) ^ t7 := by
      calc
        L ^ den = L ^ t1 * L ^ t2 * L ^ t3 * L ^ t4 * L ^ t5 * L ^ t6 * L ^ t7 := by
          rw [← hsum]
          repeat rw [Nat.pow_add]
        _ ≤ (S e0 * S e2) ^ t1 * (S e1 * S e3) ^ t2 *
            (S e1 * S e2 * S e4) ^ t3 * (S e0 * S e3 * S e4) ^ t4 *
            (S e0 * S e1 * S e5) ^ t5 * (S e2 * S e3 * S e5) ^ t6 *
            (S e4 * S e5) ^ t7 := by
          repeat' apply Nat.mul_le_mul
          · exact Nat.pow_le_pow_left hb1 t1
          · exact Nat.pow_le_pow_left hb2 t2
          · exact Nat.pow_le_pow_left hb3 t3
          · exact Nat.pow_le_pow_left hb4 t4
          · exact Nat.pow_le_pow_left hb5 t5
          · exact Nat.pow_le_pow_left hb6 t6
          · exact Nat.pow_le_pow_left hb7 t7
    have hprod :
        (S e0 * S e2) ^ t1 * (S e1 * S e3) ^ t2 *
        (S e1 * S e2 * S e4) ^ t3 * (S e0 * S e3 * S e4) ^ t4 *
        (S e0 * S e1 * S e5) ^ t5 * (S e2 * S e3 * S e5) ^ t6 *
        (S e4 * S e5) ^ t7 =
        S e0 ^ (t1 + t4 + t5) * S e1 ^ (t2 + t3 + t5) *
          S e2 ^ (t1 + t3 + t6) * S e3 ^ (t2 + t4 + t6) *
          S e4 ^ (t3 + t4 + t7) * S e5 ^ (t5 + t6 + t7) := by
      simp only [Nat.mul_pow]
      repeat rw [Nat.pow_add]
      ac_rfl
    calc
      L ^ den ≤ (S e0 * S e2) ^ t1 * (S e1 * S e3) ^ t2 *
          (S e1 * S e2 * S e4) ^ t3 * (S e0 * S e3 * S e4) ^ t4 *
          (S e0 * S e1 * S e5) ^ t5 * (S e2 * S e3 * S e5) ^ t6 *
          (S e4 * S e5) ^ t7 := hpow
      _ = S e0 ^ (t1 + t4 + t5) * S e1 ^ (t2 + t3 + t5) *
          S e2 ^ (t1 + t3 + t6) * S e3 ^ (t2 + t4 + t6) *
          S e4 ^ (t3 + t4 + t7) * S e5 ^ (t5 + t6 + t7) := hprod
      _ ≤ S e0 ^ w0 * S e1 ^ w1 * S e2 ^ w2 * S e3 ^ w3 * S e4 ^ w4 * S e5 ^ w5 := by
          repeat' apply Nat.mul_le_mul
          · exact hp1
          · exact hp2
          · exact hp3
          · exact hp4
          · exact hp5
          · exact hp6

end TinylambOpt.ResearchProofs.Atlas.JoinPlans.PromoInventoryFractionalCap
