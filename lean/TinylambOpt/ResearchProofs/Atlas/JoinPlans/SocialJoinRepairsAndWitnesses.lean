import TinylambOpt.ResearchProofs.SharedPairs.Pair_4d02453f08
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

open TinylambOpt.ResearchProofs.SharedPairs.Pair_4d02453f08.V1 (boundary_messages integrate_cons_singleton integrate_front integrate_perm integrate_pivot integrate_rotate integrate_swap product_fold_eliminate rsum_const_mul rsum_mul_const sum_swap)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V2 (sum_mul_left)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (Respects erase_erase_filter filter_and_ne_of_not_mem filter_and_ne_of_not_mem2 filter_ne_eq_erase integrate_add integrate_congr integrate_mul_left integrate_mul_right integrate_snoc integrate_sub mem_of_partition_fst mem_of_partition_snd mem_partition_notp mem_partition_p partition_filters partition_loop_spec product_eliminate product_filter_mul product_partition_get product_put_eq product_respects_eq put_comm_ne put_dst_pinned put_pinned put_put put_self respects_eliminate respects_fold_eliminate respects_msg respects_put respects_value rsum rsum_add rsum_const_zero rsum_succ sum_add sum_const sum_map_congr sum_mul_right sum_neg sum_sub)

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved (15 claims, including the following)

- `CoLikes.AnchoredRepair` — `∀ n old new b, reference pattern n new b - reference
  pattern n old b = (pattern.atoms.zipIdx.map (fun (a,i) => pivotTerm pattern n old
  new b i a)).sum`
- `CoLikes.BoundaryMessages` — `∀ n db b, elimination pattern n db b = reference
  pattern n db b`
- `CoLikes.DistinctMessages` — `∀ n db b, integrate n pattern.freeVars b (fun x => if x
  2 == x 3 then 0 else product (factors pattern db) x) = total n (fun u => db 2 u (b
  1) * ((overlap n db 0 u (b 1))^2 - total n (fun j => (db 0 u j * db 0 (b 1)
  j)^2)))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.SocialJoinRepairsAndWitnesses

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)

































/-! Additional finite-sum and integration helpers. -/
















/-! Finite range-sum helpers. -/



private theorem rsum_congr (n : Nat) {f g : Nat → Int} (h : ∀ i, i < n → f i = g i) :
    rsum n f = rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, rsum_succ]
      rw [ih (fun i hi => h i (Nat.lt_succ_of_lt hi))]
      rw [h n (Nat.lt_succ_self n)]



private theorem rsum_comm (n m : Nat) (f : Nat → Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i j)) = rsum m (fun j => rsum n (fun i => f i j)) := by
  induction n with
  | zero =>
      rw [show rsum 0 (fun i => rsum m (fun j => f i j)) = 0 by simp [rsum]]
      rw [show rsum m (fun j => rsum 0 (fun i => f i j)) = rsum m (fun _ => (0 : Int)) by
        apply rsum_congr
        intro j hj
        simp [rsum]]
      exact (rsum_const_zero m).symm
  | succ n ih =>
      rw [rsum_succ]
      rw [ih]
      rw [show rsum m (fun j => rsum (n+1) (fun i => f i j)) =
          rsum m (fun j => rsum n (fun i => f i j) + f n j) by
        apply rsum_congr
        intro j hj
        rw [rsum_succ]]
      rw [rsum_add]

private theorem rsum_product (n m : Nat) (f : Nat → Int) (g : Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n f * rsum m g := by
  calc
    rsum n (fun i => rsum m (fun j => f i * g j))
        = rsum n (fun i => f i * rsum m g) := by
            apply rsum_congr
            intro i hi
            dsimp only [rsum]
            exact sum_mul_left (List.range m) g (f i)
    _ = rsum n f * rsum m g := by
            dsimp only [rsum]
            rw [sum_mul_right]



private theorem value_put2 (db : DB) (a : Atom) (b : Bind) (u v : Nat) (hne : a.src ≠ a.dst) :
    value db a (put (put b a.src u) a.dst v) = db a.rel u v := by
  unfold value
  have hsrc : (put (put b a.src u) a.dst v) a.src = u := by
    by_cases h : a.src == a.dst
    · have h' : a.src = a.dst := Nat.eq_of_beq_eq_true h
      exact False.elim (hne h')
    · simp [put, h]
  have hdst : (put (put b a.src u) a.dst v) a.dst = v := by
    by_cases h : a.dst == a.dst <;> simp [put]
  rw [hsrc, hdst]

private theorem take_succ_of_lt {α} (l : List α) (j : Nat) (h : j < l.length) :
    l.take (j+1) = l.take j ++ [l.get ⟨j,h⟩] := by
  induction l generalizing j with
  | nil => simp at h
  | cons x xs ih =>
      cases j with
      | zero => simp
      | succ j =>
          simp only [List.take_succ_cons]
          have hj : j < xs.length := by
            simp only [List.length_cons, Nat.succ_eq_add_one] at h
            omega
          rw [ih j hj]
          rfl

private theorem drop_succ_of_lt {α} (l : List α) (j : Nat) (h : j < l.length) :
    l.drop j = l.get ⟨j,h⟩ :: l.drop (j+1) := by
  induction l generalizing j with
  | nil => simp at h
  | cons x xs ih =>
      cases j with
      | zero => simp
      | succ j =>
          simp only [List.drop_succ_cons]
          have hj : j < xs.length := by
            simp only [List.length_cons, Nat.succ_eq_add_one] at h
            omega
          rw [ih j hj]
          rfl

private theorem F_step (n : Nat) (p : Pattern) (old new : DB) (b : Bind) (j : Nat)
    (hj : j < p.atoms.length) :
    let F : Nat → Int := fun j => integrate n p.freeVars b (fun x =>
      ((p.atoms.take j).map (fun a => value new a x)).prod *
      ((p.atoms.drop j).map (fun a => value old a x)).prod)
    let a := p.atoms.get ⟨j, hj⟩
    F (j+1) - F j = integrate n p.freeVars b (fun x =>
      (value new a x - value old a x) *
        (((p.atoms.take j).map (fun b => value new b x)).prod *
         ((p.atoms.drop (j+1)).map (fun b => value old b x)).prod)) := by
  dsimp only
  change integrate n p.freeVars b (fun x =>
      ((p.atoms.take (j+1)).map (fun a => value new a x)).prod *
      ((p.atoms.drop (j+1)).map (fun a => value old a x)).prod) -
    integrate n p.freeVars b (fun x =>
      ((p.atoms.take j).map (fun a => value new a x)).prod *
      ((p.atoms.drop j).map (fun a => value old a x)).prod) = _
  rw [take_succ_of_lt p.atoms j hj, drop_succ_of_lt p.atoms j hj]
  simp only [List.map_append, List.map_cons, List.prod_append, List.prod_cons]
  rw [← integrate_sub]
  apply integrate_congr
  intro x
  rw [Int.sub_mul]
  ac_rfl

private theorem sum_filter_delta (l : List Nat) (oldv newv : Nat → Int) (I : Nat → Int) :
    ((l.filter (fun v => oldv v != newv v)).map (fun v => (newv v - oldv v) * I v)).sum =
    ((l.map (fun v => (newv v - oldv v) * I v)).sum) := by
  induction l with
  | nil => simp
  | cons v l ih =>
      by_cases h : oldv v != newv v
      · simp [h, ih]
      · have heq : oldv v = newv v := by
          by_cases hb : oldv v == newv v
          · exact beq_iff_eq.mp hb
          · have hne : (oldv v != newv v) = true := by simpa using hb
            rw [hne] at h
            simp at h
        simp [h, heq, ih]

private theorem telescope_zip (l : List Atom) (F : Nat → Int) (k : Nat) :
    ((l.zipIdx k).map (fun (a,i) => F (i+1) - F i)).sum = F (k + l.length) - F k := by
  induction l generalizing k with
  | nil => simp
  | cons a l ih =>
      rw [List.zipIdx_cons]
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      simp only [List.length_cons]
      have hidx : k + (l.length + 1) = k + 1 + l.length := by omega
      rw [hidx]
      omega

private theorem rsum_ite_eq (n k : Nat) (f : Nat → Int) :
    rsum n (fun l => if l == k then f l else 0) = if k < n then f k else 0 := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, ih]
      by_cases hkn : k < n
      · have hne : (n == k) = false := by
          by_cases h : n == k
          · have : n = k := Nat.eq_of_beq_eq_true h
            omega
          · simpa using h
        simp [hkn, Nat.lt_succ_of_lt hkn, hne]
      · by_cases hkeq : k == n
        · have hk : k = n := Nat.eq_of_beq_eq_true hkeq
          subst k
          simp [hkn]
        · have hkne : k ≠ n := by
            intro h
            subst k
            simp at hkeq
          have hkgt : n < k := by omega
          have hnlt : ¬ k < n + 1 := by omega
          simp [hkn, hnlt]
          intro h
          omega

private theorem offdiag_square (n : Nat) (A : Nat → Int) :
    rsum n (fun k => rsum n (fun l => if k = l then 0 else A k * A l)) =
    (rsum n A)^2 - rsum n (fun j => (A j)^2) := by
  have hsq : (rsum n A)^2 = rsum n (fun k => rsum n (fun l => A k * A l)) := by
    have h : (rsum n A)^2 = (rsum n A) * (rsum n A) := by grind
    rw [h, rsum_product]
  have hdiag : rsum n (fun k => rsum n (fun l => if k = l then A k * A l else 0)) =
      rsum n (fun j => A j * A j) := by
    apply rsum_congr
    intro k hk
    rw [show rsum n (fun l => if k = l then A k * A l else 0) =
        rsum n (fun l => if l == k then A l * A l else 0) by
      apply rsum_congr
      intro l hl
      by_cases h : k = l
      · subst l
        simp
      · have hlk : (l == k) = false := by
          by_cases h' : l == k
          · have : l = k := Nat.eq_of_beq_eq_true h'
            exact False.elim (h this.symm)
          · simpa using h'
        simp [h, hlk]]
    simpa [hk] using rsum_ite_eq n k (fun l => A l * A l)
  have hsum : rsum n (fun k => rsum n (fun l => if k = l then 0 else A k * A l)) +
      rsum n (fun k => rsum n (fun l => if k = l then A k * A l else 0)) =
      rsum n (fun k => rsum n (fun l => A k * A l)) := by
    rw [← rsum_add]
    apply rsum_congr
    intro k hk
    rw [← rsum_add]
    apply rsum_congr
    intro l hl
    by_cases h : k = l <;> simp [h]
  have hsq2 : rsum n (fun j => (A j)^2) = rsum n (fun j => A j * A j) := by
    apply rsum_congr
    intro j hj
    have h : (A j)^2 = A j * A j := by grind
    rw [h]
  omega

private theorem factor5 (n : Nat) (A D : Nat → Int) (B C E : Nat → Nat → Int) :
    rsum n (fun u => rsum n (fun x => rsum n (fun y => rsum n (fun v => rsum n (fun w =>
      A u * (B u x * (C u y * (D v * E v w)))))))) =
    (rsum n (fun u => A u * rsum n (B u) * rsum n (C u))) *
    (rsum n (fun v => D v * rsum n (E v))) := by
  let K : Int := rsum n (fun v => D v * rsum n (E v))
  have h1 : ∀ u x y v,
      rsum n (fun w => A u * (B u x * (C u y * (D v * E v w)))) =
        (A u * (B u x * (C u y * D v))) * rsum n (E v) := by
    intro u x y v
    rw [show rsum n (fun w => A u * (B u x * (C u y * (D v * E v w)))) =
        rsum n (fun w => (A u * (B u x * (C u y * D v))) * E v w) by
      apply rsum_congr
      intro w hw
      ac_rfl]
    exact rsum_const_mul n _ _
  simp only [h1]
  have h2 : ∀ u x y,
      rsum n (fun v => (A u * (B u x * (C u y * D v))) * rsum n (E v)) =
        (A u * (B u x * C u y)) * K := by
    intro u x y
    rw [show rsum n (fun v => (A u * (B u x * (C u y * D v))) * rsum n (E v)) =
        rsum n (fun v => (A u * (B u x * C u y)) * (D v * rsum n (E v))) by
      apply rsum_congr
      intro v hv
      ac_rfl]
    dsimp only [K]
    rw [rsum_const_mul]
  simp only [h2]
  have h3 : ∀ u x,
      rsum n (fun y => (A u * (B u x * C u y)) * K) =
        (A u * B u x * K) * rsum n (C u) := by
    intro u x
    rw [show rsum n (fun y => (A u * (B u x * C u y)) * K) =
        rsum n (fun y => (A u * B u x * K) * C u y) by
      apply rsum_congr
      intro y hy
      ac_rfl]
    rw [rsum_const_mul]
  simp only [h3]
  have h4 : ∀ u,
      rsum n (fun x => (A u * B u x * K) * rsum n (C u)) =
        (A u * rsum n (C u) * K) * rsum n (B u) := by
    intro u
    rw [show rsum n (fun x => (A u * B u x * K) * rsum n (C u)) =
        rsum n (fun x => (A u * rsum n (C u) * K) * B u x) by
      apply rsum_congr
      intro x hx
      ac_rfl]
    rw [rsum_const_mul]
  simp only [h4]
  rw [show rsum n (fun u => (A u * rsum n (C u) * K) * rsum n (B u)) =
      rsum n (fun u => K * (A u * rsum n (B u) * rsum n (C u))) by
    apply rsum_congr
    intro u hu
    ac_rfl]
  rw [rsum_const_mul]
  dsimp only [K]
  ac_rfl

private theorem factor_bowtie (n : Nat) (A D B C E F : Nat → Nat → Int) :
    rsum n (fun u => rsum n (fun x => rsum n (fun y => rsum n (fun v => rsum n (fun w =>
      A u x * (B x y * (C y u * (D u v * (E v w * F w u))))))))) =
    rsum n (fun u =>
      (rsum n (fun x => rsum n (fun y => A u x * (B x y * C y u)))) *
      (rsum n (fun v => rsum n (fun w => D u v * (E v w * F w u))))) := by
  have h1 : ∀ u x y v,
      rsum n (fun w => A u x * (B x y * (C y u * (D u v * (E v w * F w u))))) =
        (A u x * (B x y * (C y u * D u v))) * rsum n (fun w => E v w * F w u) := by
    intro u x y v
    rw [show rsum n (fun w => A u x * (B x y * (C y u * (D u v * (E v w * F w u))))) =
        rsum n (fun w => (A u x * (B x y * (C y u * D u v))) * (E v w * F w u)) by
      apply rsum_congr
      intro w hw
      ac_rfl]
    rw [rsum_const_mul]
  simp only [h1]
  have h2 : ∀ u x y,
      rsum n (fun v => (A u x * (B x y * (C y u * D u v))) * rsum n (fun w => E v w * F w u)) =
        (A u x * (B x y * C y u)) * rsum n (fun v => D u v * rsum n (fun w => E v w * F w u)) := by
    intro u x y
    rw [show rsum n (fun v => (A u x * (B x y * (C y u * D u v))) * rsum n (fun w => E v w * F w u)) =
        rsum n (fun v => (A u x * (B x y * C y u)) * (D u v * rsum n (fun w => E v w * F w u))) by
      apply rsum_congr
      intro v hv
      ac_rfl]
    rw [rsum_const_mul]
  simp only [h2]
  have h3 : ∀ u x,
      rsum n (fun y => (A u x * (B x y * C y u)) * rsum n (fun v => D u v * rsum n (fun w => E v w * F w u))) =
        (A u x * rsum n (fun v => D u v * rsum n (fun w => E v w * F w u))) *
          rsum n (fun y => B x y * C y u) := by
    intro u x
    rw [show rsum n (fun y => (A u x * (B x y * C y u)) * rsum n (fun v => D u v * rsum n (fun w => E v w * F w u))) =
        rsum n (fun y => (A u x * rsum n (fun v => D u v * rsum n (fun w => E v w * F w u))) * (B x y * C y u)) by
      apply rsum_congr
      intro y hy
      ac_rfl]
    rw [rsum_const_mul]
  simp only [h3]
  have h4 : ∀ u,
      rsum n (fun x => (A u x * rsum n (fun v => D u v * rsum n (fun w => E v w * F w u))) * rsum n (fun y => B x y * C y u)) =
        rsum n (fun v => D u v * rsum n (fun w => E v w * F w u)) *
          rsum n (fun x => A u x * rsum n (fun y => B x y * C y u)) := by
    intro u
    rw [show rsum n (fun x => (A u x * rsum n (fun v => D u v * rsum n (fun w => E v w * F w u))) * rsum n (fun y => B x y * C y u)) =
        rsum n (fun x => rsum n (fun v => D u v * rsum n (fun w => E v w * F w u)) *
          (A u x * rsum n (fun y => B x y * C y u))) by
      apply rsum_congr
      intro x hx
      ac_rfl]
    rw [rsum_const_mul]
  simp only [h4]
  have hL : ∀ u, rsum n (fun x => A u x * rsum n (fun y => B x y * C y u)) =
      rsum n (fun x => rsum n (fun y => A u x * (B x y * C y u))) := by
    intro u
    apply rsum_congr
    intro x hx
    exact (rsum_const_mul n (A u x) (fun y => B x y * C y u)).symm
  simp only [hL]
  have hR : ∀ u, rsum n (fun v => rsum n (fun w => D u v * (E v w * F w u))) =
      rsum n (fun v => D u v * rsum n (fun w => E v w * F w u)) := by
    intro u
    apply rsum_congr
    intro v hv
    exact rsum_const_mul n (D u v) (fun w => E v w * F w u)
  simp only [hR]
  apply rsum_congr
  intro u hu
  ac_rfl


private theorem integrate_value_mul (n : Nat) (vars : List Nat) (b' : Bind) (a : Atom)
    (db : DB) (R : Bind → Int) (hsrc : a.src ∉ vars) (hdst : a.dst ∉ vars) :
    integrate n vars b' (fun x => value db a x * R x) =
      db a.rel (b' a.src) (b' a.dst) * integrate n vars b' R := by
  induction vars generalizing b' with
  | nil =>
      simp [integrate, value]
  | cons w ws ih =>
      have hws : a.src ∉ ws := by intro h; exact hsrc (by simp [h])
      have hws' : a.dst ∉ ws := by intro h; exact hdst (by simp [h])
      have hw_src : (w == a.src) = false := by
        by_cases h : w == a.src
        · have : w = a.src := Nat.eq_of_beq_eq_true h
          exact False.elim (hsrc (by simp [this]))
        · simpa using h
      have hw_dst : (w == a.dst) = false := by
        by_cases h : w == a.dst
        · have : w = a.dst := Nat.eq_of_beq_eq_true h
          exact False.elim (hdst (by simp [this]))
        · simpa using h
      have hsrc_ne : a.src ≠ w := by intro h; exact hsrc (by simp [h])
      have hdst_ne : a.dst ≠ w := by intro h; exact hdst (by simp [h])
      change ((List.range n).map (fun t =>
        integrate n ws (put b' w t) (fun x => value db a x * R x))).sum =
        db a.rel (b' a.src) (b' a.dst) *
          ((List.range n).map (fun t => integrate n ws (put b' w t) R)).sum
      rw [show ((List.range n).map (fun t =>
        integrate n ws (put b' w t) (fun x => value db a x * R x))).sum =
        ((List.range n).map (fun t =>
          db a.rel ((put b' w t) a.src) ((put b' w t) a.dst) *
            integrate n ws (put b' w t) R)).sum by
        apply sum_map_congr
        intro t ht
        exact ih (put b' w t) hws hws']
      rw [← sum_mul_left]
      apply sum_map_congr
      intro t ht
      simp [put, hw_src, hw_dst, hsrc_ne, hdst_ne]

private theorem anchored_repair (p : Pattern) (hnd : p.freeVars.Nodup)
    (hne : ∀ a ∈ p.atoms, a.src ≠ a.dst) :
    ∀ n old new b, reference p n new b - reference p n old b =
      (p.atoms.zipIdx.map (fun (a,i) => pivotTerm p n old new b i a)).sum := by
  intro n old new b
  let F : Nat → Int := fun j => integrate n p.freeVars b (fun x =>
      ((p.atoms.take j).map (fun a => value new a x)).prod *
      ((p.atoms.drop j).map (fun a => value old a x)).prod)
  have hF0 : F 0 = reference p n old b := by
    dsimp only [F, reference]
    simp
  have hFL : F p.atoms.length = reference p n new b := by
    dsimp only [F, reference]
    simp
  rw [← hFL, ← hF0]
  change F p.atoms.length - F 0 = _
  rw [show F p.atoms.length - F 0 =
      ((p.atoms.zipIdx 0).map (fun (a,i) => F (i+1) - F i)).sum by
    simpa using (telescope_zip p.atoms F 0).symm]
  apply sum_map_congr
  intro pair hpair
  rcases pair with ⟨a, j⟩
  rcases List.mem_zipIdx hpair with ⟨hj0, hjlen, ha⟩
  simp only [Nat.zero_add] at hjlen
  have hj : j < p.atoms.length := hjlen
  have ha' : a = p.atoms.get ⟨j, hj⟩ := by
    simpa using ha
  subst a
  change F (j+1) - F j = pivotTerm p n old new b j (p.atoms.get ⟨j, hj⟩)
  have hne_a : (p.atoms.get ⟨j, hj⟩).src ≠ (p.atoms.get ⟨j, hj⟩).dst :=
    hne _ (List.get_mem _ _)
  have hstep : F (j+1) - F j = integrate n p.freeVars b (fun x =>
      (value new (p.atoms.get ⟨j, hj⟩) x - value old (p.atoms.get ⟨j, hj⟩) x) *
        (((p.atoms.take j).map (fun c => value new c x)).prod *
         ((p.atoms.drop (j+1)).map (fun c => value old c x)).prod)) := by
    dsimp only [F]
    exact F_step n p old new b j hj
  rw [hstep]
  let a := p.atoms.get ⟨j, hj⟩
  let R : Bind → Int := fun x =>
      ((p.atoms.take j).map (fun c => value new c x)).prod *
      ((p.atoms.drop (j+1)).map (fun c => value old c x)).prod
  change integrate n p.freeVars b (fun x => (value new a x - value old a x) * R x) = _
  rw [integrate_pivot n p.freeVars a.src a.dst b (fun x => (value new a x - value old a x) * R x)
    hnd hne_a]
  dsimp only
  -- pointwise rewrite of the inner integrals
  let vars := p.freeVars.filter (fun w => w != a.src && w != a.dst)
  have hsrc_not : a.src ∉ vars := by
    intro h
    dsimp only [vars] at h
    have hf := (List.mem_filter.mp h).2
    simpa using hf
  have hdst_not : a.dst ∉ vars := by
    intro h
    dsimp only [vars] at h
    have hf := (List.mem_filter.mp h).2
    simpa using hf
  have hbind_src : ∀ u v, (put (put b a.src u) a.dst v) a.src = u := by
    intro u v
    by_cases h : a.src == a.dst
    · have h' : a.src = a.dst := Nat.eq_of_beq_eq_true h
      exact False.elim (hne_a h')
    · simp [put, h]
  have hbind_dst : ∀ u v, (put (put b a.src u) a.dst v) a.dst = v := by
    intro u v
    simp [put]
  have hinner : ∀ u v,
      integrate n (p.freeVars.filter (fun w => w != a.src && w != a.dst))
        (put (put b a.src u) a.dst v)
        (fun x => (value new a x - value old a x) * R x) =
      (new a.rel u v - old a.rel u v) *
        integrate n (p.freeVars.filter (fun w => w != a.src && w != a.dst))
          (put (put b a.src u) a.dst v) R := by
    intro u v
    change integrate n vars (put (put b a.src u) a.dst v)
        (fun x => (value new a x - value old a x) * R x) =
      (new a.rel u v - old a.rel u v) * integrate n vars
        (put (put b a.src u) a.dst v) R
    rw [show (fun x => (value new a x - value old a x) * R x) =
        (fun x => value new a x * R x - value old a x * R x) from by
      funext x
      rw [Int.sub_mul]]
    rw [integrate_sub]
    rw [integrate_value_mul n vars (put (put b a.src u) a.dst v) a new R hsrc_not hdst_not,
        integrate_value_mul n vars (put (put b a.src u) a.dst v) a old R hsrc_not hdst_not]
    rw [hbind_src u v, hbind_dst u v]
    rw [Int.sub_mul]
  simp only [hinner]
  -- unfold pivotTerm and drop the filter
  dsimp only [pivotTerm]
  have hfilter : ∀ u,
      (((if p.freeVars.contains a.dst then List.range n else [b a.dst]).filter
        (fun w => old a.rel u w != new a.rel u w)).map (fun v =>
          let delta := new a.rel u v - old a.rel u v
          delta * integrate n (p.freeVars.filter (fun w => w != a.src && w != a.dst))
            (put (put b a.src u) a.dst v) R)).sum =
      ((if p.freeVars.contains a.dst then List.range n else [b a.dst]).map (fun v =>
          (new a.rel u v - old a.rel u v) *
            integrate n vars (put (put b a.src u) a.dst v) R)).sum := by
    intro u
    dsimp only [vars]
    exact sum_filter_delta _ (fun v => old a.rel u v) (fun v => new a.rel u v)
      (fun v => integrate n (p.freeVars.filter (fun w => w != a.src && w != a.dst))
        (put (put b a.src u) a.dst v) R)
  dsimp only [a, R] at hfilter
  simp only [hfilter]
  dsimp only [a, R, vars]

/-! Namespace goals. -/

namespace VoteBadge
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.VoteBadge

theorem BoundaryMessages_sound : BoundaryMessages.Goal := by
  exact boundary_messages pattern

theorem AnchoredRepair_sound : AnchoredRepair.Goal := by
  exact anchored_repair pattern (by native_decide) (by native_decide)

theorem IndependentArms_sound : IndependentArms.Goal := by
  intro n db b
  unfold reference
  have hperm : pattern.freeVars.Perm [1,2,3,4,5] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, pattern, value, put, total]
  change rsum n (fun u => rsum n (fun x => rsum n (fun y => rsum n (fun v => rsum n (fun w =>
      db 0 (b 0) u * (db 1 u x * (db 2 u y * (db 3 (b 0) v * db 3 v w)))))))) =
    rsum n (fun u => db 0 (b 0) u * rsum n (db 1 u) * rsum n (db 2 u)) *
      rsum n (fun v => db 3 (b 0) v * rsum n (db 3 v))
  exact factor5 n (fun u => db 0 (b 0) u) (fun v => db 3 (b 0) v)
    (fun u x => db 1 u x) (fun u y => db 2 u y) (fun v w => db 3 v w)

-- TODO(FractionalCap)
-- TODO(CollisionCorrection)
end VoteBadge

namespace ReplyCycle
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle

theorem BoundaryMessages_sound : BoundaryMessages.Goal := by
  exact boundary_messages pattern

theorem AnchoredRepair_sound : AnchoredRepair.Goal := by
  exact anchored_repair pattern (by native_decide) (by native_decide)

theorem UndirectedTrace_sound : UndirectedTrace.Goal := by
  intro n db b hsym
  unfold reference
  have hperm : pattern.freeVars.Perm [0,1,2,3] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, pattern, value, put, bridge, total]
  change rsum n (fun x0 => rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
      db 0 x0 x1 * (db 0 x1 x2 * (db 0 x2 x3 * db 0 x3 x0)))))) =
    rsum n (fun i => rsum n (fun j => (rsum n (fun k => db 0 i k * db 0 k j))^2))
  have hsq : ∀ X : Int, X ^ 2 = X * X := by intro X; grind
  simp only [hsq]
  have hexp : ∀ i j,
      (rsum n (fun k => db 0 i k * db 0 k j)) * (rsum n (fun l => db 0 i l * db 0 l j)) =
      rsum n (fun k => rsum n (fun l => (db 0 i k * db 0 k j) * (db 0 i l * db 0 l j))) := by
    intro i j
    rw [rsum_product]
  simp only [hexp]
  apply rsum_congr
  intro i hi
  rw [rsum_comm]
  apply rsum_congr
  intro k hk
  apply rsum_congr
  intro j hj
  apply rsum_congr
  intro l hl
  rw [hsym i hi l hl, hsym l hl k hk]
  ac_rfl

-- TODO(FractionalCap)
-- TODO(CollisionCorrection)
end ReplyCycle

namespace FriendBridge
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.FriendBridge

theorem BoundaryMessages_sound : BoundaryMessages.Goal := by
  exact boundary_messages pattern

theorem AnchoredRepair_sound : AnchoredRepair.Goal := by
  exact anchored_repair pattern (by native_decide) (by native_decide)

theorem BidirectionalMeet_sound : BidirectionalMeet.Goal := by
  intro n db b
  simp [reference, integrate, pattern, value, put, bridge, dot, total]
  change rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 x2 x3 * db 3 x3 (b 4)))))) =
    rsum n (fun u => (rsum n (fun y => db 0 (b 0) y * db 1 y u)) *
      (rsum n (fun z => db 2 u z * db 3 z (b 4))))
  rw [rsum_comm]
  apply rsum_congr
  intro u hu
  have hreg : rsum n (fun x1 => rsum n (fun x3 =>
        db 0 (b 0) x1 * (db 1 x1 u * (db 2 u x3 * db 3 x3 (b 4))))) =
      rsum n (fun x1 => rsum n (fun x3 =>
        (db 0 (b 0) x1 * db 1 x1 u) * (db 2 u x3 * db 3 x3 (b 4)))) := by
    apply rsum_congr
    intro x1 h1
    apply rsum_congr
    intro x3 h3
    ac_rfl
  rw [hreg]
  rw [rsum_product]

-- TODO(FractionalCap)
-- TODO(CollisionCorrection)
end FriendBridge

namespace CoLikes
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.CoLikes

theorem BoundaryMessages_sound : BoundaryMessages.Goal := by
  exact boundary_messages pattern

theorem AnchoredRepair_sound : AnchoredRepair.Goal := by
  exact anchored_repair pattern (by native_decide) (by native_decide)

theorem DistinctMessages_sound : DistinctMessages.Goal := by
  intro n db b
  have hperm : pattern.freeVars.Perm [0,2,3] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, pattern, value, put, total, overlap, dot, factors, product]
  change rsum n (fun u => rsum n (fun x => rsum n (fun y =>
      if x = y then 0 else
        db 0 u x * (db 0 (b 1) x * (db 0 (b 1) y * (db 0 u y * db 2 u (b 1))))))) =
    rsum n (fun u => db 2 u (b 1) *
      ((rsum n (fun k => db 0 u k * db 0 (b 1) k))^2 -
       rsum n (fun j => (db 0 u j * db 0 (b 1) j)^2)))
  have hbracket : ∀ u,
      (rsum n (fun k => db 0 u k * db 0 (b 1) k))^2 -
        rsum n (fun j => (db 0 u j * db 0 (b 1) j)^2) =
      rsum n (fun x => rsum n (fun y => if x = y then 0 else
        (db 0 u x * db 0 (b 1) x) * (db 0 u y * db 0 (b 1) y))) := by
    intro u
    exact (offdiag_square n (fun k => db 0 u k * db 0 (b 1) k)).symm
  simp only [hbracket]
  apply rsum_congr
  intro u hu
  rw [show rsum n (fun x => rsum n (fun y =>
      if x = y then 0 else
        db 0 u x * (db 0 (b 1) x * (db 0 (b 1) y * (db 0 u y * db 2 u (b 1)))))) =
      rsum n (fun x => rsum n (fun y => db 2 u (b 1) *
        (if x = y then 0 else
          (db 0 u x * db 0 (b 1) x) * (db 0 u y * db 0 (b 1) y)))) by
    apply rsum_congr
    intro x hx
    apply rsum_congr
    intro y hy
    by_cases h : x = y
    · simp [h]
    · simp [h]
      ac_rfl]
  rw [show rsum n (fun x => rsum n (fun y => db 2 u (b 1) *
        (if x = y then 0 else
          (db 0 u x * db 0 (b 1) x) * (db 0 u y * db 0 (b 1) y)))) =
      rsum n (fun x => db 2 u (b 1) * rsum n (fun y =>
        (if x = y then 0 else
          (db 0 u x * db 0 (b 1) x) * (db 0 u y * db 0 (b 1) y)))) by
    apply rsum_congr
    intro x hx
    rw [rsum_const_mul]]
  rw [rsum_const_mul]

-- TODO(FractionalCap)
-- TODO(CollisionCorrection)
end CoLikes

namespace ForumBowtie
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ForumBowtie

theorem BoundaryMessages_sound : BoundaryMessages.Goal := by
  exact boundary_messages pattern

theorem AnchoredRepair_sound : AnchoredRepair.Goal := by
  exact anchored_repair pattern (by native_decide) (by native_decide)

theorem ArticulationSquare_sound : ArticulationSquare.Goal := by
  intro n db b
  unfold reference
  have hperm : pattern.freeVars.Perm [0,1,2,3,4] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, pattern, value, put, bridge, loop3, total]
  change rsum n (fun u => rsum n (fun x => rsum n (fun y => rsum n (fun v => rsum n (fun w =>
      db 0 u x * (db 1 x y * (db 2 y u * (db 0 u v * (db 1 v w * db 2 w u))))))))) =
    rsum n (fun x => (rsum n (fun y => (rsum n (fun k => db 0 x k * db 1 k y)) * db 2 y x))^2)
  rw [factor_bowtie n (fun u x => db 0 u x) (fun u v => db 0 u v)
    (fun x y => db 1 x y) (fun y u => db 2 y u)
    (fun v w => db 1 v w) (fun w u => db 2 w u)]
  apply rsum_congr
  intro u hu
  have hloop : rsum n (fun x => rsum n (fun y => db 0 u x * (db 1 x y * db 2 y u))) =
      rsum n (fun y => (rsum n (fun k => db 0 u k * db 1 k y)) * db 2 y u) := by
    rw [rsum_comm]
    apply rsum_congr
    intro y hy
    rw [show rsum n (fun x => db 0 u x * (db 1 x y * db 2 y u)) =
        rsum n (fun x => (db 0 u x * db 1 x y) * db 2 y u) by
      apply rsum_congr
      intro x hx
      ac_rfl]
    rw [rsum_mul_const]
  rw [hloop]
  let X : Int := rsum n (fun y => (rsum n (fun k => db 0 u k * db 1 k y)) * db 2 y u)
  change X * X = X ^ 2
  have hs : X * X = X ^ 2 := by grind
  rw [hs]

-- TODO(FractionalCap)
-- TODO(CollisionCorrection)
end ForumBowtie

end TinylambOpt.ResearchProofs.Atlas.JoinPlans.SocialJoinRepairsAndWitnesses
