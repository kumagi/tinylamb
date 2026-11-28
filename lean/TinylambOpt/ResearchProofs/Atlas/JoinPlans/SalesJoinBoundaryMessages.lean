import TinylambOpt.ResearchProofs.SharedPairs.Pair_09a132bdfe
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ae8df5c3f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943
import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d78b81e505
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d07a72f2e3

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved (13 claims, including the following)

- `ChannelBridge.AnchoredRepair` — `∀ n old new b, reference pattern n new b -
  reference pattern n old b = (pattern.atoms.zipIdx.map (fun (a,i) => pivotTerm
  pattern n old new b i a)).sum`
- `ChannelBridge.BoundaryMessages` — `∀ n db b, elimination pattern n db b = reference
  pattern n db b`
- `ChannelBridge.TripleOverlap` — `∀ n db b, reference pattern n db b = total n (fun y
  => overlap n db 0 (b 0) y * overlap n db 1 (b 0) y * overlap n db 2 (b 0) y)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.SalesJoinBoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d07a72f2e3.V1 (integrate_mul_left integrate_neg)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d78b81e505.V1 (mem_partition_p product_partition_get product_put_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771.V1 (erase_erase_filter filter_and_ne_of_not_mem filter_and_ne_of_not_mem2 filter_ne_eq_erase mem_of_partition_fst mem_of_partition_snd product_filter_mul put_get_other)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_09a132bdfe.V1 (sum_sub)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6.V1 (rsum_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ae8df5c3f.V1 (Respects cpExcl cpExcl_succ mem_partition_notp partition_filters partition_loop_spec product_respects_eq respects_value)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943.V1 (integrate_congr integrate_cons_singleton integrate_perm integrate_rotate integrate_snoc integrate_swap put_comm_ne put_same put_self rsum rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_succ sum_add sum_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Samples (choose)

/-! Finite sums and finite integrations. -/











private theorem rsum_add (n : Nat) (f g : Nat → Int) :
    rsum n (fun i => f i + g i) = rsum n f + rsum n g :=
  sum_add (List.range n) f g




private theorem rsum_product (n m : Nat) (f g : Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n f * rsum m g := by
  calc
    rsum n (fun i => rsum m (fun j => f i * g j))
        = rsum n (fun i => f i * rsum m g) := by
          apply rsum_congr
          intro i _
          exact rsum_const_mul m (f i) g
    _ = rsum n f * rsum m g := rsum_mul_const n f (rsum m g)










private theorem integrate_add (n : Nat) (vs : List Nat) (b : Bind) (f g : Bind → Int) :
    integrate n vs b (fun x => f x + g x) = integrate n vs b f + integrate n vs b g := by
  induction vs generalizing b with
  | nil => simp [integrate]
  | cons v vs ih => simp [integrate, ih, sum_add]



private theorem integrate_sub (n : Nat) (vs : List Nat) (b : Bind) (f g : Bind → Int) :
    integrate n vs b (fun x => f x - g x) = integrate n vs b f - integrate n vs b g := by
  simp only [Int.sub_eq_add_neg]
  rw [integrate_add, integrate_neg]

private theorem integrate_zero (n : Nat) (vs : List Nat) (b : Bind) :
    integrate n vs b (fun _ => (0 : Int)) = 0 := by
  induction vs generalizing b with
  | nil => rfl
  | cons v vs ih => simp [integrate, ih, sum_zero]

private theorem integrate_list_sum {α} (n : Nat) (vs : List Nat) (b : Bind)
    (l : List α) (F : α → Bind → Int) :
    integrate n vs b (fun x => (l.map (fun a => F a x)).sum) =
      (l.map (fun a => integrate n vs b (F a))).sum := by
  induction l with
  | nil => simp [integrate_zero]
  | cons a l ih => simp only [List.map_cons, List.sum_cons]; rw [integrate_add, ih]

private theorem integrate_singleton_rsum (n v : Nat) (b : Bind) (f : Bind → Int) :
    integrate n [v] b f = rsum n (fun x => f (put b v x)) := rfl

/-! Variable elimination. -/













private theorem respects_msg (n v : Nat) (inc : List Factor) (hres : ∀ f ∈ inc, Respects f) :
    Respects ⟨(inc.flatMap Factor.scope).eraseDups.filter (fun w => w != v),
      fun b => integrate n [v] b (product inc)⟩ := by
  intro b b' hb
  apply sum_congr
  intro x _
  apply product_respects_eq hres
  intro f hf w hw
  by_cases hwv : w = v
  · subst w; simp [put_self]
  · simp [put, show (w == v) = false by simpa using hwv]
    apply hb
    have hwmem : w ∈ f.scope := by simpa using hw
    have hwflat : w ∈ inc.flatMap Factor.scope := List.mem_flatMap.mpr ⟨f, hf, hwmem⟩
    have hwErase : w ∈ (inc.flatMap Factor.scope).eraseDups := List.mem_eraseDups.mpr hwflat
    have hmem : w ∈ (inc.flatMap Factor.scope).eraseDups.filter (fun w => w != v) :=
      List.mem_filter.mpr ⟨hwErase, by simp [hwv]⟩
    simpa using hmem

private theorem product_eliminate (n v : Nat) (fs : List Factor) (b : Bind)
    (hres : ∀ f ∈ fs, Respects f) :
    product (eliminate n v fs) b = integrate n [v] b (product fs) := by
  dsimp only [eliminate]
  let inc := (fs.partition (fun f : Factor => f.scope.contains v)).fst
  let rest := (fs.partition (fun f : Factor => f.scope.contains v)).snd
  have hinc_res : ∀ f ∈ inc, Respects f := fun f hf => hres f (mem_of_partition_fst hf)
  have hrest_res : ∀ f ∈ rest, Respects f := fun f hf => hres f (mem_of_partition_snd hf)
  have hrest_not : ∀ f ∈ rest, f.scope.contains v = false :=
    fun f hf => mem_partition_notp (fun g : Factor => g.scope.contains v) hf
  change (integrate n [v] b (fun x => product inc x)) * product rest b =
    integrate n [v] b (product fs)
  change ((List.range n).map (fun x => product inc (put b v x))).sum * product rest b =
    ((List.range n).map (fun x => product fs (put b v x))).sum
  rw [← sum_mul_right]
  apply sum_congr
  intro x _
  dsimp only [product]
  rw [← product_partition_get (fun f : Factor => f.scope.contains v) fs (put b v x)]
  change (inc.map (fun f => f.get (put b v x))).prod * product rest b =
    (inc.map (fun f => f.get (put b v x))).prod *
      (product (fs.partition (fun f : Factor => f.scope.contains v)).snd (put b v x))
  have hp := product_put_eq hrest_res hrest_not b x
  dsimp only [product] at hp
  change (inc.map (fun f => f.get (put b v x))).prod * (rest.map (fun f => f.get b)).prod =
    (inc.map (fun f => f.get (put b v x))).prod * (rest.map (fun f => f.get (put b v x))).prod
  rw [hp]

private theorem respects_eliminate (n v : Nat) (fs : List Factor) (hres : ∀ f ∈ fs, Respects f) :
    ∀ f ∈ eliminate n v fs, Respects f := by
  intro f hf
  dsimp only [eliminate] at hf
  simp only [List.mem_cons] at hf
  rcases hf with rfl | hf
  · exact respects_msg n v (fs.partition (fun g : Factor => g.scope.contains v)).fst
      (fun g hg => hres g (mem_of_partition_fst hg))
  · exact hres f (mem_of_partition_snd hf)

private theorem product_fold_eliminate (n : Nat) (vs : List Nat) (fs : List Factor) (b : Bind)
    (hres : ∀ f ∈ fs, Respects f) :
    product (vs.foldl (fun fs v => eliminate n v fs) fs) b = integrate n vs b (product fs) := by
  induction vs generalizing fs with
  | nil => rfl
  | cons v vs ih =>
      change product (vs.foldl (fun fs v => eliminate n v fs) (eliminate n v fs)) b =
        integrate n (v :: vs) b (product fs)
      rw [ih (eliminate n v fs) (respects_eliminate n v fs hres)]
      rw [integrate_cons_singleton]
      exact integrate_congr n vs b _ _ (fun x => product_eliminate n v fs x hres)

private theorem elimination_eq_reference (p : Pattern) (n : Nat) (db : DB) (b : Bind) :
    elimination p n db b = reference p n db b := by
  unfold elimination reference
  rw [product_fold_eliminate]
  · exact integrate_congr n p.freeVars b _ _ (fun x => by simp [factors, product, Function.comp_def])
  · intro f hf
    rcases List.mem_map.mp hf with ⟨a, _, rfl⟩
    exact respects_value db a

/-! Anchored repair: product telescoping and endpoint extraction. -/


private theorem put_pinned (b : Bind) (v : Nat) : put b v (b v) = b := put_same b v

private theorem put_dst_pinned (b : Bind) (src dst u : Nat) (hne : src ≠ dst) :
    put (put b src u) dst (b dst) = put b src u := by
  funext i
  by_cases hid : i = dst
  · subst i
    simp [put, hne.symm]
  · simp [put, hid]




private theorem bool_false_of_not_true {p : Bool} (h : ¬p = true) : p = false := by
  cases p <;> simp_all


private theorem integrate_pivot (n : Nat) (vs : List Nat) (src dst : Nat) (b : Bind) (f : Bind → Int)
    (hnd : vs.Nodup) (hne : src ≠ dst) :
    integrate n vs b f =
      let cand := fun v => if vs.contains v then List.range n else [b v]
      let vars := vs.filter (fun v => v != src && v != dst)
      ((cand src).map (fun u => ((cand dst).map (fun w =>
        integrate n vars (put (put b src u) dst w) f)).sum)).sum := by
  dsimp only
  by_cases hsrc : vs.contains src = true
  · have hsrcm : src ∈ vs := by simpa using hsrc
    by_cases hdst : vs.contains dst = true
    · have hdstm : dst ∈ vs := by simpa using hdst
      have hvars : (vs.erase src).erase dst = vs.filter (fun v => v != src && v != dst) :=
        erase_erase_filter vs src dst hnd
      have hdstm_erase : dst ∈ vs.erase src :=
        (List.mem_erase_of_ne (a := dst) (b := src) hne.symm).mpr hdstm
      rw [integrate_perm n (List.perm_cons_erase hsrcm) b f, if_pos hsrc, if_pos hdst]
      apply sum_congr
      intro u _
      rw [integrate_perm n (List.perm_cons_erase hdstm_erase) (put b src u) f, hvars]
      change ((List.range n).map (fun w =>
        integrate n (vs.filter (fun v => v != src && v != dst))
          (put (put b src u) dst w) f)).sum =
        ((List.range n).map (fun w =>
          integrate n (vs.filter (fun v => v != src && v != dst))
            (put (put b src u) dst w) f)).sum
      rfl
    · have hdstm : dst ∉ vs := by simpa using hdst
      have hvars : vs.filter (fun v => v != src && v != dst) = vs.erase src := by
        rw [filter_and_ne_of_not_mem2 vs src dst hdstm, filter_ne_eq_erase vs src hnd]
      rw [integrate_perm n (List.perm_cons_erase hsrcm) b f, if_pos hsrc, if_neg hdst]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
      apply sum_congr
      intro u _
      rw [hvars, put_dst_pinned b src dst u hne]
  · have hsrcm : src ∉ vs := by simpa using hsrc
    by_cases hdst : vs.contains dst = true
    · have hdstm : dst ∈ vs := by simpa using hdst
      have hvars : vs.filter (fun v => v != src && v != dst) = vs.erase dst := by
        rw [filter_and_ne_of_not_mem vs src dst hsrcm, filter_ne_eq_erase vs dst hnd]
      rw [integrate_perm n (List.perm_cons_erase hdstm) b f, if_neg hsrc, if_pos hdst]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
      apply sum_congr
      intro w _
      rw [hvars, put_pinned b src]
    · have hdstm : dst ∉ vs := by simpa using hdst
      have hvars : vs.filter (fun v => v != src && v != dst) = vs := by
        apply List.filter_eq_self.mpr
        intro v hv
        simp [show v ≠ src from fun h => hsrcm (h ▸ hv),
          show v ≠ dst from fun h => hdstm (h ▸ hv)]
      rw [if_neg hsrc, if_neg hdst, hvars]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
      rw [show put (put b src (b src)) dst (b dst) = b by rw [put_pinned, put_pinned]]

private theorem integrate_fixed2 (n : Nat) (vs : List Nat) (b : Bind) (v w : Nat)
    (hv : v ∉ vs) (hw : w ∉ vs) (F : Nat → Nat → Bind → Int) :
    integrate n vs b (fun x => F (x v) (x w) x) = integrate n vs b (fun x => F (b v) (b w) x) := by
  have hfix : ∀ (u : Nat) (G : Nat → Bind → Int), u ∉ vs →
      integrate n vs b (fun x => G (x u) x) = integrate n vs b (fun x => G (b u) x) := by
    revert hv hw
    induction vs generalizing b with
    | nil => intro hv hw u G hu; rfl
    | cons z zs ih =>
        intro hv hw u G hu
        have hzu : u ≠ z := fun h => hu (by simp [h])
        have hzs : u ∉ zs := fun h => hu (by simp [h])
        have hvzs : v ∉ zs := fun h => hv (by simp [h])
        have hwzs : w ∉ zs := fun h => hw (by simp [h])
        exact sum_congr _ _ _ (fun t _ => by
          rw [ih (put b z t) hvzs hwzs u G hzs, put_get_other b z u t hzu])
  exact (hfix v (fun u x => F u (x w) x) hv).trans
    (hfix w (fun u x => F (b v) u x) hw)


private theorem cpExcl_zero (a : Atom) (as : List Atom) (old new : DB) (b : Bind) :
    cpExcl (a::as) old new 0 b = (as.map (fun t => value old t b)).prod := by simp [cpExcl]


private theorem zipIdx_add_sum (l : List Atom) (F : Nat → Atom → Int) (k j : Nat) :
    ((l.zipIdx (k+j)).map (fun (a, i) => F i a)).sum =
      ((l.zipIdx k).map (fun (a, i) => F (i+j) a)).sum := by
  induction l generalizing k with
  | nil => simp
  | cons a as ih =>
      simp only [List.zipIdx_cons, List.map_cons, List.sum_cons]
      rw [show k + j + 1 = (k+1) + j by omega, ih (k+1)]

private theorem prod_diff_telescope (atoms : List Atom) (old new : DB) (b : Bind) :
    (atoms.map (fun a => value new a b)).prod - (atoms.map (fun a => value old a b)).prod =
      ((atoms.zipIdx.map (fun (a, i) =>
        (value new a b - value old a b) * cpExcl atoms old new i b)).sum) := by
  induction atoms with
  | nil => simp
  | cons a as ih =>
      simp only [List.map_cons, List.prod_cons, List.zipIdx_cons]
      rw [cpExcl_zero a as old new b]
      simp only [List.sum_cons, Nat.zero_add]
      let L : Int := value new a b * (as.map (fun t => value new t b)).prod -
        value old a b * (as.map (fun t => value old t b)).prod
      let base : Int := (value new a b - value old a b) *
        (as.map (fun t => value old t b)).prod
      let S : Int := ((as.zipIdx 1).map (fun (t, i) =>
        (value new t b - value old t b) * cpExcl (a :: as) old new i b)).sum
      let T : Int := ((as.zipIdx).map (fun (t, i) =>
        (value new t b - value old t b) * cpExcl (a :: as) old new (i+1) b)).sum
      let U : Int := ((as.zipIdx).map (fun (t, i) =>
        value new a b * ((value new t b - value old t b) * cpExcl as old new i b))).sum
      change L = base + S
      have hzip : S = T := by
        dsimp only [S, T]
        have hz := zipIdx_add_sum as (fun i atom =>
          (value new atom b - value old atom b) * cpExcl (a :: as) old new i b) 0 1
        simp only [Nat.zero_add] at hz
        change ((as.zipIdx 1).map (fun (t, i) =>
            (value new t b - value old t b) * cpExcl (a :: as) old new i b)).sum =
          ((as.zipIdx).map (fun (t, i) =>
            (value new t b - value old t b) * cpExcl (a :: as) old new (i+1) b)).sum at hz
        exact hz
      have hstep : T = U := by
        dsimp only [T, U]
        apply sum_congr
        intro t _
        rcases t with ⟨atom, i⟩
        change (value new atom b - value old atom b) * cpExcl (a :: as) old new (i+1) b =
          value new a b * ((value new atom b - value old atom b) * cpExcl as old new i b)
        rw [cpExcl_succ]
        ac_rfl
      have hlast : base + U = value new a b * (as.map (fun t => value new t b)).prod -
          value old a b * (as.map (fun t => value old t b)).prod := by
        dsimp only [base, U]
        rw [sum_mul_left, ← ih, Int.sub_mul, Int.mul_sub]
        omega
      have hfirst : value new a b * (as.map (fun t => value new t b)).prod -
          value old a b * (as.map (fun t => value old t b)).prod = base + S :=
        hlast.symm.trans ((congrArg (fun z => base + z) hstep.symm).trans
          (congrArg (fun z => base + z) hzip.symm))
      exact hfirst

private theorem sum_filter_eq {α} (l : List α) (p : α → Bool) (g : α → Int)
    (h : ∀ x ∈ l, p x = false → g x = 0) :
    ((l.filter p).map g).sum = (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      by_cases hx : p x = true
      · simp [hx, ih (fun y hy hp => h y (by simp [hy]) hp)]
      · have hx0 : g x = 0 := h x (by simp) (bool_false_of_not_true hx)
        simp [hx, hx0, ih (fun y hy hp => h y (by simp [hy]) hp)]

private theorem filter_singleton_sum (x : Nat) (p : Nat → Bool) (g : Nat → Int)
    (hzero : p x = false → g x = 0) : (([x].filter p).map g).sum = g x := by
  rw [List.filter_cons]
  by_cases hp : p x = true
  · simp [hp]
  · have hp0 := bool_false_of_not_true hp
    rw [hzero hp0]
    simp [hp]

private theorem pivot_point (p : Pattern) (n : Nat) (old new : DB) (b : Bind)
    (j : Nat) (a : Atom) (hnd : p.freeVars.Nodup) (hsd : a.src ≠ a.dst) (u w : Nat) :
    let vars := p.freeVars.filter (fun v => v != a.src && v != a.dst)
    let b' := put (put b a.src u) a.dst w
    integrate n vars b' (fun x => (value new a x - value old a x) * cpExcl p.atoms old new j x) =
      (new a.rel u w - old a.rel u w) *
        integrate n vars b' (fun x => cpExcl p.atoms old new j x) := by
  dsimp only
  have hsrc_not : a.src ∉ p.freeVars.filter (fun v => v != a.src && v != a.dst) := by simp
  have hdst_not : a.dst ∉ p.freeVars.filter (fun v => v != a.src && v != a.dst) := by simp
  have hsrc_b : put (put b a.src u) a.dst w a.src = u := by
    rw [put_get_other (put b a.src u) a.dst a.src w hsd]
    simp [put]
  have hdst_b : put (put b a.src u) a.dst w a.dst = w := by simp [put]
  change integrate n _ (put (put b a.src u) a.dst w)
      (fun x => (new a.rel (x a.src) (x a.dst) - old a.rel (x a.src) (x a.dst)) *
        cpExcl p.atoms old new j x) = _
  rw [integrate_fixed2 n _ _ a.src a.dst hsrc_not hdst_not
    (fun u v x => (new a.rel u v - old a.rel u v) * cpExcl p.atoms old new j x)]
  rw [hsrc_b, hdst_b, integrate_mul_left]

private theorem candidates_mem (vs : List Nat) (n : Nat) (b : Bind) (v : Nat) (hv : v ∈ vs) :
    (if vs.contains v then List.range n else [b v]) = List.range n := by simp [hv]

private theorem candidates_notmem (vs : List Nat) (n : Nat) (b : Bind) (v : Nat) (hv : v ∉ vs) :
    (if vs.contains v then List.range n else [b v]) = [b v] := by simp [hv]

private theorem int_eq_of_ne_eq_false {a b : Int} (h : (a != b) = false) : a = b := by
  by_cases hab : a = b
  · exact hab
  · have hb : (a != b) = true := by simp [hab]
    simp [hb] at h

private theorem pivot_integral_eq (p : Pattern) (n : Nat) (old new : DB) (b : Bind)
    (j : Nat) (a : Atom) (hnd : p.freeVars.Nodup)
    (hgood : a.src ≠ a.dst ∨ (a.src = a.dst ∧ a.src ∉ p.freeVars)) :
    integrate n p.freeVars b (fun x =>
      (value new a x - value old a x) * cpExcl p.atoms old new j x) = pivotTerm p n old new b j a := by
  rcases hgood with hsd | ⟨heq, hpinned⟩
  · let src := a.src
    let dst := a.dst
    let vars := p.freeVars.filter (fun v => v != src && v != dst)
    let cand := fun v => if p.freeVars.contains v then List.range n else [b v]
    have hpiv := integrate_pivot n p.freeVars src dst b
      (fun x => (value new a x - value old a x) * cpExcl p.atoms old new j x) hnd hsd
    dsimp only at hpiv
    rw [hpiv]
    apply sum_congr
    intro u _
    rw [← sum_filter_eq (if p.freeVars.contains dst then List.range n else [b dst])
      (fun w => old a.rel u w != new a.rel u w)
      (fun w => integrate n vars (put (put b src u) dst w)
        (fun x => (value new a x - value old a x) * cpExcl p.atoms old new j x))
      (by
        intro w _ hp
        have heq : old a.rel u w = new a.rel u w := int_eq_of_ne_eq_false hp
        have hz := pivot_point p n old new b j a hnd hsd u w
        dsimp only [vars, src, dst] at hz
        rw [hz, heq]
        simp)]
    apply sum_congr
    intro w _
    have hz := pivot_point p n old new b j a hnd hsd u w
    dsimp only [vars, src, dst] at hz
    exact hz
  · have hdst : a.dst ∉ p.freeVars := by simpa [heq] using hpinned
    have hvars : p.freeVars.filter (fun v => v != a.src && v != a.dst) = p.freeVars := by
      apply List.filter_eq_self.mpr
      intro v hv
      simp [show v ≠ a.src from fun h => hpinned (h ▸ hv),
        show v ≠ a.dst from fun h => hdst (h ▸ hv)]
    simp only [pivotTerm, hvars, candidates_notmem p.freeVars n b a.src hpinned,
      candidates_notmem p.freeVars n b a.dst hdst]
    simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
    change integrate n p.freeVars b
        (fun x => (new a.rel (x a.src) (x a.dst) - old a.rel (x a.src) (x a.dst)) *
          cpExcl p.atoms old new j x) =
      ((([b a.dst]).filter (fun v => old a.rel (b a.src) v != new a.rel (b a.src) v)).map
        (fun v => (new a.rel (b a.src) v - old a.rel (b a.src) v) *
          integrate n p.freeVars (put (put b a.src (b a.src)) a.dst v)
            (fun x => cpExcl p.atoms old new j x))).sum
    rw [filter_singleton_sum (b a.dst) (fun v => old a.rel (b a.src) v != new a.rel (b a.src) v)
      (fun v => (new a.rel (b a.src) v - old a.rel (b a.src) v) *
        integrate n p.freeVars (put (put b a.src (b a.src)) a.dst v)
          (fun x => cpExcl p.atoms old new j x))
      (by
        intro hp
        have heq' := int_eq_of_ne_eq_false hp
        simp [heq'])]
    rw [show put (put b a.src (b a.src)) a.dst (b a.dst) = b by
      rw [put_pinned, put_pinned]]
    rw [integrate_fixed2 n p.freeVars b a.src a.dst hpinned hdst
      (fun u v x => (new a.rel u v - old a.rel u v) * cpExcl p.atoms old new j x)]
    simpa [heq] using integrate_mul_left n p.freeVars b
      (new a.rel (b a.src) (b a.dst) - old a.rel (b a.src) (b a.dst))
      (fun x => cpExcl p.atoms old new j x)

private theorem anchored_repair_generic (p : Pattern) (n : Nat) (old new : DB) (b : Bind)
    (hnd : p.freeVars.Nodup)
    (hgood : ∀ a ∈ p.atoms, a.src ≠ a.dst ∨ (a.src = a.dst ∧ a.src ∉ p.freeVars)) :
    reference p n new b - reference p n old b =
      (p.atoms.zipIdx.map (fun (a, i) => pivotTerm p n old new b i a)).sum := by
  have htel : ∀ x : Bind,
      (p.atoms.map (fun a => value new a x)).prod - (p.atoms.map (fun a => value old a x)).prod =
        ((p.atoms.zipIdx.map (fun (a, i) =>
          (value new a x - value old a x) * cpExcl p.atoms old new i x)).sum) :=
    fun x => prod_diff_telescope p.atoms old new x
  calc
    reference p n new b - reference p n old b
        = integrate n p.freeVars b (fun x => (p.atoms.map (fun a => value new a x)).prod) -
            integrate n p.freeVars b (fun x => (p.atoms.map (fun a => value old a x)).prod) := rfl
    _ = integrate n p.freeVars b (fun x =>
          (p.atoms.map (fun a => value new a x)).prod -
          (p.atoms.map (fun a => value old a x)).prod) := by rw [integrate_sub]
    _ = integrate n p.freeVars b (fun x => (p.atoms.zipIdx.map (fun (a, i) =>
          (value new a x - value old a x) * cpExcl p.atoms old new i x)).sum) :=
          integrate_congr n p.freeVars b _ _ htel
    _ = (p.atoms.zipIdx.map (fun (a, i) => integrate n p.freeVars b (fun x =>
          (value new a x - value old a x) * cpExcl p.atoms old new i x))).sum := by
          rw [integrate_list_sum]
    _ = (p.atoms.zipIdx.map (fun (a, i) => pivotTerm p n old new b i a)).sum := by
          apply sum_congr
          intro ai hai
          rcases ai with ⟨a, i⟩
          have hz := List.mem_zipIdx' hai
          have ha : a ∈ p.atoms := by
            rw [hz.2]
            exact List.get_mem p.atoms ⟨i, hz.1⟩
          exact pivot_integral_eq p n old new b i a hnd (hgood a ha)

/-! The five assigned models: boundary messages and anchored repair. -/

theorem sound_CountryReturn_BoundaryMessages : CountryReturn.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference CountryReturn.pattern n db b

theorem sound_CountryReturn_AnchoredRepair : CountryReturn.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic CountryReturn.pattern n old new b
    (by simp [CountryReturn.pattern])
    (by
      intro a ha
      simp only [CountryReturn.pattern, List.mem_cons, List.not_mem_nil, or_false] at ha
      rcases ha with rfl | rfl | rfl | rfl | rfl <;> simp)

theorem sound_OrderSupplier_BoundaryMessages : OrderSupplier.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference OrderSupplier.pattern n db b

theorem sound_OrderSupplier_AnchoredRepair : OrderSupplier.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic OrderSupplier.pattern n old new b
    (by simp [OrderSupplier.pattern])
    (by
      intro a ha
      simp only [OrderSupplier.pattern, List.mem_cons, List.not_mem_nil, or_false] at ha
      rcases ha with rfl | rfl | rfl | rfl | rfl <;> simp)

theorem sound_ReturnedItem_BoundaryMessages : ReturnedItem.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference ReturnedItem.pattern n db b

theorem sound_ReturnedItem_AnchoredRepair : ReturnedItem.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic ReturnedItem.pattern n old new b
    (by simp [ReturnedItem.pattern])
    (by
      intro a ha
      simp only [ReturnedItem.pattern, List.mem_cons, List.not_mem_nil, or_false] at ha
      rcases ha with rfl | rfl | rfl | rfl | rfl <;> simp)

theorem sound_ChannelBridge_BoundaryMessages : ChannelBridge.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference ChannelBridge.pattern n db b

theorem sound_ChannelBridge_AnchoredRepair : ChannelBridge.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic ChannelBridge.pattern n old new b
    (by simp [ChannelBridge.pattern])
    (by
      intro a ha
      simp only [ChannelBridge.pattern, List.mem_cons, List.not_mem_nil, or_false] at ha
      rcases ha with rfl | rfl | rfl | rfl | rfl | rfl <;> simp)

theorem sound_PromoInventory_BoundaryMessages : PromoInventory.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference PromoInventory.pattern n db b

theorem sound_PromoInventory_AnchoredRepair : PromoInventory.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic PromoInventory.pattern n old new b
    (by simp [PromoInventory.pattern])
    (by
      intro a ha
      simp only [PromoInventory.pattern, List.mem_cons, List.not_mem_nil, or_false] at ha
      rcases ha with rfl | rfl | rfl | rfl | rfl | rfl <;> simp)

/-! Structural join identities. -/

private theorem rsum_four_factor (n : Nat) (f g : Nat → Nat → Int) :
    rsum n (fun i => rsum n (fun j => rsum n (fun k => rsum n (fun l => f i j * g k l)))) =
      (rsum n (fun i => rsum n (f i))) * (rsum n (fun k => rsum n (g k))) := by
  calc
    rsum n (fun i => rsum n (fun j => rsum n (fun k => rsum n (fun l => f i j * g k l))))
        = rsum n (fun i => rsum n (fun j => rsum n (fun k => f i j * rsum n (g k)))) := by
          apply rsum_congr; intro i _
          apply rsum_congr; intro j _
          apply rsum_congr; intro k _
          exact rsum_const_mul n (f i j) (g k)
    _ = rsum n (fun i => rsum n (fun j => f i j * rsum n (fun k => rsum n (g k)))) := by
          apply rsum_congr; intro i _
          apply rsum_congr; intro j _
          exact rsum_const_mul n (f i j) (fun k => rsum n (g k))
    _ = rsum n (fun i => rsum n (f i) * rsum n (fun k => rsum n (g k))) := by
          apply rsum_congr; intro i _
          exact rsum_mul_const n (f i) _
    _ = (rsum n (fun i => rsum n (f i))) * (rsum n (fun k => rsum n (g k))) :=
          rsum_mul_const n _ _

private theorem rsum_three_factor (n : Nat) (f g h : Nat → Int) :
    rsum n (fun i => rsum n (fun j => rsum n (fun k => f i * (g j * h k)))) =
      rsum n f * rsum n g * rsum n h := by
  calc
    rsum n (fun i => rsum n (fun j => rsum n (fun k => f i * (g j * h k))))
        = rsum n (fun i => f i * rsum n (fun j => rsum n (fun k => g j * h k))) := by
          apply rsum_congr; intro i _
          rw [show rsum n (fun j => rsum n (fun k => f i * (g j * h k))) =
              rsum n (fun j => f i * rsum n (fun k => g j * h k)) by
                apply rsum_congr; intro j _
                exact rsum_const_mul n (f i) (fun k => g j * h k)]
          exact rsum_const_mul n (f i) (fun j => rsum n (fun k => g j * h k))
    _ = rsum n (fun i => f i * (rsum n g * rsum n h)) := by
          apply rsum_congr; intro i _
          rw [rsum_product]
    _ = rsum n f * (rsum n g * rsum n h) := rsum_mul_const n _ _
    _ = rsum n f * rsum n g * rsum n h := by ac_rfl

theorem sound_OrderSupplier_SharedDestination : OrderSupplier.SharedDestination.Goal := by
  intro n db b
  unfold reference
  have hperm : OrderSupplier.pattern.freeVars.Perm [3, 2, 1, 4] := by
    change [1, 2, 4, 3].Perm [3, 2, 1, 4]
    exact (List.Perm.swap 2 1 [4, 3]).trans
      ((List.Perm.cons 2 (List.Perm.cons 1 (List.Perm.swap 3 4 []))).trans
        ((List.Perm.cons 2 (List.Perm.swap 3 1 [4])).trans
          (List.Perm.swap 3 2 [1, 4])))
  rw [integrate_perm n hperm b]
  simp [reference, integrate, OrderSupplier.pattern, value, put, bridge, total]
  change rsum n (fun z => rsum n (fun y => rsum n (fun x1 => rsum n (fun x4 =>
      db 0 (b 0) x1 * (db 1 x1 y * (db 2 y z * (db 1 (b 0) x4 * db 2 x4 z))))))) =
    rsum n (fun z =>
      ((rsum n (fun y =>
        (rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 y)) * db 2 y z)) *
       rsum n (fun x4 => db 1 (b 0) x4 * db 2 x4 z)))
  apply rsum_congr
  intro z _
  rw [← rsum_mul_const n (fun y =>
    rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 y) * db 2 y z)
    (rsum n (fun x4 => db 1 (b 0) x4 * db 2 x4 z))]
  apply rsum_congr
  intro y _
  rw [show rsum n (fun x1 => rsum n (fun x4 =>
      db 0 (b 0) x1 * (db 1 x1 y * (db 2 y z * (db 1 (b 0) x4 * db 2 x4 z))))) =
      rsum n (fun x1 => rsum n (fun x4 =>
        (db 0 (b 0) x1 * db 1 x1 y * db 2 y z) * (db 1 (b 0) x4 * db 2 x4 z))) by
        apply rsum_congr; intro x1 _
        apply rsum_congr; intro x4 _
        ac_rfl]
  rw [rsum_product, rsum_mul_const]

theorem sound_ReturnedItem_AnchoredChord : ReturnedItem.AnchoredChord.Goal := by
  intro n db b
  unfold reference
  have hperm : ReturnedItem.pattern.freeVars.Perm [2, 1, 3] := by
    exact List.Perm.swap 2 1 [3]
  rw [integrate_perm n hperm b]
  simp [reference, integrate, ReturnedItem.pattern, value, put, bridge, total]
  change rsum n (fun y => rsum n (fun x1 => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 y * (db 2 y x3 * (db 3 x3 (b 0) * db 2 (b 0) y)))))) =
    rsum n (fun y => db 2 (b 0) y *
      rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 y) *
      rsum n (fun x3 => db 2 y x3 * db 3 x3 (b 0)))
  apply rsum_congr
  intro y _
  rw [show rsum n (fun x1 => rsum n (fun x3 =>
      db 0 (b 0) x1 * (db 1 x1 y * (db 2 y x3 * (db 3 x3 (b 0) * db 2 (b 0) y))))) =
      rsum n (fun x1 => rsum n (fun x3 =>
        (db 0 (b 0) x1 * db 1 x1 y) *
          ((db 2 y x3 * db 3 x3 (b 0)) * db 2 (b 0) y))) by
        apply rsum_congr; intro x1 _
        apply rsum_congr; intro x3 _
        ac_rfl]
  rw [rsum_product]
  rw [show rsum n (fun x3 => (db 2 y x3 * db 3 x3 (b 0)) * db 2 (b 0) y) =
      rsum n (fun x3 => db 2 y x3 * db 3 x3 (b 0)) * db 2 (b 0) y by
        exact rsum_mul_const n _ _]
  ac_rfl

theorem sound_ChannelBridge_TripleOverlap : ChannelBridge.TripleOverlap.Goal := by
  intro n db b
  unfold reference
  have hperm : ChannelBridge.pattern.freeVars.Perm [1, 2, 3, 4] := by
    change [2, 3, 4, 1].Perm [1, 2, 3, 4]
    exact (List.Perm.cons 2 (List.Perm.cons 3 (List.Perm.swap 1 4 []))).trans
      ((List.Perm.cons 2 (List.Perm.swap 1 3 [4])).trans
        (List.Perm.swap 1 2 [3, 4]))
  rw [integrate_perm n hperm b]
  simp [reference, integrate, ChannelBridge.pattern, value, put, overlap, dot, total]
  change rsum n (fun y => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
      db 0 (b 0) x2 * (db 0 y x2 * (db 1 (b 0) x3 *
        (db 1 y x3 * (db 2 (b 0) x4 * db 2 y x4)))))))) =
    rsum n (fun y => rsum n (fun x2 => db 0 (b 0) x2 * db 0 y x2) *
      rsum n (fun x3 => db 1 (b 0) x3 * db 1 y x3) *
      rsum n (fun x4 => db 2 (b 0) x4 * db 2 y x4))
  apply rsum_congr
  intro y _
  rw [show rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
      db 0 (b 0) x2 * (db 0 y x2 * (db 1 (b 0) x3 *
        (db 1 y x3 * (db 2 (b 0) x4 * db 2 y x4))))))) =
      rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
        (db 0 (b 0) x2 * db 0 y x2) *
          ((db 1 (b 0) x3 * db 1 y x3) * (db 2 (b 0) x4 * db 2 y x4))))) by
        apply rsum_congr; intro x2 _
        apply rsum_congr; intro x3 _
        apply rsum_congr; intro x4 _
        ac_rfl]
  rw [rsum_three_factor]


end TinylambOpt.ResearchProofs.Atlas.JoinPlans.SalesJoinBoundaryMessages
