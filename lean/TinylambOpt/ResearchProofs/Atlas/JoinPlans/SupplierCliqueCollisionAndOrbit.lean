import TinylambOpt.ResearchProofs.SharedPairs.Pair_155a2a19ee
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `SupplierClique.CollisionCorrection` — `∀ n db b, injective pattern n db b =
  ((partitions pattern.freeVars).map (fun bs => mobius bs * collapsed pattern n db b
  bs)).sum`
- `SupplierClique.OrbitRepresentative` — `∀ n db b, (∀ i < n, ∀ j < n, db 0 i j = db 0
  j i) → injective pattern n db b = 24*integrate n pattern.freeVars b (fun x => if x
  0 < x 1 && x 1 < x 2 && x 2 < x 3 then product (factors pattern db) x else 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.SupplierCliqueCollisionAndOrbit
open TinylambOpt.ResearchProofs.SharedPairs.Pair_155a2a19ee.V1 (Heads PSb Root bindings bindings_fixed bindings_range bindings_sum cons_append_perm constOn filter_append_compl find_eq_some_unique find_none_of_all_false headOf head_mem_heads head_mem_heads_cons inner_collapse integrate_append integrate_congr_bindings integrate_perm integrate_swap integrate_zero_of_false perm_append perm_append_left perm_append_right perm_filter_of_nodup put_comm_ne put_same put_self rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_ite_eq_single rsum_le rsum_mul_const rsum_nonneg rsum_succ rsum_zero_const sum_add sum_congr sum_eq_zero sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.SupplierClique

-- Generic finite-sum helpers (copied locally from a sibling proof).










-- Partition / Möbius helpers (copied locally from a sibling proof).





private theorem ps_all : (partitions pattern.freeVars).all (fun bs => PSb pattern.freeVars bs) = true := by
  native_decide

private theorem ps_of_mem {bs : List (List Nat)} (hbs : bs ∈ partitions pattern.freeVars) :
    PSb pattern.freeVars bs = true :=
  List.all_eq_true.mp ps_all bs hbs


private theorem root_eq_head (bs : List (List Nat)) (hPS : PSb pattern.freeVars bs = true) :
    ∀ bl ∈ bs, ∀ v ∈ bl, Root bs v = headOf bl := by
  simp [PSb] at hPS
  rcases hPS with ⟨⟨⟨hnd, hsub⟩, hdisj⟩, hcov⟩
  intro bl hbl v hv
  have hpbl : bl.contains v = true := by simpa using hv
  have huniq : ∀ b ∈ bs, b.contains v = true → b = bl := by
    intro b hb hbv
    have hdeq := hdisj bl hbl b hb v hv
    have hbmem : v ∈ b := by simpa using hbv
    rcases hdeq with hnot | heq
    · exact False.elim (hnot hbmem)
    · exact heq.symm
  have hfind : bs.find? (fun b : List Nat => b.contains v) = some bl :=
    find_eq_some_unique (fun b : List Nat => b.contains v) bs bl hbl hpbl huniq
  unfold Root
  rw [hfind]
  cases bl with
  | nil => simp at hv
  | cons h tl => rfl



private def HPb (bs : List (List Nat)) : Bool :=
  decide (Heads bs).Nodup && (Heads bs).all (fun h => pattern.freeVars.contains h)

private theorem hp_all : (partitions pattern.freeVars).all HPb = true := by
  native_decide

private theorem heads_spec {bs : List (List Nat)} (hbs : bs ∈ partitions pattern.freeVars) :
    (Heads bs).Nodup ∧ (∀ h ∈ Heads bs, h ∈ pattern.freeVars) := by
  have h := List.all_eq_true.mp hp_all bs hbs
  simp [HPb] at h
  exact h


private theorem root_out {bs : List (List Nat)} (hPS : PSb pattern.freeVars bs = true) :
    ∀ v, v ∉ pattern.freeVars → Root bs v = v := by
  have hPS' := hPS
  simp [PSb] at hPS'
  rcases hPS' with ⟨⟨⟨hnd, hsub⟩, hdisj⟩, hcov⟩
  intro v hv
  have hfalse : ∀ bl ∈ bs, bl.contains v = false := by
    intro bl hbl
    have hbsub := hsub bl hbl
    by_cases hne : bl.contains v = true
    · have hvbl : v ∈ bl := by simpa using hne
      exact False.elim (hv (hbsub.2 v hvbl))
    · cases hne' : bl.contains v <;> simp_all
  unfold Root
  rw [find_none_of_all_false (fun bl : List Nat => bl.contains v) bs hfalse]
  simp

private theorem root_head {bs : List (List Nat)} (hPS : PSb pattern.freeVars bs = true) :
    ∀ h ∈ Heads bs, Root bs h = h := by
  intro h hh
  rcases List.mem_filterMap.mp hh with ⟨bl, hbl, hhbl⟩
  have hhroot : headOf bl = h := by
    cases bl with
    | nil => simp at hhbl
    | cons a t => simpa [headOf] using hhbl
  have hvbl : headOf bl ∈ bl := by
    cases bl with
    | nil => simp at hhbl
    | cons a t => simp [headOf]
  rw [← hhroot]
  exact root_eq_head bs hPS bl hbl (headOf bl) hvbl

private theorem root_mem_heads {bs : List (List Nat)} (hPS : PSb pattern.freeVars bs = true) :
    ∀ v ∈ pattern.freeVars, Root bs v ∈ Heads bs := by
  have hPS' := hPS
  simp [PSb] at hPS'
  rcases hPS' with ⟨⟨⟨hnd, hsub⟩, hdisj⟩, hcov⟩
  intro v hv
  rcases hcov v hv with ⟨bl, hbl, hvbl⟩
  rw [root_eq_head bs hPS bl hbl v hvbl]
  exact head_mem_heads hbl (by cases bl with | nil => simp at hvbl | cons h t => simp)

private theorem constOn_iff {bs : List (List Nat)} (hPS : PSb pattern.freeVars bs = true) (x : Bind) :
    constOn bs x = true ↔ ∀ v ∈ pattern.freeVars, x v = x (Root bs v) := by
  have hPS' := hPS
  simp [PSb] at hPS'
  rcases hPS' with ⟨⟨⟨hnd, hsub⟩, hdisj⟩, hcov⟩
  constructor
  · intro hc v hv
    rcases hcov v hv with ⟨bl, hbl, hvbl⟩
    rw [root_eq_head bs hPS bl hbl v hvbl]
    have hbeq := List.all_eq_true.mp hc bl hbl
    have hveq := List.all_eq_true.mp hbeq v hvbl
    simpa using hveq
  · intro hx
    apply List.all_eq_true.mpr
    intro bl hbl
    apply List.all_eq_true.mpr
    intro v hvbl
    have hvV : v ∈ pattern.freeVars := (hsub bl hbl).2 v hvbl
    have hrv := hx v hvV
    rw [root_eq_head bs hPS bl hbl v hvbl] at hrv
    simpa using hrv























private theorem collapse_sum (n : Nat) (b : Bind) (F : Bind → Int)
    (bs : List (List Nat)) (hbs : bs ∈ partitions pattern.freeVars)
    (hF : ∀ x y, (∀ v ∈ pattern.freeVars, x v = y v) → F x = F y) :
    integrate n (Heads bs) b (fun y => F (fun v => y (Root bs v))) =
      integrate n pattern.freeVars b (fun x => if constOn bs x then F x else 0) := by
  have hPS := ps_of_mem hbs
  have hspec := heads_spec hbs
  have hVnd : pattern.freeVars.Nodup := by native_decide
  let H := Heads bs
  let M := pattern.freeVars.filter (fun v => !H.contains v)
  have hHsub : ∀ v ∈ H, v ∈ pattern.freeVars := hspec.2
  have hrootV : ∀ v ∈ pattern.freeVars, Root bs v ∈ H := by
    intro v hv
    exact root_mem_heads hPS v hv
  have hrootH : ∀ h ∈ H, Root bs h = h := by
    intro h hh
    exact root_head hPS h hh
  have hrootOut : ∀ v, v ∉ pattern.freeVars → Root bs v = v := root_out hPS
  have hconst : ∀ x, constOn bs x = true ↔ ∀ v ∈ pattern.freeVars, x v = x (Root bs v) := constOn_iff hPS
  have hfilt : (pattern.freeVars.filter (fun v => H.contains v)).Perm H := by
    have hp := perm_filter_of_nodup hspec.1 hVnd hHsub
    simpa using hp.symm
  have hpermV : pattern.freeVars.Perm (H ++ M) := by
    have h1 := filter_append_compl H.contains pattern.freeVars
    have h2 : (pattern.freeVars.filter (fun v => H.contains v) ++
        pattern.freeVars.filter (fun v => !H.contains v)).Perm
        (H ++ M) := perm_append hfilt (by rfl)
    exact h1.trans h2
  rw [integrate_perm n hpermV b (fun x => if constOn bs x then F x else 0)]
  rw [integrate_append]
  apply integrate_congr_bindings
  intro y hy
  have hyH : ∀ h ∈ H, y h ∈ List.range n := by
    intro h hh
    exact bindings_range n H b y hy h hh
  have hyfixed : ∀ v ∉ H, y v = b v := by
    intro v hv
    exact bindings_fixed n H b y hy v hv
  let x0 : Bind := fun v => y (Root bs v)
  have hx0V : ∀ v ∈ pattern.freeVars, x0 v ∈ List.range n := by
    intro v hv
    have hr := hrootV v hv
    simpa [x0] using hyH (Root bs v) hr
  have hMsub : ∀ v ∈ M, v ∈ pattern.freeVars := by
    intro v hv
    exact (List.mem_filter.mp hv).1
  have hMnotH : ∀ v ∈ M, v ∉ H := by
    intro v hv
    have hnot := (List.mem_filter.mp hv).2
    simpa using hnot
  have hMnd : M.Nodup := hVnd.filter _
  have hRnot : ∀ m ∈ M, Root bs m ∉ M := by
    intro m hm hmem
    have hr := hrootV m (hMsub m hm)
    exact hMnotH (Root bs m) hmem hr
  have hyrange : ∀ m ∈ M, y (Root bs m) ∈ List.range n := by
    intro m hm
    exact hyH (Root bs m) (hrootV m (hMsub m hm))
  have hinner : integrate n M y (fun x => if constOn bs x then F x else 0) = F x0 := by
    calc
      integrate n M y (fun x => if constOn bs x then F x else 0)
          = integrate n M y (fun x => if M.all (fun m => x m == y (Root bs m)) then F x0 else 0) := by
            apply integrate_congr_bindings
            intro x hx
            have hxfixedH : ∀ h ∈ H, x h = y h := by
              intro h hh
              have hnot : h ∉ M := by
                intro hm
                exact hMnotH h hm hh
              rw [bindings_fixed n M y x hx h hnot]
            by_cases hall : M.all (fun m => x m == y (Root bs m)) = true
            · rw [ite_eq_left hall]
              have hxFx0 : ∀ v ∈ pattern.freeVars, x v = x0 v := by
                intro v hv
                by_cases hvH : v ∈ H
                · have hrv := hrootH v hvH
                  change x v = y (Root bs v)
                  rw [hxfixedH v hvH, hrv]
                · have hvM : v ∈ M := by
                    simp [M, hv, hvH]
                  have hvEq := List.all_eq_true.mp hall v hvM
                  change x v = y (Root bs v)
                  simpa using hvEq
              have hcond : ∀ v ∈ pattern.freeVars, x v = x (Root bs v) := by
                intro v hv
                have hxv := hxFx0 v hv
                have hxroot : x (Root bs v) = y (Root bs v) :=
                  hxfixedH (Root bs v) (hrootV v hv)
                exact hxv.trans (by simpa [x0] using hxroot.symm)
              rw [ite_eq_left ((hconst x).2 hcond)]
              exact hF x x0 hxFx0
            · have hallnot : ¬ M.all (fun m => x m == y (Root bs m)) = true := by
                intro h
                exact hall h
              rw [ite_eq_right hallnot]
              have hcondnot : ¬ (∀ v ∈ pattern.freeVars, x v = x (Root bs v)) := by
                intro hc
                apply hall
                apply List.all_eq_true.mpr
                intro m hm
                have hcv := hc m (hMsub m hm)
                have hrv := hrootV m (hMsub m hm)
                have hxrv : x (Root bs m) = y (Root bs m) := hxfixedH (Root bs m) hrv
                simp [hcv, hxrv]
              have hconstnot : ¬ constOn bs x = true := by
                intro hx'
                exact hcondnot ((hconst x).1 hx')
              rw [ite_eq_right hconstnot]
      _ = F x0 := inner_collapse n M (fun v => Root bs v) y (F x0) hMnd hRnot hyrange
  simpa [x0] using hinner.symm






private theorem mobius_point (x : Bind) :
    ((partitions pattern.freeVars).map (fun bs =>
      mobius bs * (if constOn bs x then (1 : Int) else 0))).sum =
    (if (pattern.freeVars.map x).Nodup then (1 : Int) else 0) := by
  have e32 : (x 3 = x 2) = (x 2 = x 3) := propext eq_comm
  have e02 : (x 0 = x 2) = (x 2 = x 0) := propext eq_comm
  have e12 : (x 1 = x 2) = (x 2 = x 1) := propext eq_comm
  have e03 : (x 0 = x 3) = (x 3 = x 0) := propext eq_comm
  have e13 : (x 1 = x 3) = (x 3 = x 1) := propext eq_comm
  have e10 : (x 1 = x 0) = (x 0 = x 1) := propext eq_comm
  by_cases h23 : x 2 = x 3 <;>
  by_cases h20 : x 2 = x 0 <;>
  by_cases h21 : x 2 = x 1 <;>
  by_cases h30 : x 3 = x 0 <;>
  by_cases h31 : x 3 = x 1 <;>
  by_cases h01 : x 0 = x 1 <;>
  simp [pattern, partitions, mobius, factorial, constOn, headOf,
    e32, e02, e12, e03, e13, e10, h23, h20, h21, h30, h31, h01]

theorem sound_CollisionCorrection : CollisionCorrection.Goal := by
  intro n db b
  let V := pattern.freeVars
  let F : Bind → Int := fun x => (pattern.atoms.map (fun a => value db a x)).prod
  have hF : ∀ x y, (∀ v ∈ V, x v = y v) → F x = F y := by
    intro x y hxy
    dsimp only [F, V]
    simp [pattern, value]
    rw [hxy 0 (by native_decide), hxy 2 (by native_decide),
      hxy 1 (by native_decide), hxy 3 (by native_decide)]
  have hcoll : ∀ bs ∈ partitions V,
      collapsed pattern n db b bs =
        integrate n V b (fun x => if constOn bs x then F x else 0) := by
    intro bs hbs
    unfold collapsed
    change integrate n (Heads bs) b (fun y => F (fun v => y (Root bs v))) = _
    exact collapse_sum n b F bs hbs hF
  change integrate n V b (fun x => if (V.map x).Nodup then F x else 0) =
    ((partitions V).map (fun bs => mobius bs * collapsed pattern n db b bs)).sum
  calc
    integrate n V b (fun x => if (V.map x).Nodup then F x else 0)
        = ((bindings n V b).map (fun x => if (V.map x).Nodup then F x else 0)).sum :=
            bindings_sum n V b _
    _ = ((bindings n V b).map (fun x => F x *
          ((partitions V).map (fun bs => mobius bs *
            (if constOn bs x then (1 : Int) else 0))).sum)).sum := by
          apply sum_congr
          intro x hx
          rw [mobius_point x]
          by_cases hN : (V.map x).Nodup <;> simp [hN, V]
    _ = ((bindings n V b).map (fun x => ((partitions V).map (fun bs =>
          mobius bs * (if constOn bs x then F x else 0))).sum)).sum := by
          apply sum_congr
          intro x hx
          rw [show (fun bs => mobius bs * (if constOn bs x then F x else 0)) =
              (fun bs => (mobius bs * (if constOn bs x then (1 : Int) else 0)) * F x) by
            funext bs
            by_cases h : constOn bs x <;> simp [h]]
          rw [sum_mul_right]
          ac_rfl
    _ = ((partitions V).map (fun bs => mobius bs *
          ((bindings n V b).map (fun x => if constOn bs x then F x else 0)).sum)).sum := by
          rw [show (fun x => ((partitions V).map (fun bs =>
              mobius bs * (if constOn bs x then F x else 0))).sum) =
              (fun x => ((partitions V).map (fun bs =>
                (fun x => mobius bs * (if constOn bs x then F x else 0)) x)).sum) by rfl]
          rw [sum_swap]
          apply congrArg List.sum
          apply List.map_congr_left
          intro bs hbs
          rw [sum_mul_left]
    _ = ((partitions V).map (fun bs => mobius bs *
          integrate n V b (fun x => if constOn bs x then F x else 0))).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro bs hbs
          rw [bindings_sum]
    _ = ((partitions V).map (fun bs => mobius bs * collapsed pattern n db b bs)).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro bs hbs
          rw [hcoll bs hbs]

-- Orbit-count helpers (copied locally from a sibling proof).
def R : Nat → (Nat → Int) → Int
  | 0, _ => 0
  | n+1, g => R n g + g n

theorem R_congr {n : Nat} {g h : Nat → Int} (H : ∀ i, i < n → g i = h i) : R n g = R n h := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [R]; rw [ih (fun i hi => H i (by omega)), H n (by omega)]

@[congr] theorem R_congr' {n m : Nat} {g h : Nat → Int} (e : n = m)
    (H : ∀ i, i < n → g i = h i) : R n g = R m h := by subst e; exact R_congr H

theorem R_add (n : Nat) (g h : Nat → Int) : R n (fun i => g i + h i) = R n g + R n h := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [R, ih]; omega

theorem R_mul (n : Nat) (c : Int) (g : Nat → Int) : R n (fun i => c * g i) = c * R n g := by
  induction n with
  | zero => simp [R]
  | succ n ih => simp only [R, ih, Int.mul_add]

theorem R_zero (n : Nat) : R n (fun _ => 0) = 0 := by
  induction n with
  | zero => rfl
  | succ n ih => simp only [R, ih]; rfl

theorem R_const_ite (n : Nat) (p : Prop) [Decidable p] (g : Nat → Int) :
    R n (fun i => if p then g i else 0) = if p then R n g else 0 := by
  by_cases h : p <;> simp [h, R_zero]

def inj2 (n : Nat) (f : Nat → Nat → Int) := R n fun a => R n fun b => if a ≠ b then f a b else 0
def inc2 (n : Nat) (f : Nat → Nat → Int) := R n fun a => R n fun b => if b < a then f a b else 0

theorem lvl2 (f : Nat → Nat → Int) (hs : ∀ a b, f a b = f b a) (n : Nat) :
    inj2 n f = 2 * inc2 n f := by
  induction n with
  | zero => simp [inj2, inc2, R]
  | succ n ih =>
    simp only [inj2, inc2] at ih ⊢
    simp only [R]
    simp (config := {contextual := true}) [R_add, Nat.ne_of_lt, Nat.ne_of_gt, Nat.lt_irrefl,
      show ∀ a, a < n → ¬ n < a from fun a h => by omega]
    simp only [ne_eq, ite_not] at ih
    have e : (R n fun i => f i n) = R n fun i => f n i := R_congr (fun i _ => hs i n)
    omega

def inj3 (n : Nat) (f : Nat → Nat → Nat → Int) :=
  R n fun a => R n fun b => R n fun c => if a ≠ b ∧ a ≠ c ∧ b ≠ c then f a b c else 0
def inc3 (n : Nat) (f : Nat → Nat → Nat → Int) :=
  R n fun a => R n fun b => R n fun c => if c < b ∧ b < a then f a b c else 0

theorem lvl3 (f : Nat → Nat → Nat → Int) (h1 : ∀ a b c, f a b c = f b a c)
    (h2 : ∀ a b c, f a b c = f a c b) (n : Nat) : inj3 n f = 6 * inc3 n f := by
  induction n with
  | zero => simp [inj3, inc3, R]
  | succ n ih =>
    simp only [inj3, inc3, ne_eq] at ih ⊢
    simp only [R]
    simp (config := {contextual := true}) [R_add, R_zero, Nat.ne_of_lt, Nat.ne_of_gt, Nat.lt_irrefl,
      show ∀ a, a < n → ¬ n < a from fun a h => by omega]
    have L := lvl2 (fun a b => f n a b) (fun a b => h2 n a b) n
    simp only [inj2, inc2, ne_eq] at L
    have t1 : (R n fun i => R n fun j => if i = j then 0 else f i j n)
        = R n fun a => R n fun b => if ¬ a = b then f n a b else 0 := by
      apply R_congr; intro i _; apply R_congr; intro j _
      by_cases hij : i = j <;> simp [hij]
      rw [h2 i j n, h1 i n j]
    have t2 : (R n fun i => R n fun j => if i = j then 0 else f i n j)
        = R n fun a => R n fun b => if ¬ a = b then f n a b else 0 := by
      apply R_congr; intro i _; apply R_congr; intro j _
      by_cases hij : i = j <;> simp [hij]
      rw [h1 i n j]
    have t3 : (R n fun i => R n fun j => if i = j then 0 else f n i j)
        = R n fun a => R n fun b => if ¬ a = b then f n a b else 0 := by
      apply R_congr; intro i _; apply R_congr; intro j _
      by_cases hij : i = j <;> simp [hij]
    omega

def inj4 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :=
  R n fun a => R n fun b => R n fun c => R n fun d =>
    if a ≠ b ∧ a ≠ c ∧ a ≠ d ∧ b ≠ c ∧ b ≠ d ∧ c ≠ d then f a b c d else 0
def inc4 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :=
  R n fun a => R n fun b => R n fun c => R n fun d => if d < c ∧ c < b ∧ b < a then f a b c d else 0

theorem lvl4 (f : Nat → Nat → Nat → Nat → Int) (h1 : ∀ a b c d, f a b c d = f b a c d)
    (h2 : ∀ a b c d, f a b c d = f a c b d) (h3 : ∀ a b c d, f a b c d = f a b d c) (n : Nat) :
    inj4 n f = 24 * inc4 n f := by
  induction n with
  | zero => simp [inj4, inc4, R]
  | succ n ih =>
    simp only [inj4, inc4, ne_eq] at ih ⊢
    simp only [R]
    simp (config := {contextual := true}) [R_add, R_zero, Nat.ne_of_lt, Nat.ne_of_gt, Nat.lt_irrefl,
      show ∀ a, a < n → ¬ n < a from fun a h => by omega]
    have L := lvl3 (fun a b c => f n a b c) (fun a b c => h2 n a b c) (fun a b c => h3 n a b c) n
    simp only [inj3, inc3, ne_eq] at L
    have key : ∀ (u : Nat → Nat → Nat → Int), (∀ a b c, u a b c = f n a b c) →
        (R n fun i => R n fun j => R n fun k => if ¬i = j ∧ ¬i = k ∧ ¬j = k then u i j k else 0)
        = R n fun a => R n fun b => R n fun c => if ¬a = b ∧ ¬a = c ∧ ¬b = c then f n a b c else 0 := by
      intro u hu
      apply R_congr; intro i _; apply R_congr; intro j _; apply R_congr; intro k _
      rw [hu]
    have t1 := key (fun i j k => f i j k n) (fun a b c => by
      show f a b c n = f n a b c
      rw [h3 a b c n, h2 a b n c, h1 a n b c])
    have t2 := key (fun i j k => f i j n k) (fun a b c => by
      show f a b n c = f n a b c
      rw [h2 a b n c, h1 a n b c])
    have t3 := key (fun i j k => f i n j k) (fun a b c => by
      show f a n b c = f n a b c
      rw [h1 a n b c])
    omega

theorem sum_eq_R (n : Nat) (g : Nat → Int) : ((List.range n).map g).sum = R n g := by
  induction n with
  | zero => rfl
  | succ n ih => simp [List.range_succ, R, ih]

theorem integrate4 (n : Nat) (b : Bind) (F : Bind → Int) :
    integrate n [3,2,1,0] b F = R n fun w => R n fun x => R n fun y => R n fun z =>
      F (put (put (put (put b 3 w) 2 x) 1 y) 0 z) := by
  simp [integrate, sum_eq_R]

def S (n : Nat) (db : DB) (i j : Nat) : Int := if i < n ∧ j < n then db 0 i j else 0
def F4 (n : Nat) (db : DB) (a b c d : Nat) : Int :=
  S n db d c * (S n db d b * (S n db d a * (S n db c b * (S n db c a * (S n db b a * 1)))))

theorem sound_OrbitRepresentative : OrbitRepresentative.Goal := by
  intro n db b hsym
  have hS : ∀ i j, S n db i j = S n db j i := by
    intro i j; unfold S
    by_cases h : i < n ∧ j < n
    · have h' : j < n ∧ i < n := ⟨h.2, h.1⟩
      simp only [h, and_self, ↓reduceIte]; exact hsym i h.1 j h.2
    · have h' : ¬ (j < n ∧ i < n) := fun h' => h ⟨h'.2, h'.1⟩
      simp only [h, h', ↓reduceIte]
  have h1 : ∀ a b c d, F4 n db a b c d = F4 n db b a c d := by
    intro a b c d; unfold F4; rw [hS a b]; ac_rfl
  have h2 : ∀ a b c d, F4 n db a b c d = F4 n db a c b d := by
    intro a b c d; unfold F4; rw [hS b c]; ac_rfl
  have h3 : ∀ a b c d, F4 n db a b c d = F4 n db a b d c := by
    intro a b c d; unfold F4; rw [hS c d]; ac_rfl
  have L := lvl4 (F4 n db) h1 h2 h3 n
  have hpr : ∀ x : Bind, product (factors pattern db) x =
      (pattern.atoms.map (fun a => value db a x)).prod := by
    intro x; simp [product, factors, List.map_map, Function.comp_def]
  have hp : ∀ w x y z, w < n → x < n → y < n → z < n →
      (pattern.atoms.map (fun a => value db a (put (put (put (put b 3 w) 2 x) 1 y) 0 z))).prod
        = F4 n db w x y z := by
    intro w x y z hw hx hy hz
    simp [pattern, value, put, F4, S, hw, hx, hy, hz]
  have e1 : injective pattern n db b = inj4 n (F4 n db) := by
    unfold injective inj4
    rw [show pattern.freeVars = [3,2,1,0] from rfl, integrate4]
    apply R_congr; intro w hw; apply R_congr; intro x hx; apply R_congr; intro y hy
    apply R_congr; intro z hz
    have := hp w x y z hw hx hy hz
    simp only [put, List.map_cons, List.map_nil, List.nodup_cons, List.mem_cons,
      List.not_mem_nil, or_false]
    simp at *
    split <;> split <;> first | exact this | rfl | omega
  have e2 : integrate n pattern.freeVars b (fun x =>
      if x 0 < x 1 && x 1 < x 2 && x 2 < x 3 then product (factors pattern db) x else 0)
      = inc4 n (F4 n db) := by
    unfold inc4
    rw [show pattern.freeVars = [3,2,1,0] from rfl, integrate4]
    apply R_congr; intro w hw; apply R_congr; intro x hx; apply R_congr; intro y hy
    apply R_congr; intro z hz
    have := hp w x y z hw hx hy hz
    rw [hpr]
    simp [put]
    split <;> split <;> first | exact this | rfl | omega
  rw [e1, e2, L]

end TinylambOpt.ResearchProofs.Atlas.JoinPlans.SupplierCliqueCollisionAndOrbit
