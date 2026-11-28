import TinylambOpt.ResearchProofs.SharedPairs.Pair_aa9926e25b
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `PromoInventory.CollisionCorrection` — `∀ n db b, injective pattern n db b =
  ((partitions pattern.freeVars).map (fun bs => mobius bs * collapsed pattern n db b
  bs)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! CollisionCorrection for `PromoInventory`: the injective (all-distinct) join
equals the signed sum over equality-block collapses (Möbius inversion on the
partition lattice of the free variables `[1,2,0,3]`). Truth was checked first by
exhaustive `native_decide` evaluation over all 2^12 and 3^12 signed databases on
two values per variable, plus 300 pseudo-random signed databases on n = 3.

The argument is the same lattice inversion used for `CountryReturn`, instantiated
at this pattern; the only pattern-specific steps are the finite structural checks
and the 4-variable pointwise Möbius identity below. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PromoInventory_CollisionCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_aa9926e25b.V1 (Heads PSb Root bindings bindings_fixed bindings_range bindings_sum cons_append_perm constOn filter_append_compl find_eq_some_unique find_none_of_all_false headOf head_mem_heads head_mem_heads_cons inner_collapse integrate_append integrate_congr_bindings integrate_perm integrate_swap integrate_zero_of_false perm_append perm_append_left perm_append_right perm_filter_of_nodup put_comm_ne put_same put_self rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_ite_eq_single rsum_mul_const rsum_succ rsum_zero_const sum_add sum_congr sum_eq_zero sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.PromoInventory

/-- Sanity checks on the concrete constants of the PromoInventory pattern. -/
example : pattern.freeVars = [1, 2, 0, 3] := by rfl
example : pattern.atoms =
    [⟨0, 0, 1⟩, ⟨0, 1, 2⟩, ⟨0, 2, 3⟩, ⟨0, 3, 0⟩, ⟨2, 0, 2⟩, ⟨1, 1, 3⟩] := by rfl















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
  have e21 : (x 2 = x 1) = (x 1 = x 2) := propext eq_comm
  have e01 : (x 0 = x 1) = (x 1 = x 0) := propext eq_comm
  have e31 : (x 3 = x 1) = (x 1 = x 3) := propext eq_comm
  have e02 : (x 0 = x 2) = (x 2 = x 0) := propext eq_comm
  have e32 : (x 3 = x 2) = (x 2 = x 3) := propext eq_comm
  have e30 : (x 3 = x 0) = (x 0 = x 3) := propext eq_comm
  by_cases h12 : x 1 = x 2 <;>
  by_cases h10 : x 1 = x 0 <;>
  by_cases h13 : x 1 = x 3 <;>
  by_cases h20 : x 2 = x 0 <;>
  by_cases h23 : x 2 = x 3 <;>
  by_cases h03 : x 0 = x 3 <;>
  simp [pattern, partitions, mobius, factorial, constOn, headOf,
    e21, e01, e31, e02, e32, e30, h12, h10, h13, h20, h23, h03]

theorem sound_PromoInventory_CollisionCorrection : CollisionCorrection.Goal := by
  intro n db b
  let V := pattern.freeVars
  /- Pin the non-free variables (here variable 0) to the incoming binding. -/
  let xv : Bind → Bind := fun x v => if v ∈ V then x v else b v
  let F : Bind → Int := fun x => (pattern.atoms.map (fun a => value db a (xv x))).prod
  have hF : ∀ x y, (∀ v ∈ V, x v = y v) → F x = F y := by
    intro x y hxy
    dsimp only [F]
    apply congrArg List.prod
    apply List.map_congr_left
    intro a ha
    dsimp only [value, xv]
    congr 1
    · by_cases hv : a.src ∈ V
      · simp [hv, hxy a.src hv]
      · simp [hv]
    · by_cases hv : a.dst ∈ V
      · simp [hv, hxy a.dst hv]
      · simp [hv]
  have hinj : injective pattern n db b =
      integrate n V b (fun x => if (V.map x).Nodup then F x else 0) := by
    unfold injective
    change integrate n V b (fun x => if (V.map x).Nodup then
        (pattern.atoms.map (fun a => value db a x)).prod else 0) =
      integrate n V b (fun x => if (V.map x).Nodup then F x else 0)
    rw [bindings_sum, bindings_sum]
    apply sum_congr
    intro x hx
    have hxfixed : ∀ v ∉ V, x v = b v := bindings_fixed n V b x hx
    have hval : (pattern.atoms.map (fun a => value db a x)).prod = F x := by
      dsimp only [F, xv]
      apply congrArg List.prod
      apply List.map_congr_left
      intro a ha
      dsimp only [value]
      congr 1
      · by_cases hv : a.src ∈ V
        · simp [hv]
        · have hxv := hxfixed a.src hv
          simp [hv, hxv]
      · by_cases hv : a.dst ∈ V
        · simp [hv]
        · have hxv := hxfixed a.dst hv
          simp [hv, hxv]
    rw [hval]
  have hcoll : ∀ bs ∈ partitions V,
      collapsed pattern n db b bs =
        integrate n V b (fun x => if constOn bs x then F x else 0) := by
    intro bs hbs
    have hPS := ps_of_mem hbs
    have hspec := heads_spec hbs
    have hpinAll : ∀ (y : Bind), y ∈ bindings n (Heads bs) b →
        (pattern.atoms.map (fun a => value db a (fun v => y (Root bs v)))).prod =
          F (fun v => y (Root bs v)) := by
      intro y hy
      dsimp only [F, xv]
      apply congrArg List.prod
      apply List.map_congr_left
      intro a ha
      dsimp only [value]
      congr 1
      · have hpin : ∀ v, v ∉ V → b v = y (Root bs v) := by
          intro v hv
          have hvH : v ∉ Heads bs := by
            intro hvhead
            exact hv (hspec.2 v hvhead)
          rw [root_out hPS v hv]
          exact (bindings_fixed n (Heads bs) b y hy v hvH).symm
        by_cases hv : a.src ∈ V
        · simp [hv]
        · simp [hv, hpin a.src hv]
      · have hpin : ∀ v, v ∉ V → b v = y (Root bs v) := by
          intro v hv
          have hvH : v ∉ Heads bs := by
            intro hvhead
            exact hv (hspec.2 v hvhead)
          rw [root_out hPS v hv]
          exact (bindings_fixed n (Heads bs) b y hy v hvH).symm
        by_cases hv : a.dst ∈ V
        · simp [hv]
        · simp [hv, hpin a.dst hv]
    unfold collapsed
    change integrate n (Heads bs) b (fun y =>
        (pattern.atoms.map (fun a => value db a (fun v => y (Root bs v)))).prod) = _
    calc
      integrate n (Heads bs) b (fun y =>
          (pattern.atoms.map (fun a => value db a (fun v => y (Root bs v)))).prod)
          = integrate n (Heads bs) b (fun y => F (fun v => y (Root bs v))) := by
              apply integrate_congr_bindings
              intro y hy
              exact hpinAll y hy
      _ = integrate n V b (fun x => if constOn bs x then F x else 0) :=
              collapse_sum n b F bs hbs hF
  rw [hinj]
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

end TinylambOpt.ResearchProofs.Atlas.Goal_PromoInventory_CollisionCorrection
