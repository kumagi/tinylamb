import TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26
import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4d02453f08
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V2 (sum_mul_left)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cee4ddcf26.V1 (Respects erase_erase_filter filter_and_ne_of_not_mem filter_and_ne_of_not_mem2 filter_ne_eq_erase integrate_add integrate_congr integrate_mul_left integrate_mul_right integrate_snoc integrate_sub mem_of_partition_fst mem_of_partition_snd mem_partition_notp mem_partition_p partition_filters partition_loop_spec product_eliminate product_filter_mul product_partition_get product_put_eq product_respects_eq put_comm_ne put_dst_pinned put_pinned put_put put_self respects_eliminate respects_fold_eliminate respects_msg respects_put respects_value rsum rsum_add rsum_const_zero rsum_succ sum_add sum_const sum_map_congr sum_mul_right sum_neg sum_sub)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (dot total)

namespace V1
theorem sum_swap {α β} (l : List α) (l' : List β) (F : α → β → Int) :
    (l.map (fun a => (l'.map (fun b => F a b)).sum)).sum =
    (l'.map (fun b => (l.map (fun a => F a b)).sum)).sum := by
  induction l with
  | nil =>
      simp only [List.map_nil, List.sum_nil]
      rw [sum_const]
      simp
  | cons a l ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      simp [sum_add, Int.add_assoc, Int.add_comm]

theorem integrate_swap (n v w : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) :
    integrate n (v :: w :: vs) b f = integrate n (w :: v :: vs) b f := by
  by_cases h : v == w
  · have hvw : v = w := Nat.eq_of_beq_eq_true h
    subst w
    rfl
  · have hne : (v != w) = true := by simpa using h
    change ((List.range n).map (fun x =>
        ((List.range n).map (fun y => integrate n vs (put (put b v x) w y) f)).sum)).sum =
      ((List.range n).map (fun x =>
        ((List.range n).map (fun y => integrate n vs (put (put b w x) v y) f)).sum)).sum
    rw [sum_swap]
    apply sum_map_congr
    intro x hx
    apply sum_map_congr
    intro y hy
    rw [put_comm_ne b v w y x hne]

theorem integrate_rotate (n v : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) :
    integrate n (v :: vs) b f = integrate n (vs ++ [v]) b f := by
  induction vs generalizing b with
  | nil => rfl
  | cons w ws ih =>
      rw [integrate_swap]
      change ((List.range n).map (fun x => integrate n (v :: ws) (put b w x) f)).sum =
        ((List.range n).map (fun x => integrate n (ws ++ [v]) (put b w x) f)).sum
      exact integrate_congr n [w] b _ _ ih

theorem integrate_cons_singleton (n v : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) :
    integrate n (v :: vs) b f = integrate n vs b (fun b' => integrate n [v] b' f) := by
  rw [integrate_rotate, integrate_snoc]

theorem product_fold_eliminate (n : Nat) (vs : List Nat) (fs : List Factor) (b : Bind)
    (hres : ∀ f ∈ fs, Respects f) :
    product (vs.foldl (fun fs v => eliminate n v fs) fs) b = integrate n vs b (product fs) := by
  induction vs generalizing fs with
  | nil => rfl
  | cons v vs ih =>
      change product (vs.foldl (fun fs v => eliminate n v fs) (eliminate n v fs)) b =
        integrate n (v :: vs) b (product fs)
      rw [ih (eliminate n v fs) (respects_eliminate n v fs hres)]
      rw [integrate_cons_singleton n v vs b (product fs)]
      apply integrate_congr
      intro b'
      exact product_eliminate n v fs b' hres

theorem integrate_perm (n : Nat) {vs vs' : List Nat} (h : vs.Perm vs') :
    ∀ (b : Bind) (f : Bind → Int), integrate n vs b f = integrate n vs' b f := by
  induction h with
  | nil => intro b f; rfl
  | cons x h ih =>
      intro b f
      change ((List.range n).map (fun t => integrate n _ (put b x t) f)).sum =
        ((List.range n).map (fun t => integrate n _ (put b x t) f)).sum
      apply sum_map_congr
      intro t ht
      exact ih (put b x t) f
  | swap x y l =>
      intro b f
      exact integrate_swap n y x l b f
  | trans h1 h2 ih1 ih2 =>
      intro b f
      rw [ih1 b f, ih2 b f]

theorem integrate_front (n v : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) (hv : v ∈ vs) :
    integrate n vs b f = integrate n (v :: vs.erase v) b f :=
  integrate_perm n (List.perm_cons_erase hv) b f

theorem integrate_pivot (n : Nat) (vs : List Nat) (src dst : Nat) (b : Bind) (f : Bind → Int)
    (hnd : vs.Nodup) (hne : src ≠ dst) :
    integrate n vs b f =
      let cand := fun v => if vs.contains v then List.range n else [b v]
      let vars := vs.filter (fun v => v != src && v != dst)
      ((cand src).map (fun u => ((cand dst).map (fun w =>
        integrate n vars (put (put b src u) dst w) f)).sum)).sum := by
  dsimp only
  by_cases hsrc : vs.contains src = true
  case pos =>
    have hsrcm : src ∈ vs := by simpa using hsrc
    by_cases hdst : vs.contains dst = true
    case pos =>
      have hdstm : dst ∈ vs := by simpa using hdst
      have hvars : (vs.erase src).erase dst = vs.filter (fun v => v != src && v != dst) :=
        erase_erase_filter vs src dst hnd
      have hdstm_erase : dst ∈ vs.erase src :=
        (List.mem_erase_of_ne (a := dst) (b := src) hne.symm).mpr hdstm
      have h1 : integrate n vs b f = integrate n (src :: vs.erase src) b f :=
        integrate_perm n (List.perm_cons_erase hsrcm) b f
      rw [h1, if_pos hsrc, if_pos hdst]
      change ((List.range n).map (fun u => integrate n (vs.erase src) (put b src u) f)).sum =
        ((List.range n).map (fun u =>
          ((List.range n).map (fun w =>
            integrate n (vs.filter (fun v => v != src && v != dst)) (put (put b src u) dst w) f)).sum)).sum
      apply sum_map_congr
      intro u hu
      have h2 : integrate n (vs.erase src) (put b src u) f =
          integrate n (dst :: (vs.erase src).erase dst) (put b src u) f :=
        integrate_perm n (List.perm_cons_erase hdstm_erase) (put b src u) f
      rw [h2]
      change ((List.range n).map (fun w => integrate n ((vs.erase src).erase dst) (put (put b src u) dst w) f)).sum =
        ((List.range n).map (fun w =>
          integrate n (vs.filter (fun v => v != src && v != dst)) (put (put b src u) dst w) f)).sum
      rw [hvars]
    case neg =>
      have hdstm : dst ∉ vs := by simpa using hdst
      have hvars : vs.filter (fun v => v != src && v != dst) = vs.erase src := by
        rw [filter_and_ne_of_not_mem2 vs src dst hdstm]
        exact filter_ne_eq_erase vs src hnd
      have h1 : integrate n vs b f = integrate n (src :: vs.erase src) b f :=
        integrate_perm n (List.perm_cons_erase hsrcm) b f
      rw [h1, if_pos hsrc, if_neg hdst]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
      change ((List.range n).map (fun u => integrate n (vs.erase src) (put b src u) f)).sum = _
      apply sum_map_congr
      intro u hu
      rw [hvars, put_dst_pinned b src dst u hne]
  case neg =>
    have hsrcm : src ∉ vs := by simpa using hsrc
    by_cases hdst : vs.contains dst = true
    case pos =>
      have hdstm : dst ∈ vs := by simpa using hdst
      have hvars : vs.filter (fun v => v != src && v != dst) = vs.erase dst := by
        rw [filter_and_ne_of_not_mem vs src dst hsrcm]
        exact filter_ne_eq_erase vs dst hnd
      have h1 : integrate n vs b f = integrate n (dst :: vs.erase dst) b f :=
        integrate_perm n (List.perm_cons_erase hdstm) b f
      rw [h1, if_neg hsrc, if_pos hdst]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
      change ((List.range n).map (fun w => integrate n (vs.erase dst) (put b dst w) f)).sum = _
      apply sum_map_congr
      intro w hw
      rw [hvars, put_pinned b src]
    case neg =>
      have hdstm : dst ∉ vs := by simpa using hdst
      rw [if_neg hsrc, if_neg hdst]
      have hvars : vs.filter (fun v => v != src && v != dst) = vs := by
        apply List.filter_eq_self.mpr
        intro v hv
        have hvs : v ≠ src := by intro h; subst h; exact hsrcm hv
        have hvd : v ≠ dst := by intro h; subst h; exact hdstm hv
        simp [hvs, hvd]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
      rw [hvars]
      rw [put_pinned b src, put_pinned b dst]

theorem rsum_const_mul (n : Nat) (c : Int) (f : Nat → Int) :
    rsum n (fun i => c * f i) = c * rsum n f := by
  exact sum_mul_left (List.range n) f c

theorem rsum_mul_const (n : Nat) (f : Nat → Int) (c : Int) :
    rsum n (fun i => f i * c) = rsum n f * c := by
  exact sum_mul_right (List.range n) f c

theorem boundary_messages (p : Pattern) :
    ∀ n db b, elimination p n db b = reference p n db b := by
  intro n db b
  unfold elimination reference
  rw [product_fold_eliminate]
  · unfold product factors
    simp only [List.map_map]
    rfl
  · intro f hf
    simp only [factors, List.mem_map] at hf
    rcases hf with ⟨a, ha, rfl⟩
    exact respects_value db a

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4d02453f08
