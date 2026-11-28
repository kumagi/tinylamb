import TinylambOpt.ResearchProofs.SharedPairs.Pair_427e66d895
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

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

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.SocialJoinBoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Pair_427e66d895.V1 (Respects anchored_repair_generic bin binding_domain_mem bindings bindings_fixed bindings_head bindings_nodup bindings_range bindings_sum carts carts_length carts_mem_cons carts_nodup cover_product_range cpExcl cpExcl_succ cpExcl_zero distinct_pair_sum domain domain_nodup elimination_eq_reference encode encode_injective encode_mem_carts erase_erase_filter factor5 factor_bowtie filter_and_ne_of_not_mem filter_and_ne_of_not_mem2 filter_ne_eq_erase integrate_add integrate_append integrate_congr integrate_cons_singleton integrate_fixed integrate_fixed2 integrate_list_sum integrate_mul_left integrate_mul_right integrate_perm integrate_pivot integrate_rotate integrate_snoc integrate_sub integrate_swap integrate_zero map_eq_on_mem mem_partition_fst mem_partition_notp mem_partition_snd nat_sum_congr nat_sum_const nodup_filter nodup_flatMap nodup_map ordinary_cover_bound partition_filters perm_filter_of_nodup pivot_integral_eq pivot_point prod_diff_telescope prod_indicator prod_map_filter prod_map_mul prod_map_one prod_perm product_eliminate product_filter_mul product_fold_eliminate product_partition_get product_put_eq product_respects_eq products_of_covers put_comm_ne put_dst_dst_value put_get_other put_put_same put_same put_self put_src_dst_value reference_bin_count respects_eliminate respects_msg respects_value rsum rsum_add rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_product rsum_sub rsum_succ satBindings satisfies sum_add sum_congr sum_filter_eq sum_filter_indicator sum_flatMap sum_mul_left sum_mul_right sum_sub sum_swap sum_zero supportList supportList_length supportList_mem supportList_nodup)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)

/-! Basic finite sums and integration. -/


































/-! Variable elimination is exact for scoped factors. -/
















/-! Anchored repair: telescope the product, then pin the changed atom. -/



















/-! Factored model-specific goals. -/



theorem sound_VoteBadge_IndependentArms : VoteBadge.IndependentArms.Goal := by
  intro n db b
  unfold reference
  have hperm : VoteBadge.pattern.freeVars.Perm [1,2,3,4,5] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, VoteBadge.pattern, value, put, total]
  change rsum n (fun u => rsum n (fun x => rsum n (fun y => rsum n (fun v => rsum n (fun w =>
      db 0 (b 0) u * (db 1 u x * (db 2 u y * (db 3 (b 0) v * db 3 v w)))))))) =
    rsum n (fun u => db 0 (b 0) u * rsum n (db 1 u) * rsum n (db 2 u)) *
      rsum n (fun v => db 3 (b 0) v * rsum n (db 3 v))
  exact factor5 n (fun u => db 0 (b 0) u) (fun v => db 3 (b 0) v)
    (fun u x => db 1 u x) (fun u y => db 2 u y) (fun v w => db 3 v w)

theorem sound_ReplyCycle_UndirectedTrace : ReplyCycle.UndirectedTrace.Goal := by
  intro n db b hsym
  unfold reference
  have hperm : ReplyCycle.pattern.freeVars.Perm [0,1,2,3] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, ReplyCycle.pattern, value, put, bridge, total]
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
  have hi' : i < n := hi
  have hk' : k < n := hk
  have hj' : j < n := hj
  have hl' : l < n := hl
  rw [hsym l hl' i hi', hsym l hl' k hk']
  ac_rfl

theorem sound_FriendBridge_BidirectionalMeet : FriendBridge.BidirectionalMeet.Goal := by
  intro n db b
  simp [reference, integrate, FriendBridge.pattern, value, put, bridge, dot, total]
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
  rw [hreg, rsum_product]

theorem sound_ForumBowtie_ArticulationSquare : ForumBowtie.ArticulationSquare.Goal := by
  intro n db b
  unfold reference
  have hperm : ForumBowtie.pattern.freeVars.Perm [0,1,2,3,4] := by native_decide
  rw [integrate_perm n hperm b]
  simp [integrate, ForumBowtie.pattern, value, put, bridge, loop3, total]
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


theorem sound_CoLikes_DistinctMessages : CoLikes.DistinctMessages.Goal := by
  intro n db b
  simp [integrate, CoLikes.pattern, factors, product, value, put, overlap, dot, total]
  change rsum n (fun u => rsum n (fun v => rsum n (fun x =>
      if u = v then 0 else db 0 x u * (db 0 (b 1) u *
        (db 0 (b 1) v * (db 0 x v * db 2 x (b 1))))))) =
    rsum n (fun x => db 2 x (b 1) *
      ((rsum n (fun j => db 0 x j * db 0 (b 1) j))^2 -
        rsum n (fun j => (db 0 x j * db 0 (b 1) j)^2)))
  calc
    rsum n (fun u => rsum n (fun v => rsum n (fun x =>
        if u = v then 0 else db 0 x u * (db 0 (b 1) u *
          (db 0 (b 1) v * (db 0 x v * db 2 x (b 1)))))))
    _ = rsum n (fun u => rsum n (fun x => rsum n (fun v =>
          if u = v then 0 else db 0 x u * (db 0 (b 1) u *
            (db 0 (b 1) v * (db 0 x v * db 2 x (b 1))))))) := by
            apply rsum_congr
            intro u hu
            exact rsum_comm n n (fun v x => if u = v then 0 else db 0 x u *
              (db 0 (b 1) u * (db 0 (b 1) v * (db 0 x v * db 2 x (b 1)))))
    _ = rsum n (fun x => rsum n (fun u => rsum n (fun v =>
          if u = v then 0 else db 0 x u * (db 0 (b 1) u *
            (db 0 (b 1) v * (db 0 x v * db 2 x (b 1))))))) := by
            exact rsum_comm n n (fun u x => rsum n (fun v =>
              if u = v then 0 else db 0 x u * (db 0 (b 1) u *
                (db 0 (b 1) v * (db 0 x v * db 2 x (b 1))))))
    _ = rsum n (fun x => db 2 x (b 1) * rsum n (fun u => rsum n (fun v =>
          if u = v then 0 else (db 0 x u * db 0 (b 1) u) * (db 0 x v * db 0 (b 1) v)))) := by
            apply rsum_congr
            intro x hx
            rw [show rsum n (fun u => rsum n (fun v =>
                  if u = v then 0 else db 0 x u * (db 0 (b 1) u *
                    (db 0 (b 1) v * (db 0 x v * db 2 x (b 1)))))) =
                rsum n (fun u => db 2 x (b 1) * rsum n (fun v =>
                  if u = v then 0 else (db 0 x u * db 0 (b 1) u) *
                    (db 0 x v * db 0 (b 1) v))) by
              apply rsum_congr
              intro u hu
              have hinner : rsum n (fun v => if u = v then 0 else db 0 x u * (db 0 (b 1) u *
                  (db 0 (b 1) v * (db 0 x v * db 2 x (b 1))))) =
                  db 2 x (b 1) * rsum n (fun v => if u = v then 0 else
                    (db 0 x u * db 0 (b 1) u) * (db 0 x v * db 0 (b 1) v)) := by
                rw [← rsum_const_mul n (db 2 x (b 1))
                  (fun v => if u = v then 0 else
                    (db 0 x u * db 0 (b 1) u) * (db 0 x v * db 0 (b 1) v))]
                apply rsum_congr
                intro v hv
                by_cases h : u = v <;> simp [h] <;> ac_rfl
              rw [hinner]]
            exact rsum_const_mul n (db 2 x (b 1))
              (fun u => rsum n (fun v => if u = v then 0 else
                (db 0 x u * db 0 (b 1) u) * (db 0 x v * db 0 (b 1) v)))
    _ = rsum n (fun x => db 2 x (b 1) *
          ((rsum n (fun j => db 0 x j * db 0 (b 1) j))^2 -
            rsum n (fun j => (db 0 x j * db 0 (b 1) j)^2))) := by
            apply rsum_congr
            intro x hx
            rw [distinct_pair_sum n (fun j => db 0 x j * db 0 (b 1) j)]

/-! Finite-support tools for the fractional edge-cover bound. -/












































/-! Five concrete boundary-message goals. -/

theorem sound_VoteBadge_BoundaryMessages : VoteBadge.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference VoteBadge.pattern n db b

theorem sound_ReplyCycle_BoundaryMessages : ReplyCycle.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference ReplyCycle.pattern n db b

theorem sound_FriendBridge_BoundaryMessages : FriendBridge.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference FriendBridge.pattern n db b

theorem sound_CoLikes_BoundaryMessages : CoLikes.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference CoLikes.pattern n db b

theorem sound_ForumBowtie_BoundaryMessages : ForumBowtie.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference ForumBowtie.pattern n db b

theorem sound_VoteBadge_AnchoredRepair : VoteBadge.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic VoteBadge.pattern n old new b (by native_decide) (by native_decide)

theorem sound_ReplyCycle_AnchoredRepair : ReplyCycle.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic ReplyCycle.pattern n old new b (by native_decide) (by native_decide)

theorem sound_FriendBridge_AnchoredRepair : FriendBridge.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic FriendBridge.pattern n old new b (by native_decide) (by native_decide)

theorem sound_CoLikes_AnchoredRepair : CoLikes.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic CoLikes.pattern n old new b (by native_decide) (by native_decide)

theorem sound_ForumBowtie_AnchoredRepair : ForumBowtie.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic ForumBowtie.pattern n old new b (by native_decide) (by native_decide)

end TinylambOpt.ResearchProofs.Atlas.JoinPlans.SocialJoinBoundaryMessages
