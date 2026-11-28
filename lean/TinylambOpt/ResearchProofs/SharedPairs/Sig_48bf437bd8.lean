import TinylambOpt.ResearchProofs.SharedPairs.Pair_6c750e66a6
import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_48bf437bd8
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c750e66a6.V1 (if_one_mul inBox inBox_iff stencilWeight sum_map_add sum_map_left_mul sum_map_zero)
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
theorem uniform_weight (g : Page) (q : Box) (hg : valid g) :
    match uniform g q with
    | some c => ∀ r ∈ g.rows, c = if inBox q r.1 then q.coeff else 0
    | none => True := by
  cases hu : uniform g q with
  | none => trivial
  | some c =>
      unfold uniform at hu
      split at hu
      · rename_i hdisjoint
        simp only [Option.some.injEq] at hu
        subst c
        intro r hr
        have hv := hg r hr
        simp only [Bool.or_eq_true, decide_eq_true_eq] at hdisjoint
        by_cases hi : q.x0 ≤ r.1.x ∧ r.1.x < q.x1 ∧ q.y0 ≤ r.1.y ∧ r.1.y < q.y1
        · rw [if_pos (by simpa [inBox, and_assoc, decide_eq_true_eq] using hi)]
          omega
        · rw [if_neg (by simpa [inBox, and_assoc, decide_eq_true_eq] using hi)]
      · split at hu
        · rename_i hcover
          simp only [Option.some.injEq] at hu
          subst c
          intro r hr
          have hv := hg r hr
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hcover
          have hi : q.x0 ≤ r.1.x ∧ r.1.x < q.x1 ∧ q.y0 ≤ r.1.y ∧ r.1.y < q.y1 := by
            omega
          rw [if_pos (by simpa [inBox, and_assoc, decide_eq_true_eq] using hi)]
        · simp at hu

theorem page_mass (g : Page) (st : List Box) (hg : valid g) :
    ∀ ws, st.mapM (uniform g) = some ws →
      ws.sum * (g.rows.map Prod.snd).sum =
        (g.rows.map (fun r => ((st.map (fun q => if inBox q r.1 then q.coeff else 0)).sum * r.2))).sum := by
  induction st with
  | nil =>
      intro ws hws
      simp at hws
      subst ws
      simp [sum_map_zero]
  | cons q qs ih =>
      intro ws hws
      cases hu : uniform g q with
      | none =>
          simp [List.mapM_cons, hu] at hws
      | some c =>
          cases hm : qs.mapM (uniform g) with
          | none => simp [List.mapM_cons, hu, hm] at hws
          | some vs =>
              simp [List.mapM_cons, hu, hm] at hws
              subst ws
              have hw0 := uniform_weight g q hg
              rw [hu] at hw0
              have hw : ∀ r ∈ g.rows, c = if inBox q r.1 then q.coeff else 0 := hw0
              have hq : c * (g.rows.map Prod.snd).sum =
                  (g.rows.map (fun r => (if inBox q r.1 then q.coeff else 0) * r.2)).sum := by
                rw [← sum_map_left_mul g.rows c]
                apply congrArg List.sum
                apply List.map_congr_left
                intro r hr
                rw [hw r hr]
              have ht := ih vs hm
              simp only [List.map_cons, List.sum_cons]
              rw [Int.add_mul, hq, ht, ← sum_map_add]
              apply congrArg List.sum
              apply List.map_congr_left
              intro r hr
              rw [Int.add_mul]

theorem pageScan_of_stencil (s : Shape) (b : Int) (p : Point) (g : Page)
    (hg : valid g) (_hb : ∀ r ∈ g.rows, bounded b r.1)
    (hst : ∀ r ∈ g.rows, stencilWeight s b p r.1 = if s.qualifies p r.1 then (1 : Int) else 0) :
    pageScan s b p g = scan s p g.rows := by
  unfold pageScan
  cases hm : (s.stencil b p).mapM (uniform g) with
  | none => rfl
  | some ws =>
      change ws.sum * (g.rows.map Prod.snd).sum = scan s p g.rows
      rw [page_mass g (s.stencil b p) hg ws hm]
      rw [show (g.rows.map (fun r => ((s.stencil b p).map (fun q => if inBox q r.1 then q.coeff else 0)).sum * r.2)) =
          (g.rows.map (fun r => (if s.qualifies p r.1 then (1 : Int) else 0) * r.2)) by
        apply List.map_congr_left
        intro r hr
        rw [← stencilWeight, hst r hr]]
      exact if_one_mul g.rows (fun r => s.qualifies p r.1)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_48bf437bd8
