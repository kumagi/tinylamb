import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ebbed03147
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
def inBox (q : Box) (v : Point) : Bool :=
  decide (q.x0 ≤ v.x ∧ v.x < q.x1 ∧ q.y0 ≤ v.y ∧ v.y < q.y1)

def stencilWeight (s : Shape) (b : Int) (p v : Point) : Int :=
  ((s.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum

theorem sum_filter_eq_sum_if (rs : Rows) (f : Point × Int → Bool)
    (g : Point × Int → Int) :
    ((rs.filter f).map g).sum = (rs.map (fun r => if f r then g r else 0)).sum := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
      by_cases h : f r = true <;> simp [h, ih]

theorem mul_sum_map_snd (rs : Rows) (c : Int) :
    (rs.map (fun r => c * r.2)).sum = c * (rs.map Prod.snd).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih => simp [ih, Int.mul_add]

theorem uniform_coeff_eq (g : Page) (q : Box) (r : Point)
    (hr : g.lower.x ≤ r.x ∧ r.x ≤ g.upper.x ∧ g.lower.y ≤ r.y ∧ r.y ≤ g.upper.y) :
    match uniform g q with
    | some c => c = if inBox q r then q.coeff else 0
    | none => True := by
  unfold uniform
  by_cases hdis : (q.x1 ≤ q.x0 || q.y1 ≤ q.y0 || g.upper.x < q.x0 || q.x1 ≤ g.lower.x ||
      g.upper.y < q.y0 || q.y1 ≤ g.lower.y) = true
  · simp [hdis]
    by_cases hin : inBox q r = true
    · unfold inBox at hin
      simp only [decide_eq_true_eq] at hin
      simp only [Bool.or_eq_true, decide_eq_true_eq] at hdis
      omega
    · simp [hin]
  · by_cases hfull : (q.x0 ≤ g.lower.x && g.upper.x < q.x1 && q.y0 ≤ g.lower.y &&
      g.upper.y < q.y1) = true
    · simp [hdis, hfull]
      have hin : inBox q r = true := by
        unfold inBox
        simp only [decide_eq_true_eq]
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hfull
        rcases hr with ⟨hlx, hux, hly, huy⟩
        omega
      simp [hin]
    · simp [hdis, hfull]

theorem mapM_uniform_coeff (qs : List Box) (g : Page) (r : Point)
    (hr : g.lower.x ≤ r.x ∧ r.x ≤ g.upper.x ∧ g.lower.y ≤ r.y ∧ r.y ≤ g.upper.y) :
    ∀ c : List Int, (qs.mapM (uniform g)) = some c →
      c.sum = (qs.map (fun q => if inBox q r then q.coeff else 0)).sum := by
  induction qs with
  | nil =>
      intro c hc
      simp at hc
      subst c
      simp
  | cons q qs ih =>
      intro c hc
      simp only [List.mapM_cons] at hc
      by_cases hu : ∃ d, uniform g q = some d
      · obtain ⟨d, hd⟩ := hu
        rw [hd] at hc
        cases hqs : qs.mapM (uniform g) with
        | none => simp [hqs] at hc
        | some ws =>
            simp [hqs] at hc
            subst c
            have hcq := uniform_coeff_eq g q r hr
            rw [hd] at hcq
            simp only [List.sum_cons]
            rw [hcq]
            rw [ih ws hqs]
            simp
      · have hnone : uniform g q = none := by
          cases h : uniform g q with
          | none => rfl
          | some d => exact (hu ⟨d, h⟩).elim
        simp [hnone] at hc

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ebbed03147
