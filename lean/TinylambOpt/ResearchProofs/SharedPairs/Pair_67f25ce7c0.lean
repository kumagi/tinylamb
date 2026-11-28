import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_67f25ce7c0
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
theorem sum_filter_eq_sum_if (rs : Rows) (f : Point × Int → Bool)
    (g : Point × Int → Int) :
    ((rs.filter f).map g).sum = (rs.map (fun r => if f r then g r else 0)).sum := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
      by_cases h : f r = true <;> simp [h, ih]

theorem sum_map_zero {β : Type} (bs : List β) :
    (bs.map (fun _ => (0 : Int))).sum = 0 := by
  induction bs with
  | nil => rfl
  | cons b bs ih => simp [ih]

theorem sum_map_add {β : Type} (bs : List β) (f g : β → Int) :
    (bs.map (fun b => f b + g b)).sum = (bs.map f).sum + (bs.map g).sum := by
  induction bs with
  | nil => simp
  | cons b bs ih => simp [ih]; omega

theorem sum_swap {α β : Type} (as : List α) (bs : List β) (f : α → β → Int) :
    (as.map (fun a => (bs.map (fun b => f a b)).sum)).sum =
      (bs.map (fun b => (as.map (fun a => f a b)).sum)).sum := by
  induction as with
  | nil => simp [sum_map_zero]
  | cons a as ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih, ← sum_map_add]

theorem sum_filters_swap {α : Type} (ds : List α) (rs : Rows)
    (f : α → Point × Int → Bool) :
    (ds.map (fun d => ((rs.filter (fun r => f d r)).map Prod.snd).sum)).sum =
      (rs.map (fun r => (ds.map (fun d => if f d r then r.2 else 0)).sum)).sum := by
  calc
    (ds.map (fun d => ((rs.filter (fun r => f d r)).map Prod.snd).sum)).sum =
        (ds.map (fun d =>
          (rs.map (fun r => if f d r then r.2 else 0)).sum)).sum := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro d hd
      exact sum_filter_eq_sum_if rs (fun r => f d r) Prod.snd
    _ = _ := sum_swap ds rs (fun d r => if f d r then r.2 else 0)

theorem scan_eq_sum_indicators (s : Shape) (p : Point) (rs : Rows) :
    scan s p rs = (rs.map (fun r => r.2 * (if s.qualifies p r.1 then (1 : Int) else 0))).sum := by
  unfold scan
  rw [sum_filter_eq_sum_if]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  by_cases h : s.qualifies p r.1 = true <;> simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_67f25ce7c0
