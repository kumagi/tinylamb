import TinylambOpt.ResearchGoals.Atlas.RangePlans
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.Common_RangePlans
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.Atlas.RangePlans

def boxIn (q : Box) (v : Point) : Bool :=
  decide (q.x0 ≤ v.x ∧ v.x < q.x1 ∧ q.y0 ≤ v.y ∧ v.y < q.y1)

def cornerMass (r : Point × Int) (x y : Int) : Int :=
  if r.1.x < x && r.1.y < y then r.2 else 0

def inBox (q : Box) (r : Point) : Bool :=
  q.x0 ≤ r.x && r.x < q.x1 && q.y0 ≤ r.y && r.y < q.y1

def okRow (b : Int) (r : Point × Int) : Bool :=
  -b ≤ r.1.x && r.1.x ≤ b && -b ≤ r.1.y && r.1.y ≤ b

def stencilWeight (s : Shape) (b : Int) (p v : Point) : Int :=
  ((s.stencil b p).map (fun q => if boxIn q v then q.coeff else 0)).sum

def coord : List Int := (List.range 5).map (fun i => Int.ofNat i - 2)

def pts : List Point := coord.flatMap (fun x => coord.map (fun y => ⟨x, y⟩))

def probeSets : List (List Point) :=
  [[]] ++ pts.map (fun p => [p]) ++
    (pts.take 10).flatMap (fun p => (pts.take 10).map (fun q => [p, q]))

def rows1 : List (Point × Int) :=
  pts.flatMap (fun p => [(p, -1), (p, 0), (p, 1)])

theorem atPoint_events (q : Box) (w : Int) (r : Point) :
    atPoint (events q w) r = if boxIn q r then w * q.coeff else 0 := by
  unfold events
  by_cases hb : q.x0 < q.x1 && q.y0 < q.y1
  · have hbox : q.x0 < q.x1 ∧ q.y0 < q.y1 := by simpa using hb
    simp [hb, atPoint, prefixMass]
    by_cases hm : q.x0 ≤ r.x ∧ r.x < q.x1 ∧ q.y0 ≤ r.y ∧ r.y < q.y1
    · have hmd : decide (q.x0 ≤ r.x ∧ r.x < q.x1 ∧ q.y0 ≤ r.y ∧ r.y < q.y1) = true := by
        simp [hm]
      simp only [boxIn, hmd, ite_true]
      by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
        by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
        simp [hx0, hx1, hy0, hy1] <;> omega
    · have hmd : decide (q.x0 ≤ r.x ∧ r.x < q.x1 ∧ q.y0 ≤ r.y ∧ r.y < q.y1) = false := by
        simp [hm]
      simp only [boxIn, hmd]
      have hout : r.x < q.x0 ∨ q.x1 ≤ r.x ∨ r.y < q.y0 ∨ q.y1 ≤ r.y := by omega
      rcases hout with hout | hout | hout | hout <;>
        by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
          by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
          simp [hx0, hx1, hy0, hy1] <;> omega
  · have hb' : ¬ (q.x0 < q.x1 ∧ q.y0 < q.y1) := by simpa using hb
    simp [hb, atPoint, prefixMass]
    simp only [boxIn, decide_eq_true_eq]
    omega

theorem cornerMass_box (r : Point × Int) (q : Box)
    (hq : q.x0 < q.x1 ∧ q.y0 < q.y1) :
    cornerMass r q.x1 q.y1 - cornerMass r q.x0 q.y1 -
      cornerMass r q.x1 q.y0 + cornerMass r q.x0 q.y0 =
        (if inBox q r.1 then r.2 else 0) := by
  unfold cornerMass inBox
  by_cases hx1 : r.1.x < q.x1 <;> by_cases hx0 : r.1.x < q.x0 <;>
    by_cases hy1 : r.1.y < q.y1 <;> by_cases hy0 : r.1.y < q.y0 <;>
    by_cases hxl : q.x0 ≤ r.1.x <;> by_cases hyl : q.y0 ≤ r.1.y <;>
    simp [hx1, hx0, hy1, hy0, hxl, hyl] <;> omega

theorem corner_add (a b c d u v w z t : Int)
    (h : u - v - w + z = t) :
    u + a - (v + b) - (w + c) + (z + d) = a - b - c + d + t := by
  omega

theorem corners_box_empty (x0 x1 y0 y1 : Int) (rs : Rows)
    (h : ¬ (x0 < x1 ∧ y0 < y1)) :
    corners (box x0 x1 y0 y1) (prefixMass rs) = 0 := by
  by_cases hx : x0 < x1
  · have hy : ¬ y0 < y1 := by omega
    simp [corners, box, hx, hy]
  · simp [corners, box, hx]

theorem if_one_mul (rs : Rows) (f : Point × Int → Bool) :
    (rs.map (fun r => (if f r then (1 : Int) else 0) * r.2)).sum =
      ((rs.filter f).map Prod.snd).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih =>
      by_cases h : f r = true <;> simp [h, ih] <;> omega

theorem inBox_iff (q : Box) (r : Point) :
    inBox q r = true ↔ q.x0 ≤ r.x ∧ r.x < q.x1 ∧ q.y0 ≤ r.y ∧ r.y < q.y1 := by
  unfold inBox
  simp only [Bool.and_eq_true]
  constructor
  · intro h
    exact ⟨of_decide_eq_true h.1.1.1, of_decide_eq_true h.1.1.2,
      of_decide_eq_true h.1.2, of_decide_eq_true h.2⟩
  · intro h
    exact And.intro (And.intro (And.intro (decide_eq_true h.1) (decide_eq_true h.2.1))
      (decide_eq_true h.2.2.1)) (decide_eq_true h.2.2.2)

theorem mul_sum_if (rs : Rows) (c : Int) (f : Point × Int → Bool) :
    c * (rs.map (fun r => if f r then r.2 else 0)).sum =
      (rs.map (fun r => if f r then c * r.2 else 0)).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih =>
    by_cases h : f r = true <;> simp [h, ih, Int.mul_add]

theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]

theorem prefixMass_cons (r : Point × Int) (rs : Rows) (x y : Int) :
    prefixMass (r :: rs) x y =
      (if r.1.x < x && r.1.y < y then r.2 else 0) + prefixMass rs x y := by
  by_cases h : r.1.x < x && r.1.y < y <;> simp [prefixMass, h]

theorem prefixMass_append (rs ts : Rows) (x y : Int) :
    prefixMass (rs ++ ts) x y = prefixMass rs x y + prefixMass ts x y := by
  induction rs with
  | nil => simp [prefixMass]
  | cons r rs ih =>
    rw [List.cons_append, prefixMass_cons, prefixMass_cons, ih]
    omega

theorem atPoint_append (es₁ es₂ : Rows) (r : Point) :
    atPoint (es₁ ++ es₂) r = atPoint es₁ r + atPoint es₂ r := by
  simp [atPoint, prefixMass_append]

theorem scan_cons (s : Shape) (p : Point) (r : Point × Int) (rs : Rows) :
    scan s p (r :: rs) = (if s.qualifies p r.1 then r.2 else 0) + scan s p rs := by
  by_cases h : s.qualifies p r.1 = true <;> simp [scan, h]

theorem seek_eq_target (rank : Int → Int) (k : Nat) (target : Int)
    (hrank : ∀ x, rank x ≤ (k : Int) ↔ x < target) :
    ∀ fuel lo hi, lo ≤ target → target ≤ hi → (hi - lo).toNat < 2 ^ fuel →
      seek rank k fuel lo hi = target := by
  intro fuel
  induction fuel with
  | zero =>
    intro lo hi hlo hhi hd
    have hzero : (hi - lo).toNat = 0 := by omega
    have heq : hi = lo := by omega
    simp only [seek]
    omega
  | succ fuel ih =>
    intro lo hi hlo hhi hd
    by_cases hstop : hi ≤ lo
    · simp [seek, hstop]
      omega
    · simp only [seek, hstop, if_false]
      let mid := (lo + hi) / 2
      have hd' : hi - lo < (2 : Int) * (2 ^ fuel : Nat) := by
        have hd2 : (hi - lo).toNat < 2 ^ fuel * 2 := by
          simpa [Nat.pow_succ, Nat.mul_comm] using hd
        have hd3 : ((hi - lo).toNat : Int) < ((2 ^ fuel * 2 : Nat) : Int) := by
          exact_mod_cast hd2
        have hnon : 0 ≤ hi - lo := by omega
        rw [Int.toNat_of_nonneg hnon] at hd3
        have htmp : hi - lo < (2 ^ fuel : Nat) * 2 := by
          simpa [Int.natCast_mul] using hd3
        omega
      have hm := Int.mul_ediv_add_emod (lo + hi) 2
      have hr0 := Int.emod_nonneg (lo + hi) (by decide : (2 : Int) ≠ 0)
      have hr2 := Int.emod_lt_of_pos (lo + hi) (by decide : (0 : Int) < 2)
      by_cases hk : (k : Int) < rank mid
      · rw [if_pos hk]
        apply ih lo mid hlo ?_ ?_
        · by_cases hlt : mid < target
          · have hle : rank mid ≤ (k : Int) := (hrank mid).mpr hlt
            omega
          · omega
        · change (mid - lo).toNat < 2 ^ fuel
          dsimp [mid] at *
          omega
      · rw [if_neg hk]
        have hle : rank mid ≤ (k : Int) := by omega
        have hmt : mid < target := (hrank mid).mp hle
        apply ih (mid + 1) hi ?_ hhi ?_
        · omega
        · change (hi - (mid + 1)).toNat < 2 ^ fuel
          dsimp [mid] at *
          omega

theorem stencilWeight_mul (st : List Box) (r : Point × Int) :
    (st.map (fun q => if inBox q r.1 then q.coeff * r.2 else 0)).sum =
      (st.map (fun q => if inBox q r.1 then q.coeff else 0)).sum * r.2 := by
  induction st with
  | nil => simp
  | cons q qs ih =>
      by_cases h : inBox q r.1 = true <;> simp [h, ih, Int.add_mul] <;> omega

theorem stencilWeight_scale (st : List Box) (w : Int) (r : Point) :
    (st.map (fun q => if inBox q r then w * q.coeff else 0)).sum =
      w * ((st.map (fun q => if inBox q r then q.coeff else 0)).sum) := by
  induction st with
  | nil => simp
  | cons q qs ih =>
      by_cases h : inBox q r = true
      · simp only [h, if_true, List.map_cons, List.sum_cons, ih]
        rw [Int.mul_add]
      · simp [h, ih]

theorem sum_filter_eq_sum_if (rs : Rows) (f : Point × Int → Bool) :
    ((rs.filter f).map Prod.snd).sum =
      (rs.map (fun r => if f r then r.2 else 0)).sum := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
    by_cases h : f r = true <;> simp [h, ih]

theorem prefixMass_box (rs : Rows) (x0 x1 y0 y1 : Int) (hx : x0 < x1) (hy : y0 < y1) :
    prefixMass rs x1 y1 - prefixMass rs x0 y1 - prefixMass rs x1 y0 + prefixMass rs x0 y0 =
      ((rs.filter (fun r => boxIn (box x0 x1 y0 y1) r.1)).map Prod.snd).sum := by
  rw [sum_filter_eq_sum_if]
  simp only [boxIn, box, decide_eq_true_eq]
  induction rs with
  | nil => simp [prefixMass]
  | cons r rs ih =>
    rw [prefixMass_cons, prefixMass_cons, prefixMass_cons, prefixMass_cons]
    simp only [List.map_cons, List.sum_cons]
    by_cases hx1 : r.1.x < x1 <;> by_cases hx0 : r.1.x < x0 <;>
      by_cases hy1 : r.1.y < y1 <;> by_cases hy0 : r.1.y < y0 <;>
      by_cases hxloP : x0 ≤ r.1.x <;> by_cases hyloP : y0 ≤ r.1.y <;>
      simp [hx1, hx0, hy1, hy0, hxloP, hyloP, decide_eq_true_eq] <;> first | exact ih | omega
    all_goals trace_state

theorem corners_box_one (x0 x1 y0 y1 : Int) (rs : Rows)
    (hx : x0 < x1) (hy : y0 < y1) :
    corners (box x0 x1 y0 y1) (prefixMass rs) =
      ((rs.filter (fun r => boxIn (box x0 x1 y0 y1) r.1)).map Prod.snd).sum := by
  simp [corners, box, hx, hy, prefixMass_box rs x0 x1 y0 y1 hx hy]

theorem scan_eq_sum_indicators (s : Shape) (p : Point) (rs : Rows) :
    scan s p rs = (rs.map (fun r => r.2 * (if s.qualifies p r.1 then (1 : Int) else 0))).sum := by
  unfold scan
  rw [sum_filter_eq_sum_if]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  by_cases h : s.qualifies p r.1 = true <;> simp [h]

theorem sum_indicator_nonneg (ps : List Point) (f : Point → Bool) :
    0 ≤ (ps.map (fun p => if f p then (1 : Int) else 0)).sum := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      by_cases h : f p = true <;> simp [h, ih] <;> omega

theorem sum_indicator_any_zero (ps : List Point) (f : Point → Bool) :
    ((ps.map (fun p => if f p then (1 : Int) else 0)).sum == 0) = !ps.any f := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons, List.any_cons] at ih ⊢
      by_cases hp : f p = true
      · rw [hp]
        simp only [Bool.true_or, Bool.not_true, ite_true]
        apply Bool.eq_false_of_ne_true
        intro hz
        have heq : 1 + (ps.map (fun p => if f p then (1 : Int) else 0)).sum = 0 :=
          of_decide_eq_true hz
        have hn := sum_indicator_nonneg ps f
        omega
      · have hf : f p = false := Bool.eq_false_of_ne_true hp
        rw [hf]
        simp only [Bool.false_eq_true, ite_false, Bool.false_or, Int.zero_add, ih]

theorem sum_map_add {β : Type} (bs : List β) (f g : β → Int) :
    (bs.map (fun b => f b + g b)).sum = (bs.map f).sum + (bs.map g).sum := by
  induction bs with
  | nil => simp
  | cons b bs ih => simp [ih]; omega

theorem sum_map_left_mul (rs : Rows) (c : Int) :
    (rs.map (fun r => c * r.2)).sum = c * (rs.map Prod.snd).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih => simp [ih, Int.mul_add]

theorem sum_map_mul_left {β : Type} (bs : List β) (f : β → Int) (w : Int) :
    (bs.map (fun b => w * f b)).sum = w * (bs.map f).sum := by
  induction bs with
  | nil => simp
  | cons b bs ih => simp [ih, Int.mul_add]

theorem sum_map_snd_const (rs : Rows) (c : Int) :
    (rs.map (fun r => c * r.2)).sum = c * (rs.map Prod.snd).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih => simp [ih, Int.mul_add]

theorem sum_map_sub {α : Type} (xs : List α) (f g : α → Int) :
    (xs.map (fun x => f x - g x)).sum = (xs.map f).sum - (xs.map g).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih => simp [ih] <;> omega

theorem sum_map_zero {α : Type} (xs : List α) :
    (xs.map (fun _ => (0 : Int))).sum = 0 := by
  induction xs with
  | nil => rfl
  | cons x xs ih => simp [ih]

theorem sum_swap {α β : Type} (as : List α) (bs : List β) (f : α → β → Int) :
    (as.map (fun a => (bs.map (fun b => f a b)).sum)).sum =
      (bs.map (fun b => (as.map (fun a => f a b)).sum)).sum := by
  induction as with
  | nil => simp [sum_map_zero]
  | cons a as ih =>
    simp only [List.map_cons, List.sum_cons]
    rw [ih, ← sum_map_add]

theorem uniform_cases (g : Page) (q : Box) (c : Int) (hvalid : valid g)
    (hg : uniform g q = some c) :
    (c = 0 ∧ ∀ r ∈ g.rows, boxIn q r.1 = false) ∨
      (q.x0 ≤ g.lower.x ∧ g.upper.x < q.x1 ∧
        q.y0 ≤ g.lower.y ∧ g.upper.y < q.y1 ∧ c = q.coeff ∧
        ∀ r ∈ g.rows, boxIn q r.1 = true) := by
  unfold uniform at hg
  by_cases hz : q.x1 ≤ q.x0 || q.y1 ≤ q.y0 || g.upper.x < q.x0 || q.x1 ≤ g.lower.x ||
      g.upper.y < q.y0 || q.y1 ≤ g.lower.y
  · rw [if_pos hz] at hg
    have hc : c = 0 := by simpa [eq_comm] using hg
    refine Or.inl ⟨hc, ?_⟩
    intro r hr
    have hv := hvalid r hr
    have hz' : q.x1 ≤ q.x0 ∨ q.y1 ≤ q.y0 ∨ g.upper.x < q.x0 ∨
        q.x1 ≤ g.lower.x ∨ g.upper.y < q.y0 ∨ q.y1 ≤ g.lower.y := by
      simp only [Bool.or_eq_true, decide_eq_true_eq, or_assoc] at hz
      exact hz
    rcases hz' with hz | hz | hz | hz | hz | hz <;>
      simp [boxIn, decide_eq_true_eq] <;> omega
  · rw [if_neg hz] at hg
    by_cases hf : q.x0 ≤ g.lower.x && g.upper.x < q.x1 &&
        q.y0 ≤ g.lower.y && g.upper.y < q.y1
    · rw [if_pos hf] at hg
      have hc : c = q.coeff := by simpa [eq_comm] using hg
      have hf' : q.x0 ≤ g.lower.x ∧ g.upper.x < q.x1 ∧
          q.y0 ≤ g.lower.y ∧ g.upper.y < q.y1 := by
        simp only [Bool.and_eq_true, decide_eq_true_eq, and_assoc] at hf
        exact hf
      rcases hf' with ⟨hx0, hx1, hy0, hy1⟩
      refine Or.inr ⟨hx0, hx1, hy0, hy1, hc, ?_⟩
      intro r hr
      have hv := hvalid r hr
      simp [boxIn, decide_eq_true_eq]
      omega
    · simp [hf] at hg

theorem natAbs_add_one_iff (a b : Int) :
    a.natAbs + b.natAbs = 1 ↔
      (a = 0 ∧ b = 1) ∨ (a = 0 ∧ b = -1) ∨
        (a = 1 ∧ b = 0) ∨ (a = -1 ∧ b = 0) := by
  constructor
  · intro h
    have ha : a.natAbs = 0 ∨ a.natAbs = 1 := by omega
    have hb : b.natAbs = 0 ∨ b.natAbs = 1 := by omega
    rcases ha with ha | ha <;> rcases hb with hb | hb
    · simp [Int.natAbs_eq_zero.mp ha, Int.natAbs_eq_zero.mp hb] at h
    · have hb' : b = 1 ∨ b = -1 := by simpa using Int.natAbs_eq_iff.mp hb
      rcases hb' with rfl | rfl <;> simp [Int.natAbs_eq_zero.mp ha] <;> omega
    · have ha' : a = 1 ∨ a = -1 := by simpa using Int.natAbs_eq_iff.mp ha
      rcases ha' with rfl | rfl <;> simp [Int.natAbs_eq_zero.mp hb] <;> omega
    · have ha' : a = 1 ∨ a = -1 := by simpa using Int.natAbs_eq_iff.mp ha
      have hb' : b = 1 ∨ b = -1 := by simpa using Int.natAbs_eq_iff.mp hb
      omega
  · rintro (⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩) <;> decide

theorem mapM_eq_some_map {α β : Type} (f : α → Option β) (g : α → β)
    (xs : List α) (h : ∀ a ∈ xs, f a = some (g a)) :
    xs.mapM f = some (xs.map g) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
    rw [List.mapM_cons, h a (by simp), ih (fun b hb => h b (by simp [hb]))]
    rfl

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

theorem all_some_of_mapM_eq_some {α β : Type} (f : α → Option β)
    (xs : List α) (ys : List β) (h : xs.mapM f = some ys) :
    ∀ a ∈ xs, ∃ b, f a = some b := by
  induction xs generalizing ys with
  | nil =>
    intro a ha
    simp at ha
  | cons a xs ih =>
    cases ha : f a with
    | none => simp [List.mapM_cons, ha] at h
    | some b =>
      cases ht : xs.mapM f with
      | none => simp [List.mapM_cons, ha, ht] at h
      | some zs =>
        have htail : xs.mapM f = some zs := ht
        intro a' ha'
        rcases List.mem_cons.mp ha' with rfl | ha'
        · exact ⟨b, ha⟩
        · exact ih zs htail a' ha'

theorem filter_nil_of_forall_not {α : Type} (l : List α) (f : α → Bool)
    (h : ∀ a ∈ l, ¬ f a = true) : l.filter f = [] := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      have ha : ¬ f a = true := h a List.mem_cons_self
      have has : ∀ b ∈ as, ¬ f b = true := fun b hb => h b (List.mem_cons_of_mem a hb)
      simp [ha, ih has]

theorem corners_box_sum (q : Box) (rs : Rows) :
    corners q (prefixMass rs) =
      q.coeff * ((rs.filter (fun r => boxIn q r.1)).map Prod.snd).sum := by
  unfold corners
  by_cases h : (q.x0 < q.x1 && q.y0 < q.y1) = true
  · rw [if_pos h]
    exact congrArg (fun z : Int => q.coeff * z)
      (prefixMass_box rs q.x0 q.x1 q.y0 q.y1
        (by
          have hh : q.x0 < q.x1 ∧ q.y0 < q.y1 := by
            simpa [Bool.and_eq_true, decide_eq_true_eq] using h
          exact hh.1)
        (by
          have hh : q.x0 < q.x1 ∧ q.y0 < q.y1 := by
            simpa [Bool.and_eq_true, decide_eq_true_eq] using h
          exact hh.2))
  · rw [if_neg h]
    have hnot : ¬ (q.x0 < q.x1 ∧ q.y0 < q.y1) := by
      intro hh
      apply h
      simpa using hh
    have hn : (rs.filter (fun r => boxIn q r.1)) = [] := by
      apply filter_nil_of_forall_not
      intro r _
      simp [boxIn, decide_eq_true_eq]
      omega
    simp [hn]

theorem indexed_eq_sum_weight (s : Shape) (b : Int) (p : Point) (rs : Rows) :
    indexed s b p (prefixMass rs) =
      (rs.map (fun r => stencilWeight s b p r.1 * r.2)).sum := by
  unfold indexed
  have h1 : ((s.stencil b p).map (corners · (prefixMass rs))).sum =
      ((s.stencil b p).map
        (fun q => (rs.map (fun r => if boxIn q r.1 then q.coeff * r.2 else 0)).sum)).sum := by
    induction s.stencil b p with
    | nil => rfl
    | cons q qs ih =>
      rw [List.map_cons, List.sum_cons, List.map_cons, List.sum_cons]
      rw [corners_box_sum, sum_filter_eq_sum_if, mul_sum_if, ih]
  rw [h1, sum_swap]
  apply sum_congr
  intro r _
  unfold stencilWeight
  induction s.stencil b p with
  | nil => simp
  | cons q qs ih =>
    by_cases h : boxIn q r.1 = true <;> simp [h, ih, Int.add_mul]

theorem prefixIndex_of_weight (s : Shape) (b : Int) (p : Point) (rs : Rows)
    (h : ∀ r ∈ rs, stencilWeight s b p r.1 = if s.qualifies p r.1 then (1 : Int) else 0) :
    indexed s b p (prefixMass rs) = scan s p rs := by
  rw [indexed_eq_sum_weight]
  have hmap : rs.map (fun r => stencilWeight s b p r.1 * r.2) =
      rs.map (fun r => if s.qualifies p r.1 then r.2 else 0) := by
    apply List.map_congr_left
    intro r hr
    rw [h r hr]
    by_cases hc : s.qualifies p r.1 <;> simp [hc]
  rw [hmap]
  exact (sum_filter_eq_sum_if rs (fun r => s.qualifies p r.1)).symm

theorem beforeScore_eq_count (s : Shape) (b : Int) (p : Point) (rs : Rows) (x : Int)
    (P : Point → Prop)
    (hst : ∀ v, P v → bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0)
    (hP : ∀ r ∈ rs, P r.1) (hb : ∀ r ∈ rs, bounded b r.1) :
    beforeScore s b p rs x =
      (((rs.filter (fun r => s.qualifies p r.1)).filter (fun r => r.2 ≤ x)).length : Int) := by
  unfold beforeScore
  let rs' := (rs.filter (fun r => r.2 ≤ x)).map (fun r => (r.1, (1 : Int)))
  have hi := prefixIndex_of_weight s b p rs' (fun r hr => by
    rcases List.mem_map.mp hr with ⟨r0, hr0, heq0⟩
    subst r
    exact hst r0.1 (hP r0 (List.mem_filter.mp hr0).1)
      (hb r0 (List.mem_filter.mp hr0).1))
  rw [hi]
  have hscan : scan s p rs' =
      (((rs.filter (fun r => s.qualifies p r.1)).filter (fun r => r.2 ≤ x)).length : Int) := by
    unfold scan rs'
    simp [List.filter_map, List.map_map, List.filter_filter, Function.comp_def, sum_map_one, Bool.and_comm]
  exact hscan

theorem rankSeek_of_stencil (s : Shape) (b : Int) (p : Point) (rs : Rows)
    (lo hi : Int) (k : Nat) (P : Point → Prop)
    (hst : ∀ v, P v → bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0)
    (hP : ∀ r ∈ rs, P r.1)
    (hb : ∀ r ∈ rs, bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi)
    (hk : k < ((rs.filter (fun r => s.qualifies p r.1)).map Prod.snd).mergeSort.length) :
    ((rs.filter (fun r => s.qualifies p r.1)).map Prod.snd).mergeSort[k]? = some
      (seek (beforeScore s b p rs) k ((hi - lo).toNat.log2 + 2) lo hi) := by
  let matched := rs.filter (fun r => s.qualifies p r.1)
  let scores := matched.map Prod.snd
  let sorted := scores.mergeSort
  have hsorted : sorted.Pairwise (· ≤ ·) := by
    have h := List.pairwise_mergeSort (le := fun a b : Int => decide (a ≤ b))
      (fun a b c hab hbc => decide_eq_true (Int.le_trans (of_decide_eq_true hab) (of_decide_eq_true hbc)))
      (fun a b => by simp [Bool.or_eq_true, decide_eq_true_eq]; omega) scores
    simpa [sorted] using h
  have hk' : k < sorted.length := by simpa [sorted, scores, matched] using hk
  have hmem : ∀ z ∈ sorted, lo ≤ z ∧ z ≤ hi := by
    intro z hz
    rw [List.mem_mergeSort] at hz
    rcases List.mem_map.mp hz with ⟨r, hr, rfl⟩
    exact ⟨(hb r (List.mem_filter.mp hr).1).2.1,
      (hb r (List.mem_filter.mp hr).1).2.2⟩
  have htarget := hmem sorted[k] (List.getElem_mem hk')
  have hthresh : ∀ x, beforeScore s b p rs x ≤ (k : Int) ↔ x < sorted[k] := by
    intro x
    rw [beforeScore_eq_count s b p rs x P hst hP (fun r hr => (hb r hr).1)]
    have hc : sorted.countP (fun z => z ≤ x) =
        matched.countP (fun r => r.2 ≤ x) := by
      simpa [sorted, scores, List.countP_map, Function.comp_def] using
        (List.mergeSort_perm scores (fun a b => decide (a ≤ b))).countP_eq
          (fun z => decide (z ≤ x))
    rw [← List.countP_eq_length_filter, ← hc]
    exact_mod_cast count_le_index_iff sorted hsorted k hk' x
  have hfuel : (hi - lo).toNat < 2 ^ ((hi - lo).toNat.log2 + 2) := by
    have hbase := lt_two_pow_log2_succ (hi - lo).toNat
    rw [show (hi - lo).toNat.log2 + 2 = ((hi - lo).toNat.log2 + 1) + 1 by omega,
      Nat.pow_succ]
    omega
  rw [List.getElem?_eq_getElem hk']
  apply congrArg some
  exact (seek_eq_target (beforeScore s b p rs) k sorted[k] hthresh
    ((hi - lo).toNat.log2 + 2) lo hi htarget.1 htarget.2 hfuel).symm

theorem scan_eq_sum_weight_of_stencil (s : Shape) (b : Int) (p : Point) (rs : Rows)
    (hst : ∀ v, bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0)
    (hb : ∀ r ∈ rs, bounded b r.1) :
    scan s p rs = (rs.map (fun r => stencilWeight s b p r.1 * r.2)).sum := by
  rw [← prefixIndex_of_weight s b p rs (fun r hr => hst r.1 (hb r hr))]
  exact indexed_eq_sum_weight s b p rs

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

theorem point_beq_eq (a b : Point) :
    (a == b) = decide (a.x = b.x ∧ a.y = b.y) := by
  cases a
  cases b
  rfl

theorem mul_sum_map_snd (rs : Rows) (c : Int) :
    (rs.map (fun r => c * r.2)).sum = c * (rs.map Prod.snd).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih => simp [ih, Int.mul_add]

theorem pageScan_eq_scan (s : Shape) (b : Int) (p : Point) (g : Page)
    (hst : ∀ v, bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0)
    (hb : ∀ r ∈ g.rows, bounded b r.1) (hg : valid g) :
    pageScan s b p g = scan s p g.rows := by
  unfold pageScan
  split
  · rename_i ws hws
    have hs := all_some_of_mapM_eq_some (uniform g) (s.stencil b p) ws hws
    let cq : Box → Int := fun q => ((uniform g q).getD 0)
    have hcq : ∀ q ∈ s.stencil b p, uniform g q = some (cq q) := by
      intro q hq
      rcases hs q hq with ⟨c, hc⟩
      simp [cq, hc]
    have hm : (s.stencil b p).mapM (uniform g) =
        some ((s.stencil b p).map cq) :=
      mapM_eq_some_map (uniform g) cq (s.stencil b p) hcq
    have hws' : ws = (s.stencil b p).map cq := by
      have hsome : some ws = some ((s.stencil b p).map cq) := hws.symm.trans hm
      exact Option.some.inj hsome
    rw [hws']
    have hpoint : ∀ q ∈ s.stencil b p, ∀ r ∈ g.rows,
        (if boxIn q r.1 then q.coeff else 0) = cq q := by
      intro q hq r hr
      rcases uniform_cases g q (cq q) hg (hcq q hq) with h | h
      · rcases h with ⟨hc, hall⟩
        simp [hc, hall r hr]
      · rcases h with ⟨_, _, _, _, hc, hall⟩
        simp [hc, hall r hr]
    have hscan : scan s p g.rows =
        ((s.stencil b p).map cq).sum * (g.rows.map Prod.snd).sum := by
      rw [scan_eq_sum_weight_of_stencil s b p g.rows hst hb]
      have hmap : g.rows.map (fun r => stencilWeight s b p r.1 * r.2) =
          g.rows.map (fun r => ((s.stencil b p).map cq).sum * r.2) := by
        apply List.map_congr_left
        intro r hr
        congr 1
        unfold stencilWeight
        apply sum_congr
        intro q hq
        exact hpoint q hq r hr
      rw [hmap]
      exact sum_map_snd_const g.rows ((s.stencil b p).map cq).sum
    rw [hscan]
  · rfl

theorem neighbor_ne (p : Point) :
    (⟨p.x - 1, p.y⟩ : Point) ≠ ⟨p.x + 1, p.y⟩ ∧
    (⟨p.x - 1, p.y⟩ : Point) ≠ ⟨p.x, p.y - 1⟩ ∧
    (⟨p.x - 1, p.y⟩ : Point) ≠ ⟨p.x, p.y + 1⟩ ∧
    (⟨p.x + 1, p.y⟩ : Point) ≠ ⟨p.x, p.y - 1⟩ ∧
    (⟨p.x + 1, p.y⟩ : Point) ≠ ⟨p.x, p.y + 1⟩ ∧
    (⟨p.x, p.y - 1⟩ : Point) ≠ ⟨p.x, p.y + 1⟩ := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> intro h <;>
    simp only [Point.mk.injEq] at h <;> omega

theorem sum_filter_map_cons (r : Point × Int) (rs : Rows)
    (f : Point × Int → Bool) (g : Point × Int → Int) :
    (((r :: rs).filter f).map g).sum =
      (if f r then g r else 0) + ((rs.filter f).map g).sum := by
  by_cases h : f r = true <;> simp [h]

theorem compile_cons (s : Shape) (b : Int) (p : Point) (w : Int)
    (ps : Rows) :
    compile s b ((p, w) :: ps) =
      (s.stencil b p).flatMap (events · w) ++ compile s b ps := by
  simp [compile]

theorem natAbs_eq_one_iff (d : Int) : d.natAbs = 1 ↔ d = 1 ∨ d = -1 := by
  rw [Int.natAbs_eq_iff]
  constructor <;> intro h <;> omega

theorem natAbs_eq_zero_iff (d : Int) : d.natAbs = 0 ↔ d = 0 := by
  rw [Int.natAbs_eq_iff]
  omega

theorem stencilWeight_scale_list (ss : List Box) (v : Point) (w : Int) :
    (ss.map (fun q => if inBox q v then w * q.coeff else 0)).sum =
      w * (ss.map (fun q => if inBox q v then q.coeff else 0)).sum := by
  induction ss with
  | nil => simp
  | cons q qs ih =>
      by_cases h : inBox q v = true
      · simp only [List.map_cons, List.sum_cons, h, if_true, ih, Int.mul_add]
        try ac_rfl
      · simp [h, ih]

theorem sum_map_mul_const (rs : Rows) (w : Int) :
    (rs.map (fun r => w * r.2)).sum = w * (rs.map Prod.snd).sum := by
  exact sum_map_mul_left rs Prod.snd w

end TinylambOpt.ResearchProofs.Atlas.Common_RangePlans
