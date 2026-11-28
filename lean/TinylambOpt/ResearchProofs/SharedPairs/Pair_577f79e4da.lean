import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_577f79e4da
open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.IntervalDeletes

namespace V1
def pieceRange (p : Nat × Nat) : List Nat :=
  (List.range (p.2 - p.1)).map (fun x => p.1 + x)

theorem span_depth_contrib (a b i : Nat) :
    ((if a < b && a ≤ i then 1 else 0 : Nat) : Int) -
      ((if a < b && b ≤ i then 1 else 0 : Nat) : Int) =
        ((if hit (a, b) i then 1 else 0 : Nat) : Int) := by
  by_cases hab : a < b <;> by_cases hai : a ≤ i <;> by_cases hbi : b ≤ i <;>
    by_cases hib : i < b <;> simp [hit, hab, hai, hbi, hib] <;> omega

theorem decide_pos_int (n : Nat) : decide (0 < (n : Int)) = decide (0 < n) := by
  by_cases h : 0 < n <;> simp [h] <;> omega

theorem filter_and_not_count (xs : List Nat) (p q : Nat → Bool) :
    (xs.filter (fun x => p x && !q x)).length + (xs.filter p).countP q =
      (xs.filter p).length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      cases hp : p x <;> cases hq : q x <;> simp [hp, hq, ih] <;> omega

theorem blocked_append (a b : List Span) (i : Nat) :
    blocked (a ++ b) i = (blocked a i || blocked b i) := by
  simp [blocked]

theorem bool_eq_of_iff {u v : Bool} (h : (u = true) ↔ (v = true)) : u = v := by
  cases u <;> cases v <;> simp_all

theorem hit_rebase (base i a b : Nat) :
    hit (a - base, b - base) i = hit (a, b) (base + i) := by
  apply bool_eq_of_iff
  simp [hit]
  constructor <;> intro h <;> rcases h with ⟨h1, h2⟩ <;> constructor
  · by_cases ha : a ≤ base <;> omega
  · by_cases hb : b ≤ base <;> omega
  · by_cases ha : a ≤ base <;> omega
  · by_cases hb : b ≤ base <;> omega

theorem blocked_rebase (base i : Nat) (rs : List Span) :
    blocked (rs.map (fun p : Span => (p.1 - base, p.2 - base))) i = blocked rs (base + i) := by
  induction rs with
  | nil => simp [blocked]
  | cons r rs ih =>
      rcases r with ⟨a, b⟩
      simp only [blocked, List.map_cons, List.any_cons]
      rw [hit_rebase base i a b]
      have ih' : (List.map (fun p : Span => (p.1 - base, p.2 - base)) rs).any
          (fun x => hit x i) = rs.any (fun x => hit x (base + i)) := by
        simpa [blocked] using ih
      rw [ih']

theorem knots_mem_zero (n rs) : 0 ∈ knots n rs := by
  unfold knots
  simp

theorem knots_mem_n (n rs) : n ∈ knots n rs := by
  unfold knots
  simp

theorem knots_le_n (n rs) : ∀ x ∈ knots n rs, x ≤ n := by
  intro x hx
  unfold knots at hx
  rw [List.mem_eraseDups, List.mem_mergeSort] at hx
  simp only [List.mem_cons] at hx
  rcases hx with hx0 | hxn | hxflat
  · subst x
    omega
  · subst x
    exact Nat.le_refl n
  · rcases List.mem_flatMap.mp hxflat with ⟨p, hp, hxmem⟩
    rcases p with ⟨a, b⟩
    simp only [List.mem_cons, List.mem_nil_iff, or_false] at hxmem
    rcases hxmem with hxeq | hxeq
    · subst x
      exact Nat.min_le_right a n
    · subst x
      exact Nat.min_le_right b n

theorem endpoint_in_knots (n rs) (r : Span) (hr : r ∈ rs) :
    min r.1 n ∈ knots n rs ∧ min r.2 n ∈ knots n rs := by
  rcases r with ⟨a, b⟩
  unfold knots
  constructor
  · rw [List.mem_eraseDups, List.mem_mergeSort]
    simp only [List.mem_cons]
    right; right
    exact List.mem_flatMap.mpr ⟨(a, b), hr, by simp⟩
  · rw [List.mem_eraseDups, List.mem_mergeSort]
    simp only [List.mem_cons]
    right; right
    exact List.mem_flatMap.mpr ⟨(a, b), hr, by simp⟩

theorem piece_knots (n rs a b) (hp : (a, b) ∈ pieces n rs) :
    a ∈ knots n rs ∧ b ∈ knots n rs := by
  unfold pieces at hp
  rcases List.of_mem_zip hp with ⟨ha, hb⟩
  exact ⟨ha, List.mem_of_mem_drop hb⟩

theorem piece_right_le_n (n rs a b) (hp : (a, b) ∈ pieces n rs) : b ≤ n :=
  knots_le_n n rs b (piece_knots n rs a b hp).2

theorem head_le_mem {ks : List Nat} (hpair : ks.Pairwise (· < ·)) {x : Nat}
    (hx : x ∈ ks) : ks.head?.getD 0 ≤ x := by
  cases ks with
  | nil => simp at hx
  | cons y ys =>
      simp only [List.head?_cons, Option.getD_some]
      rcases List.mem_cons.mp hx with hxy | hxys
      · subst x
        omega
      · have hrel := List.rel_of_pairwise_cons hpair hxys
        omega

theorem mem_le_last {ks : List Nat} (hpair : ks.Pairwise (· < ·)) {x : Nat}
    (hx : x ∈ ks) : x ≤ ks.getLast?.getD 0 := by
  cases ks with
  | nil => simp at hx
  | cons y ys =>
      cases ys with
      | nil =>
          simp at hx
          subst x
          simp
      | cons z zs =>
          have hyz : y < z := (List.pairwise_cons.mp hpair).1 z (by simp)
          have htail : (z :: zs).Pairwise (· < ·) := (List.pairwise_cons.mp hpair).2
          rcases List.mem_cons.mp hx with hxy | hxys
          · subst x
            have hzl := mem_le_last htail (by simp : z ∈ z :: zs)
            have hy_le : y ≤ (z :: zs).getLast?.getD 0 := by omega
            simpa [List.getLast?_cons_cons] using hy_le
          · have hxl := mem_le_last htail hxys
            simpa [List.getLast?_cons_cons] using hxl

theorem last_eq_of_mem_le (ks : List Nat) (n : Nat)
    (hpair : ks.Pairwise (· < ·)) (hn : n ∈ ks) (hle : ∀ x ∈ ks, x ≤ n) :
    ks.getLast?.getD 0 = n := by
  revert hpair hn hle
  induction ks with
  | nil =>
      intro hpair hn hle
      simp at hn
  | cons y ys ih =>
      intro hpair hn hle
      cases ys with
      | nil =>
          simp at hn
          subst n
          simp
      | cons z zs =>
          have hyz : y < z := (List.pairwise_cons.mp hpair).1 z (by simp)
          have htail : (z :: zs).Pairwise (· < ·) := (List.pairwise_cons.mp hpair).2
          have hn_tail : n ∈ z :: zs := by
            rcases List.mem_cons.mp hn with hyn | hnt
            · subst n
              have hzle := hle z (by simp)
              omega
            · exact hnt
          have hle_tail : ∀ x ∈ z :: zs, x ≤ n := by
            intro x hx
            exact hle x (by simp [hx])
          have ih' : (z :: zs).getLast?.getD 0 = n := ih htail hn_tail hle_tail
          simpa [List.getLast?_cons_cons] using ih'

theorem mem_pieceRange_bounds {a b i : Nat} (hi : i ∈ pieceRange (a, b)) :
    a ≤ i ∧ i < b := by
  unfold pieceRange at hi
  rw [List.mem_map] at hi
  rcases hi with ⟨j, hj, rfl⟩
  rw [List.mem_range] at hj
  constructor <;> omega

theorem countP_bool_eq_of_forall {α : Type} (f g : α → Bool) (l : List α)
    (h : ∀ x ∈ l, f x = g x) : l.countP f = l.countP g := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.countP_cons]
      rw [h x (by simp)]
      exact congrArg (fun z => z + (if g x then 1 else 0))
        (ih (by intro y hy; exact h y (by simp [hy])))

theorem range_split (a b last : Nat) (hab : a ≤ b) (hbl : b ≤ last) :
    pieceRange (a, b) ++ (List.range (last - b)).map (fun x => b + x) =
      (List.range (last - a)).map (fun x => a + x) := by
  unfold pieceRange
  have hdecomp : last - a = (b - a) + (last - b) := by omega
  rw [hdecomp, List.range_add, List.map_append]
  congr 1
  rw [List.map_map]
  apply List.map_congr_left
  intro x hx
  simp only [Function.comp_apply]
  omega

theorem partition_list (ks : List Nat) (h : ks.Pairwise (· < ·)) :
    (ks.zip (ks.drop 1)).flatMap pieceRange =
      (List.range (ks.getLast?.getD 0 - ks.head?.getD 0)).map (fun x => ks.head?.getD 0 + x) := by
  induction ks with
  | nil => simp
  | cons a ks ih =>
      cases ks with
      | nil => simp
      | cons b bs =>
          have hab : a < b := (List.pairwise_cons.mp h).1 b (by simp)
          have htail : (b :: bs).Pairwise (· < ·) := (List.pairwise_cons.mp h).2
          have ih' := ih htail
          simp only [List.drop_succ_cons, List.drop_zero] at ih'
          simp only [List.drop_succ_cons, List.drop_zero, List.zip_cons_cons, List.flatMap_cons]
          rw [ih']
          have hlast : (a :: b :: bs).getLast?.getD 0 = (b :: bs).getLast?.getD 0 := by simp
          have hlast' : (b :: bs).getLast?.getD 0 = (b :: bs).getLast?.getD 0 := rfl
          rw [hlast]
          have hlead : (a :: b :: bs).head?.getD 0 = a := by simp
          have hlead_tail : (b :: bs).head?.getD 0 = b := by simp
          rw [hlead, hlead_tail]
          exact range_split a b ((b :: bs).getLast?.getD 0) (Nat.le_of_lt hab)
            (mem_le_last htail (by simp : b ∈ b :: bs))

theorem filter_flatMap_pieces (ps : List (Nat × Nat)) (f : Nat → Bool)
    (hconst : ∀ p ∈ ps, ∀ i ∈ pieceRange p, f i = f p.1) :
    (ps.flatMap pieceRange).filter f = (ps.filter (fun p => f p.1)).flatMap pieceRange := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      have hp := hconst p (by simp)
      have htail : ∀ q ∈ ps, ∀ i ∈ pieceRange q, f i = f q.1 := by
        intro q hq i hi
        exact hconst q (by simp [hq]) i hi
      simp only [List.flatMap_cons]
      rw [List.filter_append]
      by_cases hpv : f p.1
      · simp [hpv]
        have hf_all : (pieceRange p).filter f = pieceRange p := by
          apply List.filter_eq_self.mpr
          intro i hi
          rw [hp i hi]
          exact hpv
        rw [hf_all, ih htail]
      · simp [hpv]
        have hf_nil : (pieceRange p).filter f = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro i hi
          rw [hp i hi]
          exact hpv
        rw [hf_nil, ih htail]
        simp

theorem two_dvd_mul_consec (n : Nat) : 2 ∣ n * (n + 1) := by
  by_cases h : n % 2 = 0
  · apply Nat.dvd_of_mod_eq_zero
    rw [Nat.mul_mod, h]
    simp
  · have h1 : n % 2 = 1 := by omega
    have hdiv : 2 ∣ n + 1 := by
      apply Nat.dvd_of_mod_eq_zero
      rw [Nat.add_mod, h1]
    rcases hdiv with ⟨k, hk⟩
    refine ⟨n * k, ?_⟩
    rw [hk]
    simp [Nat.mul_assoc, Nat.mul_comm]

theorem length_flatMap_pieceRange (ps : List (Nat × Nat)) :
    (ps.flatMap pieceRange).length = (ps.map (fun p => p.2 - p.1)).sum := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp [pieceRange, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_577f79e4da
