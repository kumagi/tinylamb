import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1421d880ff
open TinylambOpt.ResearchGoals.Compression.Wire
open List

namespace V1
theorem any_eq_false_of {α : Type} (rs : List α) (f : α → Bool)
    (h : ∀ p ∈ rs, f p = false) : rs.any f = false := by
  induction rs with
  | nil => rfl
  | cons p t ih =>
      rw [List.any_cons, ih (fun q hq => h q (List.mem_cons_of_mem p hq)),
        h p (by simp)]
      simp

theorem filter_eq_nil_of {α : Type} [Inhabited α] (ys : List α) (p : α → Bool)
    (h : ∀ y ∈ ys, p y = false) : ys.filter p = [] := by
  induction ys with
  | nil => rfl
  | cons a t ih =>
      simp only [List.filter_cons, h a (by simp)]
      exact ih (fun y hy => h y (by simp [hy]))

theorem map_congr_of {α : Type} {β : Type} (rs : List α) (f g : α → β)
    (h : ∀ r ∈ rs, f r = g r) : rs.map f = rs.map g := by
  induction rs with
  | nil => rfl
  | cons a t ih => rw [List.map_cons, List.map_cons, h a (by simp), ih (fun r hr => h r (by simp [hr]))]

theorem take_add_split (ys : List Nat) :
    ∀ i j, ys.take (i + j) = ys.take i ++ (ys.drop i).take j := by
  induction ys with
  | nil => intro i j; cases i <;> cases j <;> simp
  | cons a t ih =>
      intro i j
      cases i with
      | zero => rw [Nat.zero_add, take_zero, nil_append, drop_zero]
      | succ i =>
          rw [Nat.succ_add, List.take_succ_cons, List.take_succ_cons,
            List.drop_succ_cons, ih]
          rfl

theorem drop_take_eq (ys : List Nat) (i j : Nat) :
    (ys.take (i + j)).drop i = (ys.drop i).take j := by
  rw [← List.take_drop]

theorem take_sum_add (ys : List Nat) (i j : Nat) (hij : i ≤ j) :
    (ys.take j).sum = (ys.take i).sum + ((ys.take j).drop i).sum := by
  have h : ys.take j = ys.take (i + (j - i)) := by rw [Nat.add_sub_of_le hij]
  rw [h, drop_take_eq, take_add_split, List.sum_append]

theorem length_flatMap_sum {α : Type} {β : Type} [Inhabited β]
    (f : α → List β) (xs : List α) :
    (xs.flatMap f).length = (xs.map (fun x => (f x).length)).sum := by
  induction xs with
  | nil => rfl
  | cons a t ih =>
      rw [List.flatMap_cons, List.length_append, List.map_cons, List.sum_cons, ih]

theorem map_sum_add (l : List Nat) (f g : Nat → Nat) :
    (l.map (fun x => f x + g x)).sum = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.map_cons, List.sum_cons, ih, List.map_cons, List.map_cons,
        List.sum_cons, List.sum_cons]
      omega

theorem sum_map_zero (l : List Nat) : (l.map (fun _ => 0)).sum = 0 := by
  induction l with
  | nil => rfl
  | cons a t ih => rw [List.map_cons, List.sum_cons, ih]

theorem nodup_eraseDups_aux : ∀ (n : Nat) (ds : List Nat), ds.length ≤ n →
    List.Nodup (ds.eraseDups) := by
  intro n
  induction n with
  | zero =>
      intro ds hlen
      cases ds with
      | nil => exact List.Pairwise.nil
      | cons z t => exact absurd hlen (by simp [List.length_cons])
  | succ m ih =>
      intro ds hlen
      cases ds with
      | nil => exact List.Pairwise.nil
      | cons z t =>
          rw [List.eraseDups_cons]
          refine List.Pairwise.cons ?_ (ih _ ?_)
          · intro x hx heq
            obtain ⟨hxt, hxz⟩ := List.mem_filter.mp (List.mem_eraseDups.mp hx)
            exact absurd (by simpa [heq] using hxz) (by simpa using hxz)
          · have hl1 : t.length ≤ m := by simpa using hlen
            exact Nat.le_trans (List.length_filter_le (fun b => !b == z) t) hl1

theorem first_sum (h : Nat → Nat) :
    ∀ (d : List Nat), List.Nodup d → ∀ a, a ∈ d →
      (d.map (fun x => if a == x then h x else 0)).sum = h a := by
  intro d
  induction d with
  | nil => intro _ a ha; exact absurd ha (by simp)
  | cons z t ih =>
      intro hd a ha
      obtain ⟨hne, ht⟩ := List.pairwise_cons.mp hd
      obtain hz | ht' := List.mem_cons.mp ha
      · subst hz
        rw [List.map_cons, List.sum_cons, if_pos (by simp)]
        have hzero : t.map (fun x => if a == x then h x else 0)
            = t.map (fun _ => 0) :=
          map_congr_of t _ _ (fun x hx => if_neg (fun hc =>
            absurd (by simpa using hc) (hne x hx)))
        rw [hzero, sum_map_zero]
        omega
      · rw [List.map_cons, List.sum_cons,
          if_neg (fun hc => absurd (Ne.symm (hne a ht')) (by simpa using hc))]
        rw [ih ht a ht']
        simp

theorem flatMap_congr_of {α β : Type} (f g : α → List β) (xs : List α)
    (h : ∀ x ∈ xs, f x = g x) : xs.flatMap f = xs.flatMap g := by
  induction xs with
  | nil => rfl
  | cons a t ih => rw [List.flatMap_cons, List.flatMap_cons, h a (by simp), ih (fun x hx => h x (by simp [hx]))]

theorem flatMap_singleton_app {α β : Type} [Inhabited β] (f : α → List β) (a : α) :
    [a].flatMap f = f a := by
  rw [List.flatMap_cons, List.flatMap_nil, List.append_nil]

theorem contains_eraseDups (ds : List Nat) (i : Nat) :
    ds.eraseDups.contains i = ds.contains i := by
  simp [List.mem_eraseDups]

theorem countP_bool_split {α : Type} [Inhabited α] (l : List α) (p q : α → Bool) :
    l.countP p = l.countP (fun x => p x && q x) + l.countP (fun x => p x && !q x) := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.countP_cons, List.countP_cons, List.countP_cons, ih]
      by_cases ha : p a <;> by_cases hqa : q a <;> simp_all <;> omega

theorem countP_or_excl {α : Type} [Inhabited α] (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, (p x && q x) = false) :
    l.countP (fun x => p x || q x) = l.countP p + l.countP q := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.countP_cons, List.countP_cons, List.countP_cons,
        ih (fun x hx => h x (by simp [hx]))]
      have := h a (by simp)
      by_cases ha : p a <;> by_cases hqa : q a <;> simp_all <;> omega

theorem countP_range_beq (n z : Nat) (G : Nat → Bool) :
    (List.range n).countP (fun i => (z == i) && G i)
      = if z < n then (if G z then 1 else 0) else 0 := by
  induction n with
  | zero => simp
  | succ m ih =>
      rw [List.range_succ, List.countP_append, ih, List.countP_cons, List.countP_nil]
      by_cases hzm : z == m
      · obtain rfl : z = m := by simpa using hzm
        simp
      · have hne : ¬ z = m := fun e => hzm (by simpa using e)
        by_cases hz : z < m
        · have hs : z < m + 1 := Nat.lt.step hz
          by_cases hg : G z <;> simp [hz, hs, hg, hzm]
        · have hzn : ¬ z < m + 1 := by
            intro hlt
            have hle : z ≤ m := Nat.le_of_lt_succ hlt
            omega
          simp [hz, hzn, hzm]

theorem countP_add {α : Type} [Inhabited α] (l : List α) (p q r : α → Bool)
    (h : ∀ y ∈ l, (p y).toNat + (q y).toNat = (r y).toNat) :
    l.countP p + l.countP q = l.countP r := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      have ha := h a (by simp)
      have hsum := ih (fun y hy => h y (by simp [hy]))
      rw [List.countP_cons, List.countP_cons, List.countP_cons]
      have hb : ∀ b : Bool, (if b = true then 1 else 0 : Nat) = b.toNat := by
        intro b; cases b <;> rfl
      rw [hb (p a), hb (q a), hb (r a)]
      omega

theorem countP_eq_sum {α : Type} [Inhabited α] (l : List α) (p : α → Bool) :
    l.countP p = (l.map (fun x => if p x then 1 else 0)).sum := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.countP_cons, List.map_cons, List.sum_cons, ih]
      cases h : p a <;> simp [h] <;> omega

theorem pw_one (a b : Nat) :
    Pairwise (fun p q : Nat × Nat => p.2 ≤ q.1) [(a, b)] :=
  List.Pairwise.cons (fun _ h => by cases h) List.Pairwise.nil

theorem pw_two (a b c d : Nat) (h : b ≤ c) :
    Pairwise (fun p q : Nat × Nat => p.2 ≤ q.1) [(a, b), (c, d)] :=
  List.Pairwise.cons (fun p' hp => by
    simp at hp
    subst hp
    exact h)
    (pw_one c d)

theorem div_bounds {y w q : Nat} (hw : 0 < w) (h : y / w = q) :
    w * q ≤ y ∧ y < w * q + w := by
  have hh := (Nat.div_eq_iff hw).mp h
  rw [Nat.mul_comm q w] at hh
  exact ⟨hh.1, by omega⟩

theorem div_eqI {y w q : Nat} (h1 : w * q ≤ y) (h2 : y < w * q + w) :
    y / w = q := by
  rw [Nat.mul_comm w q] at h1 h2
  refine Nat.div_eq_of_lt_le h1 ?_
  rw [Nat.add_mul, Nat.one_mul]
  exact h2

theorem decide_congr {p q : Prop} [dp : Decidable p] [dq : Decidable q] (h : p ↔ q) :
    (decide p : Bool) = decide q := by
  cases dp with
  | isTrue hp =>
      cases dq with
      | isTrue _ => rfl
      | isFalse hnq => exact absurd (h.mp hp) hnq
  | isFalse hnp =>
      cases dq with
      | isTrue hq => exact absurd (h.mpr hq) hnp
      | isFalse _ => rfl

theorem decide_and (p q : Prop) [Decidable p] [Decidable q] :
    decide (p ∧ q) = (decide p && decide q) := by
  cases (inferInstance : Decidable p) <;> cases (inferInstance : Decidable q) <;> rfl

theorem decide_or (p q : Prop) [Decidable p] [Decidable q] :
    decide (p ∨ q) = (decide p || decide q) := by
  cases (inferInstance : Decidable p) <;> cases (inferInstance : Decidable q) <;> rfl

theorem beq_decide (a b : Nat) : (a == b) = decide (a = b) := rfl

theorem any_pointwise {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, p x = q x) : l.any p = l.any q := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.any_cons, List.any_cons, h a (by simp),
        ih (fun x hx => h x (by simp [hx]))]

theorem any_mem_true {α : Type} (l : List α) (f : α → Bool) (a : α)
    (hf : f a = true) (ha : a ∈ l) : l.any f = true := by
  rw [List.any_eq_true]
  exact ⟨a, ha, hf⟩

theorem sum_map_const_zero (l : List Nat) : (l.map (fun _ => (0 : Nat))).sum = 0 := by
  induction l with
  | nil => rfl
  | cons a t ih => rw [List.map_cons, List.sum_cons, ih, Nat.zero_add]

theorem sum_map_add (l : List Nat) (f g : Nat → Nat) :
    (l.map (fun k => f k + g k)).sum = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.map_cons, List.sum_cons, ih]
      simp only [List.map_cons, List.sum_cons]
      omega

theorem sum_range_eq_pick (K m : Nat) (hm : m < K) (G : Nat → Nat) :
    ((List.range K).map (fun k => if m = k then G k else 0)).sum = G m := by
  induction K with
  | zero => exact absurd hm (Nat.not_lt_zero m)
  | succ K ih =>
      rcases Nat.lt_or_eq_of_le (Nat.le_of_lt_succ hm) with h | h
      · rw [List.range_succ, List.map_append, List.sum_append, ih h]
        rw [show (List.map (fun k => if m = k then G k else 0) [K]).sum = 0 from by
          rw [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero,
            if_neg (by omega : ¬(m = K))]]
        omega
      · rw [h]
        have hz : (List.range K).map (fun k => if K = k then G k else 0) =
            (List.range K).map (fun _ => 0) := by
          refine map_congr_of (List.range K) _ _ (fun r hr =>
            if_neg (Nat.ne_of_gt (List.mem_range.mp hr)))
        rw [List.range_succ, List.map_append, hz, List.sum_append, sum_map_const_zero,
          List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero, Nat.zero_add,
          if_pos rfl]

theorem countP_range_eq (q T : Nat) (hq : q < T) :
    ((List.range T).countP (fun t => decide (q = t))) = 1 := by
  rw [countP_eq_sum]
  have h1 : (List.range T).map (fun t => if decide (q = t) = true then 1 else 0)
      = (List.range T).map (fun t => if q = t then 1 else 0) := by
    refine map_congr_of (List.range T) _ _ (fun t _ => ?_)
    by_cases h : q = t <;> simp [h]
  rw [h1, sum_range_eq_pick T q hq (fun _ => 1)]

theorem sum_swap (f : Nat → Nat → Nat) (a b : List Nat) :
    (a.map (fun x => (b.map (f x)).sum)).sum =
      (b.map (fun y => (a.map (fun x => f x y)).sum)).sum := by
  induction a with
  | nil =>
      simp only [List.map_nil, List.sum_nil]
      rw [sum_map_const_zero]
  | cons x t ih =>
      rw [List.map_cons, List.sum_cons, ih]
      simp only [List.map_cons, List.sum_cons]
      rw [← sum_map_add]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1421d880ff
