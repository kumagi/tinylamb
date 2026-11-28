import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

namespace V1
theorem nodup_filterMap_eraseDups :
    ∀ (l : List Nat) (f : Nat → Option Nat), (l.filterMap f).eraseDups.Nodup := by
  intro l
  induction l with
  | nil => intro f; simp [List.filterMap]
  | cons z t ih =>
      intro f
      simp only [List.filterMap_cons]
      split
      · exact ih f
      · rename_i b _
        rw [List.eraseDups_cons]
        refine (List.nodup_cons).mpr ⟨?_, ?_⟩
        · intro hx
          rw [List.mem_eraseDups, List.mem_filter] at hx
          obtain ⟨hp, _⟩ := hx
          have hb : (b == b) = true := by simp
          simp_all
        · have hstep : (t.filterMap f).filter (fun c => !(c == b)) =
              t.filterMap (fun y => (f y).filter fun c => !(c == b)) := List.filter_filterMap
          have := ih (fun y => (f y).filter fun c => !(c == b))
          simpa [hstep] using this

theorem nodup_eraseDups2 : ∀ (l : List Nat), l.eraseDups.Nodup := by
  intro l
  have key : l.filterMap some = l := by
    induction l with
    | nil => rfl
    | cons z t ih => simp [List.filterMap_cons, ih]
  have := nodup_filterMap_eraseDups l some
  rwa [key] at this

theorem sum_le' {f g : Nat → Nat} : ∀ (l : List Nat),
    (∀ y ∈ l, f y ≤ g y) → (l.map f).sum ≤ (l.map g).sum := by
  intro l
  induction l with
  | nil => intro _; simp
  | cons z t ih =>
      intro h
      have h1 := h z (List.mem_cons.mpr (Or.inl rfl))
      have h2 := ih (fun y hy => h y (List.mem_cons.mpr (Or.inr hy)))
      simp only [List.map_cons, List.sum_cons]
      omega

theorem sum_map_add_g {α : Type} {f g : α → Nat} : ∀ (l : List α),
    ((l.map fun y => f y + g y)).sum = (l.map f).sum + (l.map g).sum := by
  intro l
  induction l with
  | nil => simp
  | cons z t ih =>
      simp only [List.map_cons, List.sum_cons, ih]
      omega

theorem nodup_count_le_one : ∀ (l : List Nat), l.Nodup → ∀ x, l.count x ≤ 1 := by
  intro l
  induction l with
  | nil => intro _ x; simp
  | cons z t ih =>
      intro hn x
      obtain ⟨hz, htn⟩ := (List.nodup_cons).mp hn
      rw [List.count_cons]
      rcases Decidable.em (x = z) with hx | hx
      · subst hx
        rw [List.count_eq_zero_of_not_mem hz]
        simp
      · have hz' : ¬ (z = x) := fun h => hx h.symm
        have hle := ih htn x
        simp [hx, hz'] at *
        omega

theorem sum_ite_filter {α : Type} : ∀ (l : List α) (p : α → Bool),
    (l.map fun x => if p x then 1 else 0).sum = (l.filter p).length := by
  intro l
  induction l with
  | nil => intro p; simp
  | cons z t ih =>
      intro p
      cases hz : p z with
      | true =>
          simp [List.map_cons, List.sum_cons, List.filter_cons, ih, hz]
          omega
      | false => simp [List.map_cons, List.sum_cons, List.filter_cons, ih, hz]

theorem sum_map_add' {f g : Nat → Nat} : ∀ (l : List Nat),
    ((l.map fun y => f y + g y)).sum = (l.map f).sum + (l.map g).sum := by
  intro l
  induction l with
  | nil => simp
  | cons z t ih =>
      simp only [List.map_cons, List.sum_cons, ih]
      omega

theorem sum_congr2 {f g : Nat → Nat} : ∀ (l : List Nat),
    (∀ y ∈ l, f y = g y) → (l.map f).sum = (l.map g).sum := by
  intro l
  induction l with
  | nil => intro h; rfl
  | cons z t ih =>
      intro h
      simp [List.map_cons, List.sum_cons,
        ih (fun y hy => h y ((List.mem_cons).mpr (Or.inr hy))),
        h z ((List.mem_cons).mpr (Or.inl rfl))]

theorem sum_one_eq_length : ∀ (l : List Nat), (l.map fun _ => 1).sum = l.length := by
  intro l
  induction l with
  | nil => simp
  | cons z t ih =>
      simp [List.map_cons, List.sum_cons, List.length_cons, ih]
      omega

theorem sum_ite_count : ∀ (d : List Nat) (a : Nat),
    (d.map fun y => if a == y then 1 else 0).sum = d.count a := by
  intro d
  induction d with
  | nil => intro a; simp
  | cons z t ih =>
      intro a
      rw [List.map_cons, List.sum_cons, ih, List.count_cons]
      rcases Decidable.em (a = z) with haz | haz
      · subst haz
        simp
        omega
      · have h1 : ¬ (a = z) := haz
        have h2 : ¬ (z = a) := fun h => h1 h.symm
        simp [h1, h2]

theorem sum_ite_mul {g : Nat → Nat} : ∀ (d : List Nat) (a : Nat), d.Nodup →
    (d.map fun y => (if a == y then 1 else 0) * g y).sum = if a ∈ d then g a else 0 := by
  intro d
  induction d with
  | nil => intro a _; simp
  | cons z t ih =>
      intro a hn
      obtain ⟨hz, htn⟩ := (List.nodup_cons).mp hn
      rw [List.map_cons, List.sum_cons, ih a htn]
      rcases Decidable.em (a = z) with haz | haz
      · subst haz
        simp [List.mem_cons, hz]
      · have h2 : ¬ z = a := fun h => haz h.symm
        simp [haz, h2, hz]

theorem bcount_some : ∀ (b : List (Option Nat)) (k : Nat),
    List.count (some k) b = (b.filterMap id).count k := by
  intro b
  induction b with
  | nil => intro k; simp [List.filterMap]
  | cons z t ih =>
      intro k
      cases z with
      | none => simp [List.filterMap_cons, List.count_cons, ih]
      | some x =>
          simp only [List.filterMap_cons, List.count_cons, id_eq]
          rw [ih]
          rcases Decidable.em (k = x) with hk | hk
          · subst hk; simp
          · simp [hk]

theorem filterMap_map_route : ∀ (l : List (Option Nat)) (route : Nat → Nat),
    (l.map (Option.map route)).filterMap id = (l.filterMap id).map route := by
  intro l route
  induction l with
  | nil => simp
  | cons k t ih =>
      cases k with
      | none => simp [ih]
      | some x => simp [ih]

theorem sidefl : ∀ (l : List (Option Nat)) (route : Nat → Bool) (flag : Bool),
    ((l.filter fun k => k.any fun x => route x == flag).filterMap id) =
      (l.filterMap id).filter fun x => route x == flag := by
  intro l route flag
  induction l with
  | nil => simp
  | cons k t ih =>
      cases k with
      | none => simp [ih]
      | some x =>
          cases h : route x == flag with
          | true => simp [List.filter_cons, List.filterMap_cons, h, ih]
          | false => simp [List.filter_cons, List.filterMap_cons, h, ih]

theorem sum_const : ∀ (l : List Nat) (c : Nat), (l.map fun _ => c).sum = c * l.length := by
  intro l c
  induction l with
  | nil => simp
  | cons z t ih =>
      simp [List.map_cons, List.sum_cons, List.length_cons, ih]
      rw [Nat.mul_succ]
      omega

theorem count_le_max : ∀ (l : List Nat) (y : Nat),
    List.count y l ≤ ((l.eraseDups.map fun x => List.count x l).max?.getD 0) := by
  intro l y
  by_cases h : y ∈ l
  · refine List.le_max?_getD_of_mem ?_
    exact List.mem_map.mpr ⟨y, List.mem_eraseDups.mpr h, rfl⟩
  · rw [List.count_eq_zero_of_not_mem h]
    omega

theorem count_split : ∀ (m : List Nat) (p q : Nat → Bool), (∀ x, q x = !(p x)) →
    ∀ v, (m.filter p).count v + (m.filter q).count v = m.count v := by
  intro m
  induction m with
  | nil => intro p q hq v; simp
  | cons z t ih =>
      intro p q hq v
      cases h : p z with
      | true =>
          have hqz : q z = false := by rw [hq]; simp [h]
          have hih := ih p q hq v
          simp [List.filter_cons, List.count_cons, h, hqz, hih]
          omega
      | false =>
          have hqz : q z = true := by rw [hq]; simp [h]
          have hih := ih p q hq v
          simp [List.filter_cons, List.count_cons, h, hqz, hih]
          omega

theorem sum_ite_count2 : ∀ (d : List Nat) (a : Nat),
    (d.map fun y => if y == a then 1 else 0).sum = d.count a := by
  intro d a
  rw [← sum_ite_count]
  refine congrArg (fun m : List Nat => m.sum) ?_
  refine List.map_congr_left ?_
  intro y _
  rcases Decidable.em (y = a) with hy | hy
  · subst hy; rfl
  · have h1 : (y == a) = false := by simpa using hy
    have h2 : (a == y) = false := by simpa using fun hh => hy hh.symm
    rw [h1, h2]

theorem hcnt : ∀ (l : List Nat) (route : Nat → Nat) (k : Nat),
    (l.map route).count (route k) = (l.filter fun j => route j == route k).length := by
  intro l
  induction l with
  | nil => intro route k; simp
  | cons z t ih =>
      intro route k
      rw [List.map_cons, List.count_cons, List.filter_cons, ih]
      cases h : route z == route k with
      | true =>
          have h2 : (route k == route z) = true := by rw [Bool.beq_comm]; exact h
          simp [h, h2]
      | false =>
          have h2 : (route k == route z) = false := by rw [Bool.beq_comm]; exact h
          simp [h, h2]

theorem dbl_count : ∀ (xs ys : List Nat),
    (xs.map fun y => ys.count y).sum = (ys.map fun y => xs.count y).sum := by
  intro xs
  induction xs with
  | nil =>
      intro ys
      have hcnt : ∀ y : Nat, List.count y [] = (0 : Nat) := fun _ => rfl
      rw [List.map_nil, List.sum_nil, List.map_congr_left (fun _ _ => hcnt _), sum_const]
      simp
  | cons w t ih =>
      intro ys
      rw [List.map_cons, List.sum_cons, ih ys,
        List.map_congr_left (fun y _ => List.count_cons)]
      rw [sum_map_add', sum_ite_count]
      omega

theorem key' : ∀ (l m : List Nat) (p q : Nat → Bool), (∀ x, q x = !(p x)) →
    ((l.filter p).map fun v => (m.filter p).count v).sum +
      ((l.filter q).map fun v => (m.filter q).count v).sum =
    (l.map fun v => m.count v).sum := by
  intro l
  induction l with
  | nil => intro m p q hq; simp
  | cons z t ih =>
      intro m p q hq
      cases h : p z with
      | true =>
          have hqz : q z = false := by rw [hq]; simp [h]
          have hqn : ¬ (q z = true) := by rw [hqz]; simp
          have hnz : z ∉ List.filter q m := by
            intro hx
            obtain ⟨_, h2⟩ := (List.mem_filter).mp hx
            rw [hqz] at h2
            simp at h2
          have hAB := ih m p q hq
          have hcnt := count_split m p q hq z
          have hz0 : List.count z (List.filter q m) = 0 :=
            List.count_eq_zero_of_not_mem hnz
          rw [List.filter_cons, List.filter_cons, if_pos h, if_neg hqn,
            List.map_cons, List.map_cons, List.sum_cons, List.sum_cons]
          rw [hz0, Nat.add_zero] at hcnt
          rw [← hcnt, ← hAB]
          omega
      | false =>
          have hqz : q z = true := by rw [hq]; simp [h]
          have hpn : ¬ (p z = true) := by rw [h]; simp
          have hnz : z ∉ List.filter p m := by
            intro hx
            obtain ⟨_, h2⟩ := (List.mem_filter).mp hx
            rw [h] at h2
            simp at h2
          have hAB := ih m p q hq
          have hcnt := count_split m p q hq z
          have hz0 : List.count z (List.filter p m) = 0 :=
            List.count_eq_zero_of_not_mem hnz
          rw [List.filter_cons, List.filter_cons, if_neg hpn, if_pos hqz,
            List.map_cons, List.map_cons, List.sum_cons, List.sum_cons]
          rw [hz0, Nat.zero_add] at hcnt
          rw [← hcnt, ← hAB]
          omega

theorem ite_split : ∀ (j k : Nat) (route : Nat → Nat),
    (if route j == route k then 1 else 0) =
      (if j == k then 1 else 0) + (if k != j && route k == route j then 1 else 0) := by
  intro j k route
  rcases Decidable.em (j = k) with hjk | hjk
  · subst hjk
    simp
  · rw [Bool.beq_comm (a := route j) (b := route k)]
    simp [hjk]
    by_cases h : route k = route j
    · simp [h]
      exact fun hh => hjk hh.symm
    · simp [h]

end V1

namespace V2
theorem sum_ite_filter {α : Type} : ∀ (l : List α) (p : α → Bool),
    (l.map fun x => if p x then 1 else 0).sum = (l.filter p).length := by
  intro l
  induction l with
  | nil => intro p; simp
  | cons z t ih =>
      intro p
      cases hz : p z with
      | true =>
          simp [List.map_cons, List.sum_cons, List.filter_cons, ih, hz]
          omega
      | false =>
          simp [List.map_cons, List.sum_cons, List.filter_cons, ih, hz]

end V2

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06
