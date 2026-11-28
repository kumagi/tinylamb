import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (dot total)

namespace V1
theorem put_comm_ne (b : Bind) (v w x y : Nat) (h : v ≠ w) :
    put (put b v x) w y = put (put b w y) v x := by
  funext i
  by_cases hi : i = v <;> by_cases hj : i = w <;> simp_all [put]

theorem mem_of_partition_fst {l : List Factor} {v : Nat} {f : Factor}
    (hf : f ∈ (List.partition (fun g : Factor => g.scope.contains v) l).fst) : f ∈ l :=
  (List.mem_partition (p := fun g : Factor => g.scope.contains v) (l := l) (a := f)).mpr (Or.inl hf)

theorem mem_of_partition_snd {l : List Factor} {v : Nat} {f : Factor}
    (hf : f ∈ (List.partition (fun g : Factor => g.scope.contains v) l).snd) : f ∈ l :=
  (List.mem_partition (p := fun g : Factor => g.scope.contains v) (l := l) (a := f)).mpr (Or.inr hf)

theorem put_get_other (b : Bind) (v w x : Nat) (h : w ≠ v) : put b v x w = b w := by
  simp [put, show (w == v) = false by simpa using h]

theorem put_src_dst_value (b : Bind) (src dst u v : Nat) (hne : src ≠ dst) :
    put (put b src u) dst v src = u := by
  rw [put_get_other (put b src u) dst src v hne]
  simp [put]

theorem filter_ne_eq_erase (vs : List Nat) (a : Nat) (hnd : vs.Nodup) :
    vs.filter (fun v => v != a) = vs.erase a := by
  induction vs with
  | nil => rfl
  | cons x xs ih =>
      have hp := List.pairwise_cons.mp hnd
      by_cases hxa : x == a
      · have hx : x = a := of_decide_eq_true hxa
        subst x
        have hna : a ∉ xs := fun h => hp.1 a h rfl
        simp [List.erase_cons_head, hna, ih hp.2]
      · simp [List.erase_cons_tail hxa, show (x != a) = true by simpa using hxa, ih hp.2]

theorem filter_and_ne_of_not_mem (l : List Nat) (a b : Nat) (ha : a ∉ l) :
    l.filter (fun v => v != a && v != b) = l.filter (fun v => v != b) := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      have hxna : x ≠ a := fun h => ha (by simp [h])
      have hxs : a ∉ xs := fun h => ha (by simp [h])
      by_cases hxb : x = b
      · subst x; simp [ih hxs]
      · simp [show (x != a) = true by simpa using hxna,
          show (x != b) = true by simpa using hxb, ih hxs]

theorem filter_and_ne_of_not_mem2 (l : List Nat) (a b : Nat) (hb : b ∉ l) :
    l.filter (fun v => v != a && v != b) = l.filter (fun v => v != a) := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      have hxb : x ≠ b := fun h => hb (by simp [h])
      have hxs : b ∉ xs := fun h => hb (by simp [h])
      by_cases hxa : x = a
      · subst x; simp [ih hxs]
      · simp [show (x != a) = true by simpa using hxa,
          show (x != b) = true by simpa using hxb, ih hxs]

theorem product_filter_mul (p : α → Bool) (l : List α) (g : α → Int) :
    ((l.filter p).map g).prod * ((l.filter (fun x => !p x)).map g).prod =
      (l.map g).prod := by
  induction l with
  | nil => simp
  | cons a l ih => by_cases h : p a = true <;> simp [h, ih, Int.mul_assoc, Int.mul_left_comm]

theorem erase_erase_filter (vs : List Nat) (a b : Nat) (hnd : vs.Nodup) :
    (vs.erase a).erase b = vs.filter (fun v => v != a && v != b) := by
  rw [← filter_ne_eq_erase vs a hnd]
  have hnd' : (vs.filter (fun v : Nat => v != a)).Nodup := hnd.filter _
  rw [← filter_ne_eq_erase (vs.filter (fun v : Nat => v != a)) b hnd', List.filter_filter]
  apply List.filter_congr
  intro x hx
  cases hv : (x == a) <;> cases hw : (x == b) <;> simp_all [Bool.and_comm]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771
