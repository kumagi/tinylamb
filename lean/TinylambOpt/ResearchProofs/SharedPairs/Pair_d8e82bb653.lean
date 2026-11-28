
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d8e82bb653

namespace V1
theorem nat_beq_self : ∀ (n : Nat), (n == n) = true := by
  intro n
  induction n with
  | zero => rfl
  | succ m ih =>
    rw [show (Nat.succ m == Nat.succ m) = (m == m) from rfl]
    exact ih

theorem intval : ∀ (a b : Int), ((a == b) = true) ↔ a = b := by
  intro a b
  cases a with
  | ofNat n =>
    cases b with
    | ofNat m => simp
    | negSucc m => simp
  | negSucc n =>
    cases b with
    | ofNat m => simp
    | negSucc m => simp

theorem lookup_not_mem : ∀ (β : Type) (es : List (Nat × β)) (i : Nat),
    ¬(i ∈ es.map Prod.fst) → es.lookup i = none := by
  intro β es
  induction es with
  | nil => intro i _; rfl
  | cons p es ih =>
    intro i h
    rw [List.lookup_cons]
    have hneg : ¬((i == p.1) = true) := by
      intro hh
      have heq : i = p.1 := Nat.eq_of_beq_eq_true hh
      apply h
      rw [heq]
      exact List.Mem.head (as := List.map Prod.fst es)
    cases h' : (i == p.1) with
    | true => exact False.elim (absurd h' hneg)
    | false => exact ih i (fun hh => h (List.Mem.tail _ hh))

theorem count_filter_compl {α : Type} [BEq α] : ∀ (p : Nat → Bool) (xs : List Nat),
    ∀ (g : Nat → α) (key : α),
      (xs.map g).count key =
        ((xs.filter p).map g).count key + ((xs.filter (fun x => !p x)).map g).count key := by
  intro p xs
  induction xs with
  | nil => intro g key; rfl
  | cons x xs ih =>
    intro g key
    by_cases h : p x = true
    · rw [List.filter_cons_of_pos h,
        List.filter_cons_of_neg (fun hh => by
          simp only [h] at hh
          exact absurd hh (by decide))]
      rw [List.map_cons, List.count_cons, List.map_cons, List.count_cons, ih g key]
      omega
    · rw [List.filter_cons_of_neg h,
        List.filter_cons_of_pos (by
          cases hpx : p x with
          | true => exact absurd hpx h
          | false => rfl)]
      rw [List.map_cons, List.count_cons, List.map_cons, List.count_cons, ih g key]
      omega

theorem length_filter_compl : ∀ (p : Nat → Bool) (xs : List Nat),
    (xs.filter p).length + (xs.filter (fun x => !p x)).length = xs.length := by
  intro p xs
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    by_cases h : p x = true
    · rw [List.filter_cons_of_pos h,
        List.filter_cons_of_neg (fun hh => by
          simp only [h] at hh
          exact absurd hh (by decide))]
      simp only [List.length_cons]
      omega
    · rw [List.filter_cons_of_neg h,
        List.filter_cons_of_pos (by
          cases hpx : p x with
          | true => exact absurd hpx h
          | false => rfl)]
      simp only [List.length_cons]
      omega

theorem nodup_filter : ∀ (p : Nat → Bool) (xs : List Nat),
    xs.Nodup → (xs.filter p).Nodup := by
  intro p xs
  induction xs with
  | nil => intro _; exact List.nodup_nil
  | cons x xs ih =>
    intro hnd
    obtain ⟨hxnn, hxs'⟩ := List.nodup_cons.mp hnd
    by_cases h : p x = true
    · rw [List.filter_cons_of_pos h]
      rw [List.nodup_cons]
      refine ⟨fun hh => hxnn (List.mem_filter.mp hh).1, ih hxs'⟩
    · rw [List.filter_cons_of_neg h]
      exact ih hxs'

theorem commute : ∀ (as : List Nat) (p : Nat → Bool),
    (as.filter p).eraseDups = as.eraseDups.filter p := by
  intro as
  induction as with
  | nil => intro p; rfl
  | cons a l ih =>
    intro p
    by_cases hp : p a = true
    · simp only [List.filter_cons_of_pos hp, List.eraseDups_cons, List.filter_filter,
        ih (fun b => !b == a && p b), ih (fun b => !b == a), ih p]
      refine congrArg (fun t => a :: t) (List.filter_congr (fun b _ => ?_))
      exact Bool.and_comm _ _
    · have hx : p a = false := by
        cases hpx : p a with
        | true => exact absurd hpx hp
        | false => rfl
      simp only [List.filter_cons_of_neg hp, List.eraseDups_cons,
        ih (fun b => !b == a), ih p, List.filter_filter]
      refine List.filter_congr (fun b _ => ?_)
      by_cases hba : (b == a) = true
      · have hbeq : b = a := Nat.eq_of_beq_eq_true hba
        rw [hbeq]
        have hq : !a == a = false := by
          rw [nat_beq_self a]
          rfl
        rw [hq, Bool.and_false, hx]
      · have hq : !b == a = true := by
          rw [Bool.not_eq_true] at hba
          rw [hba]
          rfl
        rw [hq, Bool.and_true]

theorem nodup_eraseDups : ∀ (as : List Nat), as.eraseDups.Nodup := by
  intro as
  induction as with
  | nil => exact List.nodup_nil
  | cons b bs ih =>
    rw [List.eraseDups_cons, List.nodup_cons]
    refine ⟨?_, ?_⟩
    · intro hh
      rw [List.mem_eraseDups, List.mem_filter] at hh
      have h2 : !(b == b) = true := hh.2
      rw [nat_beq_self] at h2
      exact absurd h2 (by decide)
    · rw [commute]
      exact nodup_filter _ _ ih

theorem count_erase_head : ∀ (ids : List Nat), ids.Nodup → ∀ (b : Nat), b ∈ ids →
    ∀ {α : Type} [BEq α] (f : Nat → α) (key : α),
      (ids.map f).count key =
        (if (f b == key) = true then 1 else 0) + ((ids.erase b).map f).count key := by
  intro ids
  induction ids with
  | nil =>
    intro hnd b hb α _ f key
    exact absurd hb List.not_mem_nil
  | cons x xs ih =>
    intro hnd b hb α _ f key
    rw [List.map_cons, List.count_cons]
    obtain hbx | ht := List.mem_cons.mp hb
    · rw [hbx]
      rw [List.erase_cons, if_pos (nat_beq_self x)]
      omega
    · obtain ⟨hxnn, hxs'⟩ := List.nodup_cons.mp hnd
      have hxne : ¬(x = b) := fun hh => hxnn (hh ▸ ht)
      have hif : (if (x == b) = true then xs else x :: xs.erase b) = x :: xs.erase b :=
        if_neg (fun hh => hxne (Nat.eq_of_beq_eq_true hh))
      rw [List.erase_cons, hif]
      rw [ih hxs' b ht f key]
      rw [List.map_cons, List.count_cons]
      omega

theorem count_nodup_same_elems {α : Type} [BEq α] :
    ∀ (xs : List Nat), xs.Nodup → ∀ (ids : List Nat), ids.Nodup →
      (∀ i ∈ xs, i ∈ ids) → (∀ i ∈ ids, i ∈ xs) →
      ∀ (f : Nat → α) (key : α), (xs.map f).count key = (ids.map f).count key := by
  intro xs
  induction xs with
  | nil =>
    intro _ ids hids h1 h2 f key
    have hid : ids = [] := by
      cases ids with
      | nil => rfl
      | cons a as => exact absurd (h2 a (List.Mem.head _)) List.not_mem_nil
    rw [hid]
  | cons x xs ih =>
    intro hxs ids hids h1 h2 f key
    obtain ⟨hxnn, hxs'⟩ := List.nodup_cons.mp hxs
    rw [List.map_cons, List.count_cons]
    rw [count_erase_head ids hids x (h1 x (List.Mem.head _)) f key]
    have h1' : ∀ i ∈ xs, i ∈ ids.erase x := by
      intro i hi
      have hii : i ∈ ids := h1 i (List.Mem.tail _ hi)
      have hix : ¬(i = x) := fun hh => hxnn (hh ▸ hi)
      rw [List.Nodup.mem_erase_iff hids]
      exact ⟨hix, hii⟩
    have h2' : ∀ i ∈ ids.erase x, i ∈ xs := by
      intro i hi
      rw [List.Nodup.mem_erase_iff hids] at hi
      have hmem := h2 i hi.2
      rw [List.mem_cons] at hmem
      rcases hmem with hix' | hxt
      · exact (hi.1 hix').elim
      · exact hxt
    rw [ih hxs' (ids.erase x) (List.Nodup.erase x hids) h1' h2' f key]
    omega

theorem all_ones_map : ∀ (ys : List Nat),
    ∀ a ∈ ys.map (fun _ => (1 : Nat)), a = 1 := by
  intro ys a ha
  rcases List.mem_map.mp ha with ⟨j, _, rfl⟩
  rfl

theorem count_all_ones : ∀ (l : List Nat), (∀ a ∈ l, a = 1) → l.count 1 = l.length := by
  intro l
  induction l with
  | nil => intro _; rfl
  | cons a as ih =>
    intro h
    rw [List.count_cons]
    have ha : a = 1 := h a (List.Mem.head _)
    rw [ha, if_pos (nat_beq_self 1)]
    have h' : ∀ j ∈ as, j = 1 := fun j hj => h j (List.Mem.tail _ hj)
    rw [ih h', List.length_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d8e82bb653
