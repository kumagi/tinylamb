
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1

namespace V1
def M : Nat := 65521

def headOf : List Nat → Nat
  | h :: _ => h
  | [] => 0

def insSorted {α : Type} (le : α → α → Bool) (a : α) : List α → List α
  | [] => [a]
  | x :: xs => if le a x = true then a :: x :: xs else x :: insSorted le a xs

def rowsOf : Nat → List Int → List (List Int)
  | 0, _ => [[]]
  | n + 1, pool => pool.flatMap (fun r => (rowsOf n pool).map (r :: ·))

theorem cons_append_perm (a : Nat) (l : List Nat) : (a :: l).Perm (l ++ [a]) := by
  induction l with
  | nil => simp
  | cons x l ih => exact (List.Perm.swap x a l).trans (.cons x ih)

theorem countP_eq_sum_toNat (l : List Nat) (p : Nat → Bool) :
    l.countP p = (l.map (fun x => (p x).toNat)).sum := by
  induction l with
  | nil => simp
  | cons a as ih =>
    cases h : p a <;> simp [h, ih, Nat.add_comm]

theorem countP_le_of_imp {p q : Nat → Bool} (h : ∀ x, p x = true → q x = true) :
    ∀ l : List Nat, l.countP p ≤ l.countP q
  | [] => by simp
  | a :: l => by
      simp only [List.countP_cons]
      have hp : (if p a = true then 1 else 0) ≤ (if q a = true then 1 else 0) := by
        by_cases hpa : p a = true
        · have hqa : q a = true := h a hpa
          simp [hpa, hqa]
        · simp [hpa]
      have hi := countP_le_of_imp h l
      omega

theorem div_eq_one_of_bounds (t p : Nat) (hp : 0 < p)
    (hge : p ≤ t) (hlt : t < 2 * p) : t / p = 1 := by
  have hlt2 : t / p < 2 := (Nat.div_lt_iff_lt_mul hp).mpr hlt
  have hnle : ¬ t / p ≤ 0 := by
    intro h
    have hh := (Nat.div_le_iff_le_mul hp).mp h
    omega
  omega

theorem flatMap_congr_left {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ x ∈ l, f x = g x) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons x xs ih => simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem nodup_filter {α : Type} (l : List α) (p : α → Bool) (hl : l.Nodup) :
    (l.filter p).Nodup := hl.filter _

theorem perm_filter_of_nodup {l l' : List Nat} (hnd : l.Nodup) (hnd' : l'.Nodup)
    (hsub : ∀ x ∈ l, x ∈ l') : l.Perm (l'.filter (fun x => x ∈ l)) := by
  induction l' generalizing l with
  | nil =>
      have hl : l = [] := by
        cases l with
        | nil => rfl
        | cons a as => exact False.elim (by simpa using hsub a (by simp))
      subst l
      simp
  | cons a l' ih =>
      have hnot : a ∉ l' := (List.nodup_cons.mp hnd').1
      by_cases ha : a ∈ l
      · have htail := ih (hnd.erase a) (List.nodup_cons.mp hnd').2 (by
          intro x hx
          have hxa : x ≠ a := by intro h; subst x; exact hnd.not_mem_erase hx
          have hxl := (List.mem_erase_of_ne hxa).mp hx
          simpa [hxa] using hsub x hxl)
        have hab : decide (a ∈ l) = true := by simp [ha]
        have hfilter : (a :: l').filter (fun x => x ∈ l) =
            a :: l'.filter (fun x : Nat => x ∈ l.erase a) := by
          rw [List.filter_cons, ite_eq_left hab]
          congr 1
          apply List.filter_congr
          intro x hx
          have hxa : x ≠ a := by intro h; subst x; exact hnot hx
          simp [List.mem_erase_of_ne hxa]
        rw [hfilter]
        exact (List.perm_cons_erase ha).trans (.cons a htail)
      · rw [List.filter_cons]
        simp [ha]
        apply ih hnd (List.nodup_cons.mp hnd').2
        intro x hx
        have hxa : x ≠ a := by intro h; subst x; exact ha hx
        simpa [hxa] using hsub x hx

theorem sum_map_zero_nat (l : List Nat) : (l.map (fun _ => (0 : Nat))).sum = 0 := by
  induction l <;> simp [*]

theorem sum_range_const_nat (m v : Nat) :
    ((List.range m).map (fun _ => v)).sum = m * v := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      simp [ih, Nat.succ_mul]


def B : Nat := 257

theorem acc_le_foldl_max (xs : List Nat) (a : Nat) : a ≤ xs.foldl max a := by
  induction xs generalizing a with
  | nil => simp
  | cons x xs ih =>
      exact Nat.le_trans (Nat.le_max_left a x) (ih (max a x))

theorem any_eq_false_of {α : Type} (rs : List α) (f : α → Bool)
    (h : ∀ p ∈ rs, f p = false) : rs.any f = false := by
  induction rs with
  | nil => rfl
  | cons p t ih =>
      rw [List.any_cons, ih (fun q hq => h q (List.mem_cons_of_mem p hq)),
        h p (by simp)]
      simp

theorem count_eq_indicator {α : Type} [BEq α] [LawfulBEq α] (xs : List α) (a : α) :
  xs.count a = (xs.map fun x => if x == a then 1 else 0).sum := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.count_cons, List.map_cons, List.sum_cons]
      rw [ih]
      split <;> omega

theorem eraseDups_nodup {α : Type} [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  let motive : Nat → Prop := fun n => ∀ l : List α, l.length = n → l.eraseDups.Nodup
  have h : motive l.length := Nat.strongRecOn l.length (fun n ih l hl => by
    cases l with
    | nil => simp [List.eraseDups_nil]
    | cons b bs =>
        rw [List.eraseDups_cons, List.nodup_cons]
        constructor
        · intro hb
          rw [List.mem_eraseDups] at hb
          have hb' := (List.mem_filter.mp hb).2
          simp at hb'
        · apply ih (bs.filter (fun x => !x == b)).length
          · have hle := List.length_filter_le (fun x : α => !x == b) bs
            simp only [List.length_cons] at hl
            omega
          · rfl)
  exact h l rfl

theorem even_or_odd (n : Nat) : n % 2 = 0 ∨ n % 2 = 1 := by omega

theorem filterMap_congr' {α β : Type} {l : List α} {f g : α → Option β}
    (h : ∀ x ∈ l, f x = g x) : l.filterMap f = l.filterMap g := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.filterMap_cons]
      rw [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem flatMap_congr_self {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ x ∈ l, f x = g x) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem flatten_set (ps : List (List Nat)) (i : Nat) (xs : List Nat) (hi : i < ps.length) :
    (ps.set i xs).flatten = (ps.take i).flatten ++ xs ++ (ps.drop (i + 1)).flatten := by
  induction ps generalizing i with
  | nil => simp at hi
  | cons p ps ih =>
      cases i with
      | zero => simp
      | succ j =>
          have hj : j < ps.length := by simpa using hi
          simp [ih j hj, List.append_assoc]

def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => let p := gen n; p ++ p.flatMap (fun xs => [0 :: xs, 1 :: xs, 2 :: xs])

theorem perm_length {α : Type} {l₁ l₂ : List α} (p : l₁.Perm l₂) :
    l₁.length = l₂.length := p.length_eq

theorem range_reverse_eq_map (n : Nat) :
    (List.range n).reverse = (List.range n).map (fun j => n - 1 - j) := by
  induction n with
  | zero => simp
  | succ n ih =>
      have hmap : (List.range (n + 1)).map (fun j => n + 1 - 1 - j) =
          n :: (List.range n).map (fun j => n - 1 - j) := by
        rw [List.range_succ_eq_map]
        simp only [List.map_cons, List.map_map]
        congr 1
        apply List.map_congr_left
        intro j hj
        have hjlt : j < n := List.mem_range.mp hj
        have heq : n + 1 - 1 - Nat.succ j = n - 1 - j := by omega
        simpa [Function.comp_apply] using heq
      rw [hmap]
      rw [List.range_succ, List.reverse_append, List.reverse_singleton]
      rw [← ih]
      rfl

theorem range_succ_cons (n : Nat) :
    List.range (n + 1) = 0 :: (List.range n).map (fun i => i + 1) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, ih]
      have h := congrArg (List.map (fun i => i + 1)) ih
      simpa [List.range_succ, List.map_append] using h

theorem residue_count_eq_zero_of_ge (N r p : Nat) (hr : N ≤ r) (hp : 0 < p) :
    (N - r + p - 1) / p = 0 := by
  have hsub : N - r = 0 := by omega
  rw [hsub, Nat.zero_add]
  exact Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))

theorem rot_mod_injective (n i j a : Nat) (hi : i < n) (hj : j < n)
    (h : (i + a) % n = (j + a) % n) : i = j := by
  by_cases hij_eq : i = j
  · exact hij_eq
  · rcases Nat.lt_or_gt_of_ne hij_eq with hij | hji
    · let q1 := (i + a) / n
      let q2 := (j + a) / n
      let r := (i + a) % n
      have e1 : r + n * q1 = i + a := Nat.mod_add_div (i + a) n
      have e2 : r + n * q2 = j + a := by
        dsimp [r]
        rw [h]
        exact Nat.mod_add_div (j + a) n
      have hq : q1 < q2 := by
        by_cases hq' : q1 < q2
        · exact hq'
        · have hqle : q2 ≤ q1 := Nat.le_of_not_gt hq'
          have hmul : n * q2 ≤ n * q1 := Nat.mul_le_mul_left n hqle
          omega
      have hstep : n * q1 + n ≤ n * q2 := by
        have hs : q1 + 1 ≤ q2 := by omega
        have hh := Nat.mul_le_mul_left n hs
        simpa [Nat.mul_add] using hh
      omega
    · let q1 := (j + a) / n
      let q2 := (i + a) / n
      let r := (j + a) % n
      have e1 : r + n * q1 = j + a := Nat.mod_add_div (j + a) n
      have e2 : r + n * q2 = i + a := by
        dsimp [r]
        rw [← h]
        exact Nat.mod_add_div (i + a) n
      have hq : q1 < q2 := by
        by_cases hq' : q1 < q2
        · exact hq'
        · have hqle : q2 ≤ q1 := Nat.le_of_not_gt hq'
          have hmul : n * q2 ≤ n * q1 := Nat.mul_le_mul_left n hqle
          omega
      have hstep : n * q1 + n ≤ n * q2 := by
        have hs : q1 + 1 ≤ q2 := by omega
        have hh := Nat.mul_le_mul_left n hs
        simpa [Nat.mul_add] using hh
      omega

def rsum (n : Nat) (f : Nat → Int) : Int := ((List.range n).map f).sum

theorem succ_mod_step (n p : Nat) (hp : 0 < p) :
    (n + 1) % p = if n % p + 1 < p then n % p + 1 else 0 := by
  by_cases hp1 : p = 1
  · subst p
    have hm : n % 1 = 0 := by
      have := Nat.mod_lt n (by omega : 0 < 1)
      omega
    simp [hm]
  · have hp' : 1 < p := by omega
    have h1 : (n + 1) % p = (n % p + 1 % p) % p := Nat.add_mod n 1 p
    have h1p : 1 % p = 1 := Nat.mod_eq_of_lt hp'
    rw [h1, h1p]
    by_cases h : n % p + 1 < p
    · rw [Nat.mod_eq_of_lt h]
      simp [h]
    · have heq : n % p + 1 = p := by
        have hs := Nat.mod_lt n hp
        omega
      rw [heq, Nat.mod_self]
      simp

theorem sum_map_add_int {α : Type} (l : List α) (f g : α → Int) :
    ((l.map fun x => f x + g x).sum) = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega

theorem sum_map_zero {β : Type} (bs : List β) : (bs.map (fun _ => (0 : Int))).sum = 0 := by
  induction bs with
  | nil => rfl
  | cons b bs ih => simp [ih]

theorem takeWhile_append_false {p : Nat → Bool} (a b : List Nat)
    (h : ∃ x ∈ a, p x = false) : (a ++ b).takeWhile p = a.takeWhile p := by
  induction a with
  | nil => rcases h with ⟨x, hx, _⟩; simp at hx
  | cons x xs ih =>
    simp only [List.cons_append, List.takeWhile_cons]
    by_cases hx : p x = true
    · simp [hx]
      have h' : ∃ y ∈ xs, p y = false := by
        rcases h with ⟨y, hy, hfy⟩
        simp at hy
        rcases hy with rfl | hy
        · simp [hx] at hfy
        · exact ⟨y, hy, hfy⟩
      exact ih h'
    · have hx' : p x = false := by cases hp : p x <;> simp_all
      simp [hx']

theorem testBit_sub_two_pow_self {z b : Nat} (hz : z.testBit b = true) :
    (z - 2^b).testBit b = false := by
  rw [Nat.testBit_eq_decide_div_mod_eq]
  have hzdec : z / 2^b % 2 = 1 := by
    have := Nat.testBit_eq_decide_div_mod_eq (i:=b) (x:=z)
    simpa [hz] using this
  have hdiv : (z - 2^b) / 2^b = z / 2^b - 1 := by
    simpa [Nat.mul_one] using (Nat.sub_mul_div z (2^b) 1)
  rw [hdiv]
  have hbad : (z / 2^b - 1) % 2 ≠ 1 := by omega
  simp [hbad]


theorem any_mem_true {α : Type} (l : List α) (f : α → Bool) (a : α)
    (hf : f a = true) (ha : a ∈ l) : l.any f = true := by
  rw [List.any_eq_true]
  exact ⟨a, ha, hf⟩

theorem any_pointwise {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, p x = q x) : l.any p = l.any q := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.any_cons, List.any_cons, h a (by simp),
        ih (fun x hx => h x (by simp [hx]))]

theorem beq_decide (a b : Nat) : (a == b) = decide (a = b) := rfl

theorem mem_takeWhile_imp {p : Nat → Bool} {xs : List Nat} {x : Nat}
    (hx : x ∈ xs.takeWhile p) : p x = true := by
  induction xs with
  | nil => simp at hx
  | cons y ys ih =>
      simp only [List.takeWhile_cons] at hx
      by_cases hy : p y = true
      · simp only [hy, ite_true, List.mem_cons] at hx
        rcases hx with rfl | hx
        · exact hy
        · exact ih hx
      · simp [hy] at hx

def pages (n : Nat) : List (List (List Nat)) :=
  let ls := gen n
  [[]] ++ ls.map (fun a => [a]) ++ ls.flatMap (fun a => ls.map (fun b => [a, b]))

theorem sum_filter_partition {α : Type} (L : List α) (p : α → Bool) (g : α → Nat) :
    ((L.filter p).map g).sum + ((L.filter fun x => !p x).map g).sum = (L.map g).sum := by
  induction L with
  | nil => simp
  | cons x xs ih =>
      by_cases hp : p x = true
      · have hnp : (!p x) = false := by simp [hp]
        simp [hp, hnp]
        omega
      · have hnp : (!p x) = true := by simp [hp]
        simp [hp, hnp]
        rw [← ih]
        omega

theorem sum_map_add {α : Type} (l : List α) (f g : α → Int) :
    (l.map (fun x => f x + g x)).sum = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega

theorem takeWhile_all_true {p : Nat → Bool} (xs : List Nat)
    (h : ∀ x ∈ xs, p x = true) : xs.takeWhile p = xs := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      have hx : p x = true := h x (by simp)
      simp [hx, ih (fun y hy => h y (by simp [hy]))]

theorem takeWhile_append_true {p : Nat → Bool} (a b : List Nat)
    (h : ∀ x ∈ a, p x = true) : (a ++ b).takeWhile p = a ++ b.takeWhile p := by
  induction a with
  | nil => simp
  | cons x xs ih =>
    simp only [List.cons_append, List.takeWhile_cons]
    have hx : p x = true := h x (by simp)
    simp [hx, ih (fun y hy => h y (by simp [hy]))]

end V1

namespace V2
theorem div_eq_one_of_bounds (t p : Nat) (hp : 0 < p)
    (hge : p ≤ t) (hlt : t < 2*p) : t / p = 1 := by
  have hlt2 : t / p < 2 := (Nat.div_lt_iff_lt_mul hp).mpr hlt
  have hnle : ¬ t / p ≤ 0 := by
    intro h
    have hh := (Nat.div_le_iff_le_mul hp).mp h
    omega
  omega


theorem eraseDups_nodup (xs : List Nat) : xs.eraseDups.Nodup := by
  refine (WellFounded.induction (measure List.length).wf (C := fun xs => xs.eraseDups.Nodup) xs ?_)
  intro xs ih
  cases xs with
  | nil => simp
  | cons a xs =>
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro ha
        have hf := List.mem_eraseDups.mp ha
        simp at hf
      · apply ih
        change (xs.filter (fun b => !b == a)).length < xs.length + 1
        have hle := List.length_filter_le (fun b => !b == a) xs
        omega

theorem sum_map_add {β : Type} (bs : List β) (f g : β → Int) :
    (bs.map (fun b => f b + g b)).sum = (bs.map f).sum + (bs.map g).sum := by
  induction bs with
  | nil => simp
  | cons b bs ih => simp [ih]; omega

theorem sum_map_zero (l : List Nat) : (l.map (fun _ => 0)).sum = 0 := by
  induction l with
  | nil => simp
  | cons a as ih => simp [ih]

theorem takeWhile_all_true {p : Nat → Bool} (a : List Nat)
    (h : ∀ x ∈ a, p x = true) : a.takeWhile p = a := by
  induction a with
  | nil => simp
  | cons x xs ih =>
    have hx : p x = true := h x (by simp)
    simp [List.takeWhile_cons, hx, ih (fun y hy => h y (by simp [hy]))]

end V2


namespace V3
theorem sum_map_add (l : List Nat) (f g : Nat → Nat) :
    (l.map (fun k => f k + g k)).sum = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.map_cons, List.sum_cons, ih]
      simp only [List.map_cons, List.sum_cons]
      omega
end V3

end TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1
