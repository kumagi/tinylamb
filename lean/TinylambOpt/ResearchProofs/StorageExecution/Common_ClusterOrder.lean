import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.StorageExecution.Common_ClusterOrder
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.Compression.Wire

abbrev Ann := Rw × Nat

def tagLe (x y : Row × Nat) : Bool :=
  x.1.1 < y.1.1 ||
    (x.1.1 == y.1.1 && (x.1.2 < y.1.2 || (x.1.2 == y.1.2 && x.2 ≤ y.2)))

theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have hm := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  have hd := Nat.mod_add_div (bits + 7) 8
  omega

theorem lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  unfold width
  by_cases h : n == 0
  · simp at h; subst h; decide
  · simp [h]
    have hn : 0 < n := Nat.pos_of_ne_zero (by simpa using h)
    have h1 : n < 2 ^ (n.log2 + 1) := Nat.lt_log2_self
    simpa [Nat.pow_succ, Nat.mul_comm, Nat.mul_left_comm] using h1

theorem range'_eq_range (n : Nat) : List.range' 0 n = List.range n := by
  rw [List.range'_eq_map_range]
  simp

theorem testBit_sum_two_pow {a b j : Nat} (hab : a < b) :
    (2^a + 2^b).testBit j = (decide (a=j) || decide (b=j)) := by
  have hpow : 2^a < 2^b := Nat.pow_lt_pow_right (by omega) hab
  rw [show 2^a + 2^b = 2^b * 1 + 2^a by omega]
  rw [Nat.testBit_two_pow_mul_add 1 hpow j]
  by_cases hj : j < b
  · simp [hj, Nat.testBit_two_pow]
    have hbj : ¬ b = j := by omega
    simp [hbj]
  · have hge : b ≤ j := by omega
    simp [hj]
    rw [show (1:Nat).testBit (j-b) = decide (0 = j-b) by simpa using (Nat.testBit_two_pow (n:=0) (m:=j-b))]
    by_cases hjb : j = b
    · subst hjb; simp
    · have hgt : b + 1 ≤ j := by omega
      have haj : a ≠ j := by omega
      have h0 : 0 ≠ j-b := by omega
      have hbj : ¬ b = j := by omega
      simp [haj, h0, hbj]

theorem fromLittle_append_singleton (l : Bytes) (b : Nat) :
    fromLittle (l ++ [b]) = fromLittle l + 256 ^ l.length * b := by
  induction l with
  | nil => simp [fromLittle]
  | cons x xs ih =>
      simp only [List.cons_append, fromLittle]
      rw [ih]
      simp only [List.length_cons, Nat.pow_succ]
      rw [Nat.mul_comm (256 ^ xs.length) 256, Nat.mul_assoc]
      omega

theorem mem_perm_lt (key : Key) (rs : List Row) {i : Nat}
    (hi : i ∈ perm key rs) : i < rs.length := by
  unfold perm at hi
  simp only [List.mem_map, Prod.exists, exists_and_right, exists_eq_right] at hi
  obtain ⟨r, hr⟩ := hi
  rcases hr with ⟨b, hb⟩
  have hb2 : ((r, b), i) ∈ rs.zipIdx := (List.mergeSort_perm _ _).mem_iff.mp hb
  have hmem := List.mem_zipIdx hb2
  simpa using hmem.2.1

theorem testBit_add_of_and_eq_zero : ∀ (x y i : Nat), x &&& y = 0 →
    (x + y).testBit i = (x.testBit i || y.testBit i) := by
  intro x y i hxy
  induction i generalizing x y with
  | zero =>
      have hb := congrArg (fun n : Nat => n.testBit 0) hxy
      simp [Nat.testBit_zero] at hb
      have hx01 : x % 2 = 0 ∨ x % 2 = 1 := by have := Nat.mod_lt x (by omega : 0 < 2); omega
      have hy01 : y % 2 = 0 ∨ y % 2 = 1 := by have := Nat.mod_lt y (by omega : 0 < 2); omega
      rcases hx01 with hx0 | hx1 <;> rcases hy01 with hy0 | hy1 <;>
        simp_all [Nat.testBit_zero, Nat.add_mod] <;> omega
  | succ i ih =>
      have hhalf : x/2 &&& y/2 = 0 := by
        apply Nat.eq_of_testBit_eq
        intro k
        rw [Nat.testBit_and]
        have hb := congrArg (fun n : Nat => n.testBit (k+1)) hxy
        rw [Nat.testBit_and] at hb
        simpa [Nat.testBit_add_one] using hb
      have hbit0 : ¬ (2 ≤ x % 2 + y % 2) := by
        have hb := congrArg (fun n : Nat => n.testBit 0) hxy
        simp [Nat.testBit_zero] at hb
        have hx01 : x % 2 = 0 ∨ x % 2 = 1 := by have := Nat.mod_lt x (by omega : 0 < 2); omega
        have hy01 : y % 2 = 0 ∨ y % 2 = 1 := by have := Nat.mod_lt y (by omega : 0 < 2); omega
        rcases hx01 with hx0 | hx1 <;> rcases hy01 with hy0 | hy1 <;> simp_all
      have hdiv2 : (x + y) / 2 = x / 2 + y / 2 := by
        rw [Nat.add_div (by omega : 0 < 2)]
        simp [hbit0]
      rw [Nat.testBit_add_one, hdiv2, Nat.testBit_add_one, Nat.testBit_add_one]
      exact ih (x/2) (y/2) hhalf

theorem fromLittle_little (v k : Nat) :
    fromLittle ((List.range k).map (fun j => (v / 256 ^ j) % 256)) = v % 256 ^ k := by
  induction k with
  | zero => simp [fromLittle, Nat.mod_one]
  | succ k ih =>
      rw [List.range_succ, List.map_append]
      simp only [List.map_cons, List.map_nil]
      rw [fromLittle_append_singleton]
      simp only [List.length_map, List.length_range]
      rw [ih, Nat.pow_succ]
      exact (mod_mul_256 v (256 ^ k) (Nat.pow_pos (by decide : 0 < 256))).symm

theorem or_eq_add_of_and_eq_zero {x y : Nat} (h : x &&& y = 0) : x ||| y = x + y := by
  apply Nat.eq_of_testBit_eq
  intro i
  rw [Nat.testBit_or]
  exact (testBit_add_of_and_eq_zero x y i h).symm

theorem perm_length (key : Key) (rs : List Row) : (perm key rs).length = rs.length := by
  unfold perm
  simp

theorem perm_bound (key : Key) (rs : List Row) :
    ∀ x ∈ perm key rs, x < 2 ^ width (rs.length - 1) := by
  intro x hx
  have hxlt : x < rs.length := mem_perm_lt key rs hx
  have : rs.length - 1 < 2 ^ width (rs.length - 1) := lt_two_pow_width (rs.length - 1)
  omega

theorem sum_testBit_of_disjoint (f : Nat → Nat) : ∀ (l : List Nat), l.Nodup →
    (∀ a ∈ l, ∀ b ∈ l, a ≠ b → f a &&& f b = 0) → ∀ j,
    ((l.map f).sum).testBit j = (l.any (fun i => (f i).testBit j)) := by
  intro l
  induction l with
  | nil => simp
  | cons a as ih =>
      intro hnd hd j
      have hnot : a ∉ as := (List.nodup_cons.mp hnd).1
      have hndas : as.Nodup := (List.nodup_cons.mp hnd).2
      rw [List.map_cons, List.sum_cons, List.any_cons]
      have hdisj : f a &&& ((as.map f).sum) = 0 := by
        apply Nat.eq_of_testBit_eq
        intro k
        rw [Nat.testBit_and]
        have hsum_as : ((as.map f).sum).testBit k = (as.any (fun i => (f i).testBit k)) :=
          ih hndas (fun x hx y hy hne => hd x (by simp [hx]) y (by simp [hy]) hne) k
        rw [hsum_as]
        by_cases hfa : (f a).testBit k
        · have hanyfalse : (as.any (fun i => (f i).testBit k)) = false := by
            rw [List.any_eq_false]
            intro b hb hfb
            have hdab := hd a (by simp) b (by simp [hb]) (by intro heq; subst b; exact hnot hb)
            have hb0 := congrArg (fun n : Nat => n.testBit k) hdab
            rw [Nat.testBit_and] at hb0
            simp [hfa] at hb0
            simpa [hb0] using hfb
          simp [hfa, hanyfalse]
        · simp [hfa]
      rw [← or_eq_add_of_and_eq_zero hdisj, Nat.testBit_or]
      congr 1
      exact ih hndas (fun x hx y hy hne => hd x (by simp [hx]) y (by simp [hy]) hne) j

theorem tagLe_trans (x y z : Row × Nat) :
    tagLe x y = true → tagLe y z = true → tagLe x z = true := by
  intro h1 h2
  simp only [tagLe, decide_eq_true_eq, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq] at h1 h2 ⊢
  omega

theorem word_lt_pow (w : Nat) (xs : List Nat) : word w xs < 2 ^ (xs.length * w) := by
  induction xs with
  | nil => simp [word]
  | cons x xs ih =>
      have hxmod : x % 2 ^ w < 2 ^ w := Nat.mod_lt x (Nat.two_pow_pos w)
      have hsum : x % 2 ^ w + 2 ^ w * word w xs < 2 ^ w * (word w xs + 1) := by
        rw [Nat.mul_succ, Nat.add_comm (2 ^ w * word w xs) (2 ^ w)]
        exact Nat.add_lt_add_right hxmod _
      have hle : 2 ^ w * (word w xs + 1) ≤ 2 ^ w * 2 ^ (xs.length * w) :=
        Nat.mul_le_mul_left (2 ^ w) (Nat.succ_le_of_lt ih)
      have hp_exp : (xs.length + 1) * w = w + xs.length * w := by
        rw [Nat.add_mul, Nat.one_mul]
        omega
      have hp : 2 ^ ((xs.length + 1) * w) = 2 ^ w * 2 ^ (xs.length * w) := by
        rw [hp_exp, Nat.pow_add]
      rw [word]
      change x % 2 ^ w + 2 ^ w * word w xs < 2 ^ ((xs.length + 1) * w)
      rw [hp]
      exact Nat.lt_of_lt_of_le hsum hle

theorem fromLittle_pack (w : Nat) (xs : List Nat) :
    fromLittle (pack w xs) = word w xs := by
  unfold pack little
  rw [fromLittle_little]
  have hlt := word_lt_pow w xs
  have hb := bits_le_byteCount (xs.length * w)
  have hpow : 256 ^ byteCount (xs.length * w) = 2 ^ (8 * byteCount (xs.length * w)) := by
    have h256 : (256 : Nat) = 2 ^ 8 := by decide
    rw [h256, Nat.pow_mul]
  apply Nat.mod_eq_of_lt
  rw [hpow]
  exact Nat.lt_of_lt_of_le hlt (Nat.pow_le_pow_right (by decide : 0 < 2) hb)

theorem pack_bytes_lt (w : Nat) (xs : List Nat) :
    ∀ b ∈ pack w xs, b < 256 := by
  intro b hb
  unfold pack little at hb
  simp only [List.mem_map, List.mem_range] at hb
  obtain ⟨i, _, rfl⟩ := hb
  exact Nat.mod_lt _ (by decide)

theorem tagLe_total (x y : Row × Nat) : (tagLe x y || tagLe y x) = true := by
  simp only [tagLe, decide_eq_true_eq, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq]
  omega

theorem term_testBit (x y i j : Nat) :
    ((if x.testBit i then 2^(2*i) else 0) + (if y.testBit i then 2^(2*i+1) else 0)).testBit j =
      (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) := by
  have hxf : x.testBit i = false ∨ x.testBit i = true := by cases h : x.testBit i <;> simp [h]
  have hyf : y.testBit i = false ∨ y.testBit i = true := by cases h : y.testBit i <;> simp [h]
  rcases hxf with hx | hx <;> rcases hyf with hy | hy
  · simp [hx, hy]
  · simp [hx, hy, Nat.testBit_two_pow] <;> omega
  · simp [hx, hy, Nat.testBit_two_pow]
  · have ht := testBit_sum_two_pow (a:=2*i) (b:=2*i+1) (j:=j) (by omega)
    simp [hx, hy, ht]

theorem word_append (w : Nat) (a b : List Nat) :
    word w (a ++ b) = word w a + 2 ^ (w * a.length) * word w b := by
  induction a with
  | nil => simp [word]
  | cons x xs ih =>
      rw [List.cons_append, word, ih, word]
      have hp_exp : w * (xs.length + 1) = w + w * xs.length := by
        rw [Nat.mul_add, Nat.mul_one]
        omega
      have hp : 2 ^ (w * (xs.length + 1)) = 2 ^ w * 2 ^ (w * xs.length) := by
        rw [hp_exp, Nat.pow_add]
      rw [List.length_cons, hp]
      simp only [Nat.mul_add, Nat.add_assoc]
      ac_rfl

theorem fromLittle_take_mod (bs : Bytes) (m : Nat) (hbs : ∀ b ∈ bs, b < 256) :
    fromLittle (bs.take m) = fromLittle bs % 256 ^ m := by
  induction bs generalizing m with
  | nil => simp [fromLittle, Nat.zero_mod]
  | cons b bs ih =>
      cases m with
      | zero => simp [fromLittle, Nat.mod_one]
      | succ m =>
          have hb : b < 256 := hbs b (by simp)
          have hbs' : ∀ x ∈ bs, x < 256 := by
            intro x hx
            exact hbs x (by simp [hx])
          simp only [List.take_succ_cons, fromLittle]
          rw [ih m hbs']
          have hMpos : 0 < 256 ^ m := Nat.pow_pos (by decide : 0 < 256)
          have hpowsucc : 256 ^ (m + 1) = 256 ^ m * 256 := by rw [Nat.pow_succ]
          rw [hpowsucc]
          have hlt : b + 256 * (fromLittle bs % 256 ^ m) < 256 ^ m * 256 := by
            have hmodlt := Nat.mod_lt (fromLittle bs) hMpos
            omega
          have hdecomp : b + 256 * fromLittle bs =
              (b + 256 * (fromLittle bs % 256 ^ m)) + (256 ^ m * 256) * (fromLittle bs / 256 ^ m) := by
            have hmad := Nat.mod_add_div (fromLittle bs) (256 ^ m)
            calc
              b + 256 * fromLittle bs
                  = b + 256 * (fromLittle bs % 256 ^ m + 256 ^ m * (fromLittle bs / 256 ^ m)) := by rw [hmad]
              _ = b + (256 * (fromLittle bs % 256 ^ m) + 256 * (256 ^ m * (fromLittle bs / 256 ^ m))) := by rw [Nat.mul_add]
              _ = (b + 256 * (fromLittle bs % 256 ^ m)) + 256 * (256 ^ m * (fromLittle bs / 256 ^ m)) := by rw [Nat.add_assoc]
              _ = (b + 256 * (fromLittle bs % 256 ^ m)) + (256 ^ m * 256) * (fromLittle bs / 256 ^ m) := by ac_rfl
          rw [hdecomp, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt hlt]

theorem morton_testBit (x y j : Nat) :
    (morton x y).testBit j = (if j % 2 == 0 then x.testBit (j / 2) else y.testBit (j / 2)) := by
  unfold morton
  let m := max (width x) (width y)
  let f := fun i => (if x.testBit i then 2^(2*i) else 0) + (if y.testBit i then 2^(2*i+1) else 0)
  have hd : ∀ a ∈ List.range m, ∀ b ∈ List.range m, a ≠ b → f a &&& f b = 0 := by
    intro a ha b hb hab
    apply Nat.eq_of_testBit_eq
    intro k
    rw [Nat.testBit_and]
    have hta := term_testBit x y a k
    have htb := term_testBit x y b k
    dsimp [f] at hta htb ⊢
    rw [hta, htb]
    by_cases h2a : 2*a = k
    · have h2a1 : ¬ 2*a+1 = k := by omega
      have h2b : ¬ 2*b = k := by omega
      have h2b1 : ¬ 2*b+1 = k := by omega
      simp [h2a, h2a1, h2b, h2b1]
    · by_cases h2a1 : 2*a+1 = k
      · have h2b : ¬ 2*b = k := by omega
        have h2b1 : ¬ 2*b+1 = k := by omega
        simp [h2a, h2a1, h2b, h2b1]
      · simp [h2a, h2a1]
  have hsum : ((List.range m).map f).sum.testBit j = (List.range m).any (fun i => (f i).testBit j) :=
    sum_testBit_of_disjoint f (List.range m) List.nodup_range hd j
  rw [hsum]
  have htermeach : ∀ i, (f i).testBit j =
      (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) := by
    intro i
    dsimp [f]
    exact term_testBit x y i j
  simp only [htermeach]
  by_cases hj : j % 2 == 0
  · have hjmod : j % 2 = 0 := by simpa using hj
    have hje : j = 2*(j/2) := by omega
    by_cases hlt : j/2 < m
    · apply Bool.eq_iff_iff.mpr
      rw [List.any_eq_true]
      constructor
      · intro hex
        rcases hex with ⟨i, hi, hval⟩
        have hi_lt : i < m := by simpa using hi
        by_cases h2i : 2*i = j
        · have hi_eq : i = j/2 := by omega
          subst hi_eq
          simpa [hjmod, h2i] using hval
        · have h2i1 : ¬ 2*i+1 = j := by omega
          have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
            simp [h2i, h2i1]
          rw [hfalse] at hval
          contradiction
      · intro hxtrue
        have hxtrue' : x.testBit (j/2) = true := by simpa [hjmod] using hxtrue
        refine ⟨j/2, ?_, ?_⟩
        · simpa using hlt
        · have h2odd : ¬ 2*(j/2)+1 = j := by omega
          have h2even : 2*(j/2) = j := by omega
          simp [h2even, h2odd, hxtrue']
    · have hx0 : x.testBit (j/2) = false := Nat.testBit_lt_two_pow (by
        calc x < 2 ^ width x := lt_two_pow_width x
          _ ≤ 2 ^ m := Nat.pow_le_pow_right (by omega) (Nat.le_max_left _ _)
          _ ≤ 2 ^ (j/2) := Nat.pow_le_pow_right (by omega) (by omega))
      have hanyfalse : (List.range m).any (fun i =>
          (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false)) = false := by
        rw [List.any_eq_false]
        intro i hi hval
        have hi' : i < m := by simpa using hi
        have h2i : ¬ 2*i = j := by omega
        have h2i1 : ¬ 2*i+1 = j := by omega
        have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
          simp [h2i, h2i1]
        rw [hfalse] at hval
        contradiction
      rw [hanyfalse, hx0]
      simp [hj]
  · have hjmod : j % 2 ≠ 0 := by
      intro h; apply hj; simp [h]
    have hjo : j = 2*(j/2)+1 := by omega
    by_cases hlt : j/2 < m
    · apply Bool.eq_iff_iff.mpr
      rw [List.any_eq_true]
      constructor
      · intro hex
        rcases hex with ⟨i, hi, hval⟩
        have hi_lt : i < m := by simpa using hi
        by_cases h2i1 : 2*i+1 = j
        · have hi_eq : i = j/2 := by omega
          subst hi_eq
          have h2even : ¬ 2*(j/2) = j := by omega
          simpa [hjmod, h2i1, h2even] using hval
        · have h2i : ¬ 2*i = j := by omega
          have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
            simp [h2i, h2i1]
          rw [hfalse] at hval
          contradiction
      · intro hytrue
        have hytrue' : y.testBit (j/2) = true := by simpa [hjmod] using hytrue
        refine ⟨j/2, ?_, ?_⟩
        · simpa using hlt
        · have h2even : ¬ 2*(j/2) = j := by omega
          have h2oddEq : 2*(j/2)+1 = j := by omega
          simp [h2even, h2oddEq, hytrue']
    · have hy0 : y.testBit (j/2) = false := Nat.testBit_lt_two_pow (by
        calc y < 2 ^ width y := lt_two_pow_width y
          _ ≤ 2 ^ m := Nat.pow_le_pow_right (by omega) (Nat.le_max_right _ _)
          _ ≤ 2 ^ (j/2) := Nat.pow_le_pow_right (by omega) (by omega))
      have hanyfalse : (List.range m).any (fun i =>
          (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false)) = false := by
        rw [List.any_eq_false]
        intro i hi hval
        have hi' : i < m := by simpa using hi
        have h2i : ¬ 2*i = j := by omega
        have h2i1 : ¬ 2*i+1 = j := by omega
        have hfalse : (if 2*i == j then x.testBit i else if 2*i+1 == j then y.testBit i else false) = false := by
          simp [h2i, h2i1]
        rw [hfalse] at hval
        contradiction
      rw [hanyfalse, hy0]
      simp [hj]

theorem fromLittle_drop_div (bs : Bytes) (s : Nat) (hbs : ∀ b ∈ bs, b < 256) :
    fromLittle (bs.drop s) = fromLittle bs / 256 ^ s := by
  induction s generalizing bs with
  | zero => simp
  | succ s ih =>
      cases bs with
      | nil => simp [fromLittle, Nat.zero_div]
      | cons b bs =>
          have hb : b < 256 := hbs b (by simp)
          have hbs' : ∀ x ∈ bs, x < 256 := by
            intro x hx
            exact hbs x (by simp [hx])
          simp only [List.drop_succ_cons, fromLittle]
          rw [ih bs hbs']
          rw [Nat.add_comm b (256 * fromLittle bs)]
          rw [Nat.pow_succ, Nat.mul_comm (256 ^ s) 256, ← Nat.div_div_eq_div_mul]
          rw [Nat.add_comm (256 * fromLittle bs) b]
          rw [Nat.add_mul_div_left b (fromLittle bs) (by decide : 0 < 256)]
          rw [Nat.div_eq_of_lt hb, Nat.zero_add]

theorem morton_inj : Function.Injective (fun (p : Nat × Nat) => morton p.1 p.2) := by
  intro p q heq
  ext
  · apply Nat.eq_of_testBit_eq
    intro i
    have hb := congrArg (fun n : Nat => n.testBit (2*i)) heq
    rw [morton_testBit, morton_testBit] at hb
    have hpar0 : (2*i) % 2 = 0 := by omega
    have hpar : (2*i) % 2 == 0 := by simpa using hpar0
    have hdiv : (2*i)/2 = i := by omega
    simpa [hpar, hdiv] using hb
  · apply Nat.eq_of_testBit_eq
    intro i
    have hb := congrArg (fun n : Nat => n.testBit (2*i+1)) heq
    rw [morton_testBit, morton_testBit] at hb
    have hpar0 : (2*i+1) % 2 = 1 := by omega
    have hpar : ¬ (2*i+1) % 2 == 0 := by
      intro hz
      have hz0 : (2*i+1) % 2 = 0 := by simpa using hz
      omega
    have hdiv : (2*i+1)/2 = i := by omega
    simpa [hpar, hdiv] using hb

theorem perm_perm_range (key : Key) (rs : List Row) :
    (perm key rs).Perm (List.range rs.length) := by
  unfold perm
  let cmp := fun (x : Row × Nat) (y : Row × Nat) =>
    let a := key x.1; let b := key y.1
    a.1 < b.1 || (a.1==b.1 && (a.2 < b.2 || (a.2==b.2 && x.2≤y.2)))
  have hsort : (rs.zipIdx.mergeSort cmp).Perm rs.zipIdx := List.mergeSort_perm _ _
  have hmap : ((rs.zipIdx.mergeSort cmp).map Prod.snd).Perm (rs.zipIdx.map Prod.snd) :=
    hsort.map Prod.snd
  have hz : rs.zipIdx.map Prod.snd = List.range rs.length := by
    simp [List.zipIdx_map_snd, ← List.range_eq_range']
  simpa [hz] using hmap

theorem rle_length_cons (x : Nat) (xs : List Nat) :
    (rle (x :: xs)).length =
      match rle xs with
      | [] => 1
      | (y, _k) :: _ys => if x == y then (rle xs).length else (rle xs).length + 1 := by
  change (match rle xs with
    | [] => [(x, 1)]
    | (y, k) :: ys => if x == y then (x, k + 1) :: ys else (x, 1) :: rle xs).length = _
  cases h : rle xs with
  | nil => simp
  | cons p ps =>
      by_cases hxp : x == p.1 <;> simp [hxp]

theorem rle_head_fst_of_cons (a : Nat) (xs : List Nat) :
    ∃ k ps, rle (a :: xs) = (a, k) :: ps := by
  induction xs generalizing a with
  | nil => simp [rle]
  | cons b ys ih =>
      rcases ih b with ⟨k, ps, hk⟩
      refine ⟨if a == b then k + 1 else 1, if a == b then ps else (b, k) :: ps, ?_⟩
      change (match rle (b :: ys) with
        | [] => [(a, 1)]
        | (y, c) :: ys' => if a == y then (a, c + 1) :: ys' else (a, 1) :: rle (b :: ys)) =
          (a, if a == b then k + 1 else 1) :: (if a == b then ps else (b, k) :: ps)
      rw [hk]
      by_cases h : a == b
      · have heq : a = b := by simpa using h
        subst b
        simp
      · simp [h]

theorem rle_length_cons_eq_of_eq (a b : Nat) (ys : List Nat) (heq : a = b) :
    (rle (a :: b :: ys)).length = (rle (b :: ys)).length := by
  rw [rle_length_cons]
  obtain ⟨k, ps, hk⟩ := rle_head_fst_of_cons b ys
  rw [hk]
  simp [heq]

theorem rle_length_cons_ne_of_ne (a b : Nat) (ys : List Nat) (hne : a ≠ b) :
    (rle (a :: b :: ys)).length = (rle (b :: ys)).length + 1 := by
  rw [rle_length_cons]
  obtain ⟨k, ps, hk⟩ := rle_head_fst_of_cons b ys
  rw [hk]
  simp [hne]

theorem sorted_rle_length (l : List Nat) (hs : l.Pairwise (fun a b : Nat => a ≤ b)) :
    (rle l).length = l.eraseDups.length := by
  induction l with
  | nil => simp [rle]
  | cons a xs ih =>
      cases xs with
      | nil => simp [rle, List.eraseDups_cons]
      | cons b ys =>
          have hhead1 : ∀ c ∈ b :: ys, a ≤ c := (List.pairwise_cons.mp hs).1
          have hhead2 : ∀ c ∈ ys, b ≤ c := (List.pairwise_cons.mp (List.pairwise_cons.mp hs).2).1
          have htail : (b :: ys).Pairwise (fun x y : Nat => x ≤ y) := (List.pairwise_cons.mp hs).2
          have ih' := ih htail
          by_cases hab : a == b
          · have heq : a = b := by simpa using hab
            rw [rle_length_cons_eq_of_eq a b ys heq, ih']
            simp [List.eraseDups_cons, heq]
          · have hne : a ≠ b := by intro he; exact hab (by simp [he])
            have halt : ∀ c ∈ b :: ys, c ≠ a := by
              intro c hc hca
              have hbc : b ≤ c := by
                rcases List.mem_cons.mp hc with hcb | hcys
                · simp [hcb]
                · exact hhead2 c hcys
              have hba : b ≤ a := by simpa [hca] using hbc
              have hab_le : a ≤ b := hhead1 b List.mem_cons_self
              exact hne (Nat.le_antisymm hab_le hba)
            have hfilt : (b :: ys).filter (fun c => ! c == a) = b :: ys := by
              apply List.filter_eq_self.mpr
              intro c hc
              simp [halt c hc]
            rw [rle_length_cons_ne_of_ne a b ys hne, ih']
            simp [List.eraseDups_cons, hfilt]

theorem eraseDups_length_swap (a b : Nat) (l : List Nat) :
    (a :: b :: l).eraseDups.length = (b :: a :: l).eraseDups.length := by
  have hrem : l.removeAll [a, b] = l.removeAll [b, a] := by
    unfold List.removeAll
    apply List.filter_congr
    intro x hx
    simp [or_comm]
  by_cases h : a == b
  · have heq : a = b := by simpa using h
    simp [heq]
  · have hne : a ≠ b := by intro he; exact h (by simp [he])
    have hba : b ≠ a := fun he => hne he.symm
    rw [show a :: b :: l = [a, b] ++ l by rfl, show b :: a :: l = [b, a] ++ l by rfl]
    rw [List.eraseDups_append, List.eraseDups_append]
    simp [List.eraseDups_cons, beq_iff_eq, hne, hba, hrem]

theorem perm_eraseDups_length {l₁ l₂ : List Nat} (p : l₁.Perm l₂) :
    l₁.eraseDups.length = l₂.eraseDups.length := by
  have hmain : ∀ {a b : List Nat}, a.Perm b →
      ∀ f : Nat → Bool, (a.filter f).eraseDups.length = (b.filter f).eraseDups.length := by
    intro a b p
    refine List.Perm.rec
      (motive := fun a b _ => ∀ f : Nat → Bool, (a.filter f).eraseDups.length = (b.filter f).eraseDups.length)
      ?_ ?_ ?_ ?_ p
    · intro f
      rfl
    · intro x l1 l2 p ih f
      by_cases hx : f x = true
      · rw [List.filter_cons_of_pos hx, List.filter_cons_of_pos hx]
        rw [List.eraseDups_cons, List.eraseDups_cons]
        have ih' := ih (fun y => f y && ! y == x)
        simpa [List.filter_filter, Bool.and_comm, Bool.and_left_comm, Bool.and_assoc] using ih'
      · rw [List.filter_cons_of_neg hx, List.filter_cons_of_neg hx]
        exact ih f
    · intro x y l f
      by_cases hx : f x = true <;> by_cases hy : f y = true
      · rw [List.filter_cons_of_pos hy, List.filter_cons_of_pos hx]
        rw [List.filter_cons_of_pos hx, List.filter_cons_of_pos hy]
        exact eraseDups_length_swap y x (l.filter f)
      · rw [List.filter_cons_of_neg hy, List.filter_cons_of_pos hx]
        rw [List.filter_cons_of_pos hx, List.filter_cons_of_neg hy]
      · rw [List.filter_cons_of_pos hy, List.filter_cons_of_neg hx]
        rw [List.filter_cons_of_neg hx, List.filter_cons_of_pos hy]
      · rw [List.filter_cons_of_neg hy, List.filter_cons_of_neg hx]
        rw [List.filter_cons_of_neg hx, List.filter_cons_of_neg hy]
    · intro la lb lc p1 p2 ih1 ih2 f
      exact (ih1 f).trans (ih2 f)
  have htrue : ∀ l : List Nat, l.filter (fun _ => true) = l := by
    intro l
    induction l with
    | nil => rfl
    | cons a l ih => simp [ih]
  simpa [htrue] using hmain p (fun _ => true)

theorem cons_append_perm {α : Type} (y : α) (xs ys : List α) :
    (y :: (xs ++ ys)).Perm (xs ++ y :: ys) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
      exact (List.Perm.swap a y (xs ++ ys)).trans (List.Perm.cons a ih)

end TinylambOpt.ResearchProofs.StorageExecution.Common_ClusterOrder
