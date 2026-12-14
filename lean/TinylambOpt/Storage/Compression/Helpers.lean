import Std

/-!
# Shared arithmetic and list helpers for compressed column proofs

This module consolidates generic `Nat`, `List`, and `Option` helper lemmas shared
across the `TinylambOpt.Storage.Compression` codec soundness proofs (base-256
modulo decomposition, `Nat.log2` monotonicity, `List.max?` existence, permutation
sum invariance, `List.mapM` indexing/length/append laws, and little-endian base-10
digit evaluation for temporal text codecs).

Keeping these lemmas in one canonical module avoids duplicate private helper
clones across individual compression codecs while preserving a strict
bottom-up dependency order (`Helpers` → `Wire` → codec modules).
-/

namespace TinylambOpt.Storage.Compression.Helpers

theorem mod_mul_256 (v m : Nat) (hm : 0 < m) :
    v % (m * 256) = v % m + m * ((v / m) % 256) := by
  let r := v % m
  let q := v / m
  let s := q % 256
  let t := q / 256
  have hr : r < m := by simpa [r] using Nat.mod_lt v hm
  have hs : s < 256 := by simpa [s] using Nat.mod_lt q (by decide : 0 < 256)
  have hq : q = s + 256 * t := by
    dsimp [s, t]
    exact (Nat.mod_add_div q 256).symm
  have hv : v = r + m * q := by
    dsimp [r, q]
    exact (Nat.mod_add_div v m).symm
  have hs_le : s ≤ 255 := Nat.lt_succ_iff.mp (by simpa using hs)
  have hsum_lt : r + m * s < m * 256 := by
    have hm_le : m * s ≤ m * 255 := Nat.mul_le_mul_left m hs_le
    omega
  have hrewrite : v = (r + m * s) + (m * 256) * t := by
    rw [hv, hq]
    rw [Nat.mul_add, Nat.mul_assoc]
    omega
  have hleft : v % (m * 256) = r + m * s := by
    calc
      v % (m * 256) = ((r + m * s) + (m * 256) * t) % (m * 256) := by rw [hrewrite]
      _ = (r + m * s) % (m * 256) := by rw [Nat.add_mul_mod_self_left]
      _ = r + m * s := Nat.mod_eq_of_lt hsum_lt
  have hright : v % m + m * ((v / m) % 256) = r + m * s := by rfl
  exact hleft.trans hright.symm

theorem log2_mono {a b : Nat} (h : a ≤ b) : a.log2 ≤ b.log2 := by
  by_cases ha : a = 0
  · subst a
    simp
  · have hb : b ≠ 0 := by omega
    by_cases hle : a.log2 ≤ b.log2
    · exact hle
    · exfalso
      have hlt' : b.log2 < a.log2 := by omega
      have hb_lt : b < 2 ^ a.log2 := (Nat.log2_lt hb).mp hlt'
      have ha_le : 2 ^ a.log2 ≤ a := (Nat.log2_eq_iff ha).mp rfl |>.1
      omega

theorem max?_some_of_ne_nil : ∀ {xs : List Nat}, xs ≠ [] → ∃ m, xs.max? = some m := by
  intro xs
  cases xs with
  | nil => simp
  | cons a as =>
      intro _
      rw [List.max?_cons]
      exact ⟨as.max?.elim a (max a), rfl⟩

theorem perm_map_sum {α : Type} (f : α → Nat) {l₁ l₂ : List α} (p : l₁.Perm l₂) :
    (l₁.map f).sum = (l₂.map f).sum := by
  induction p with
  | nil => rfl
  | cons a p ih => simp [ih]
  | swap a b l => simp [Nat.add_left_comm]
  | trans p₁ p₂ ih₁ ih₂ => exact ih₁.trans ih₂

theorem sum_map_le_sum_map {α : Type} (l : List α) (f g : α → Nat)
    (h : ∀ a ∈ l, f a ≤ g a) : (l.map f).sum ≤ (l.map g).sum := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp only [List.map_cons, List.sum_cons]
      have ha := h a (by simp)
      have hi := ih (fun b hb => h b (by simp [hb]))
      omega

theorem countP_le_of_imp {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, q x = true → p x = true) : l.countP q ≤ l.countP p := by
  induction l with
  | nil => simp
  | cons a as ih =>
      rw [List.countP_cons, List.countP_cons]
      have htail : ∀ x ∈ as, q x = true → p x = true := by
        intro x hx
        exact h x (by simp [hx])
      have hi := ih htail
      by_cases hq : q a = true
      · have hp : p a = true := h a (by simp) hq
        simp [hq, hp]
        omega
      · simp [hq]
        omega

theorem getElem?_mem {α : Type} : ∀ (l : List α) (i : Nat) (a : α),
    l[i]? = some a → a ∈ l := by
  intro l
  induction l with
  | nil => simp
  | cons x xs ih =>
      intro i a h
      cases i with
      | zero => simp at h; subst a; simp
      | succ i => simp at h; exact List.mem_cons_of_mem x (ih i a h)

theorem mapM_append {α β : Type} (f : α → Option β) (l₁ l₂ : List α)
    (v₁ v₂ : List β) (h₁ : l₁.mapM f = some v₁) (h₂ : l₂.mapM f = some v₂) :
    (l₁ ++ l₂).mapM f = some (v₁ ++ v₂) := by
  simp [List.mapM_append, h₁, h₂]

theorem mapM_length {α β : Type} (f : α → Option β) :
    ∀ (l : List α) (vs : List β), l.mapM f = some vs → vs.length = l.length := by
  intro l
  induction l with
  | nil =>
      intro vs h
      simp at h
      subst vs
      rfl
  | cons a as ih =>
      intro vs h
      simp only [List.mapM_cons] at h
      cases hf : f a with
      | none => simp [hf] at h
      | some x =>
          cases hm : as.mapM f with
          | none => simp [hf, hm] at h
          | some xs =>
              simp [hf, hm] at h
              subst vs
              simp [ih xs hm]

theorem mapM_get {α β : Type} (f : α → Option β) :
    ∀ (l : List α) (vs : List β), l.mapM f = some vs →
      ∀ i : Nat, (l[i]?).map f = (vs[i]?).map some := by
  intro l
  induction l with
  | nil =>
      intro vs h i
      simp at h
      subst vs
      simp
  | cons a as ih =>
      intro vs h i
      simp only [List.mapM_cons] at h
      cases hf : f a with
      | none => simp [hf] at h
      | some x =>
          cases hm : as.mapM f with
          | none => simp [hf, hm] at h
          | some xs =>
              simp [hf, hm] at h
              subst vs
              cases i with
              | zero => simp [hf]
              | succ i => simpa [List.getElem?_cons_succ] using ih xs hm i

theorem map_range_getD (l : List Nat) :
    (List.range l.length).map (fun i => l[i]?.getD 0) = l := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      rw [List.length_cons, List.range_succ_eq_map, List.map_cons, List.map_map]
      simp only [List.getElem?_cons_zero, Option.getD_some, List.cons.injEq]
      constructor
      · trivial
      · have hmap :
            List.map ((fun i => (a :: as)[i]?.getD 0) ∘ Nat.succ) (List.range as.length) =
              List.map (fun i => as[i]?.getD 0) (List.range as.length) := by
            apply List.map_congr_left
            intro i hi
            simp only [Function.comp_apply, List.getElem?_cons_succ]
        rw [hmap, ih]

/-- Little-endian base-10 evaluation of a digit list. -/
def lval : List Nat → Nat
  | [] => 0
  | d :: ds => d + 10 * lval ds

theorem lval_append_singleton (l : List Nat) (x : Nat) :
    lval (l ++ [x]) = lval l + 10 ^ l.length * x := by
  induction l with
  | nil => simp [lval]
  | cons a as ih =>
      simp only [List.cons_append, lval, List.length_cons, ih]
      rw [Nat.mul_add, Nat.pow_succ']
      ac_rfl

theorem lval_digits_lt (v n : Nat) :
    lval ((List.range n).map (fun i => v / 10 ^ i % 10)) = v % 10 ^ n := by
  induction n with
  | zero => simp [lval, Nat.mod_one]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.map_singleton, lval_append_singleton, ih]
      simp only [List.length_map, List.length_range]
      rw [Nat.pow_succ']
      let p := 10 ^ n
      let d := v / p % 10
      let q := v / p / 10
      have hp : 0 < p := Nat.pow_pos (by decide : 0 < 10)
      have hr : v % p < p := Nat.mod_lt _ hp
      have hdlt : d < 10 := Nat.mod_lt _ (by decide : 0 < 10)
      have hlt : v % p + p * d < 10 * p := by
        have hdle : d ≤ 9 := by omega
        have hpdle : p * d ≤ p * 9 := Nat.mul_le_mul_left p hdle
        calc
          v % p + p * d < p + p * 9 := Nat.add_lt_add_of_lt_of_le hr hpdle
          _ = 10 * p := by
            rw [Nat.mul_comm p 9, Nat.add_comm, ← Nat.succ_mul]
      have hv1 : v = v % p + p * (v / p) := (Nat.mod_add_div v p).symm
      have hv2 : v / p = d + 10 * q := by
        dsimp [d, q]
        exact (Nat.mod_add_div (v / p) 10).symm
      have hrewrite : v = (v % p + p * d) + (10 * p) * q := by
        calc
          v = v % p + p * (v / p) := hv1
          _ = v % p + p * (d + 10 * q) := by rw [hv2]
          _ = (v % p + p * d) + (10 * p) * q := by
            rw [Nat.mul_add]
            ac_rfl
      calc
        v % p + p * d = (v % p + p * d) % (10 * p) := (Nat.mod_eq_of_lt hlt).symm
        _ = ((v % p + p * d) + (10 * p) * q) % (10 * p) := by
          rw [Nat.add_mul_mod_self_left]
        _ = v % (10 * p) := by rw [← hrewrite]

theorem lval_digit (l : List Nat) (hlt : ∀ d ∈ l, d < 10) :
    ∀ i, i < l.length → lval l / 10 ^ i % 10 = l[i]?.getD 0 := by
  induction l with
  | nil => simp
  | cons d rest ih =>
      intro i hi
      cases i with
      | zero =>
          simp only [lval, List.getElem?_cons_zero, Option.getD_some, Nat.pow_zero, Nat.div_one]
          rw [Nat.add_mul_mod_self_left]
          exact Nat.mod_eq_of_lt (hlt d (by simp))
      | succ i =>
          have hi' : i < rest.length := by simpa using hi
          have hd : d < 10 := hlt d (by simp)
          have hdiv10 : (d + 10 * lval rest) / 10 = lval rest := by
            rw [Nat.mul_comm 10 (lval rest)]
            rw [Nat.add_mul_div_right _ _ (by decide : 0 < 10)]
            rw [Nat.div_eq_of_lt hd]
            omega
          rw [Nat.pow_succ']
          rw [← Nat.div_div_eq_div_mul]
          change ((d + 10 * lval rest) / 10) / 10 ^ i % 10 = (d :: rest)[i + 1]?.getD 0
          rw [hdiv10]
          simpa [List.getElem?_cons_succ] using
            ih (fun x hx => hlt x (by simp [hx])) i hi'

end TinylambOpt.Storage.Compression.Helpers
