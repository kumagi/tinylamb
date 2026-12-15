import Std

/-! The binary VARCHAR memcomparable field in type/value.cpp. The tag is 2.
An eight-byte block with marker 9 continues. The last block has marker 1..8;
only the first block may use marker 0, with eight zero padding bytes. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

abbrev Bytes := List UInt8

def body : Bytes → Bytes
  | a::b::c::d::e::f::g::h::i::rest => [a,b,c,d,e,f,g,h,9] ++ body (i::rest)
  | tail => tail ++ List.replicate (8-tail.length) 0 ++ [tail.length.toUInt8]
def encode (s : Bytes) : Bytes := 2 :: body s

def groups (initial : Bool) : Bytes → Option (Bytes × Bytes)
  | a::b::c::d::e::f::g::h::flag::rest => do
    let block := [a,b,c,d,e,f,g,h]
    if flag == 9 then
      let (more, suffix) ← groups false rest
      return (block++more,suffix)
    if flag.toNat > 8 || (flag == 0 && !initial) || !(block.drop flag.toNat).all (· == 0) then none
    else return (block.take flag.toNat,rest)
  | _ => none
def decode : Bytes → Option (Bytes × Bytes)
  | 2::rest => groups true rest
  | _ => none

/-- Decoding a component must stop before the next component of a compound index key. -/
def BinaryKeySelfDelimiting.Goal : Prop := ∀ s tail, decode (encode s ++ tail) = some (s,tail)

/-- Reject noncanonical encodings: a successful first field must re-encode to exactly the consumed bytes. -/
def AcceptedKeyPrefixCanonical.Goal : Prop := ∀ wire s tail, decode wire = some (s,tail) →
  wire = encode s ++ tail

/-- Unsigned lexicographic order of raw bytes agrees with index order through embedded NULs and group boundaries. -/
def BinaryKeyOrderEmbedding.Goal : Prop := ∀ a b : Bytes, (encode a < encode b ↔ a < b)

/-- A physical range comparison on compound keys cannot let the next field reverse the order of unequal leading fields. -/
def CompoundSuffixCannotReverseKey.Goal : Prop := ∀ (a b x y : Bytes), a ≠ b →
  (encode a ++ x < encode b ++ y ↔ a < b)

/-- A truncated first field must not be mistaken for a valid empty field at a nine-byte boundary. -/
def IncompleteFieldIsNotEmpty.Goal : Prop := ∀ s n, n < (encode s).length → decode ((encode s).take n) = none

/-- Continuation blocks cannot be closed by appending the otherwise valid empty-string terminator. -/
def EmptyTerminatorOnlyAtStart.Goal : Prop := ∀ (block rest : Bytes), block.length = 8 →
  decode ([2] ++ block ++ [9] ++ body [] ++ rest) = none

/-- Concatenated same-type fields preserve tuple equality, including the distinction between empty and zero bytes. -/
def CompoundKeyComponentIdentity.Goal : Prop := ∀ (a b : List Bytes),
  (a.flatMap encode = b.flatMap encode ↔ a = b)

#guard encode [97,0] == [2,97,0,0,0,0,0,0,0,2]
#guard decode [2,97,1,0,0,0,0,0,0,1] == none

end TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

theorem lex_eq_prefix : ∀ {α : Type} [LT α] [Std.Trichotomous (· < · : α → α → Prop)]
    [Std.Asymm (· < · : α → α → Prop)] (n : Nat) (l₁ l₂ : List α),
    n ≤ l₁.length → n ≤ l₂.length →
    (l₁ ≤ l₂ ↔ l₁.take n < l₂.take n ∨ (l₁.take n = l₂.take n ∧ l₁.drop n ≤ l₂.drop n)) := by
  intro α instLT instTrich instAsymm n
  induction n with
  | zero =>
      intro l₁ l₂ h₁ h₂
      simp
  | succ n ih =>
      intro l₁ l₂ h₁ h₂
      cases l₁ with
      | nil => simp at h₁
      | cons a as =>
          cases l₂ with
          | nil => simp at h₂
          | cons b bs =>
              simp only [List.length_cons, Nat.succ_le_succ_iff] at h₁ h₂
              have hi := ih as bs h₁ h₂
              simp only [List.take_succ_cons, List.drop_succ_cons]
              rw [List.cons_le_cons_iff]
              rw [List.cons_lt_cons_iff]
              rw [hi]
              constructor
              · intro h
                rcases h with h | ⟨rfl, h⟩
                · exact Or.inl (Or.inl h)
                · rcases h with hlt | ⟨heq, hle⟩
                  · exact Or.inl (Or.inr ⟨rfl, hlt⟩)
                  · exact Or.inr ⟨by simp [heq], hle⟩
              · intro h
                rcases h with h | ⟨heqcons, hle⟩
                · rcases h with h | ⟨rfl, hlt⟩
                  · exact Or.inl h
                  · exact Or.inr ⟨rfl, Or.inl hlt⟩
                · injection heqcons with hab htake
                  subst b
                  exact Or.inr ⟨rfl, Or.inr ⟨htake, hle⟩⟩

theorem append_lt_append_eq_len : ∀ {α : Type} [LT α] [Std.Trichotomous (· < · : α → α → Prop)]
    [Std.Asymm (· < · : α → α → Prop)] (l₁ l₂ : List α), l₁.length = l₂.length →
    ∀ a b : List α, l₁ ++ a < l₂ ++ b ↔ l₁ < l₂ ∨ (l₁ = l₂ ∧ a < b) := by
  intro α instLT instTrich instAsymm l₁
  induction l₁ with
  | nil =>
      intro l₂ hlen a b
      cases l₂ with
      | nil => simp
      | cons x xs => simp at hlen
  | cons x xs ih =>
      intro l₂ hlen a b
      cases l₂ with
      | nil => simp at hlen
      | cons y ys =>
          simp only [List.length_cons, Nat.succ.injEq] at hlen
          have hi := ih ys hlen a b
          simp only [List.cons_append, List.cons_lt_cons_iff]
          rw [hi]
          constructor
          · intro h
            rcases h with h | ⟨hxy, htail⟩
            · exact Or.inl (Or.inl h)
            · subst y
              rcases htail with hlt | ⟨heq, hlt'⟩
              · exact Or.inl (Or.inr ⟨rfl, hlt⟩)
              · exact Or.inr ⟨by simp [heq], hlt'⟩
          · intro h
            rcases h with h | ⟨heq, hab⟩
            · rcases h with h | ⟨hxy, hlt⟩
              · exact Or.inl h
              · subst y
                exact Or.inr ⟨rfl, Or.inl hlt⟩
            · injection heq with hxy hys
              subst y
              exact Or.inr ⟨rfl, Or.inr ⟨hys, hab⟩⟩

theorem append_le_append_eq_len : ∀ {α : Type} [LT α] [Std.Trichotomous (· < · : α → α → Prop)]
    [Std.Asymm (· < · : α → α → Prop)] (l₁ l₂ : List α), l₁.length = l₂.length →
    ∀ a b : List α, l₁ ++ a ≤ l₂ ++ b ↔ l₁ < l₂ ∨ (l₁ = l₂ ∧ a ≤ b) := by
  intro α instLT instTrich instAsymm l₁
  induction l₁ with
  | nil =>
      intro l₂ hlen a b
      cases l₂ with
      | nil => simp
      | cons x xs => simp at hlen
  | cons x xs ih =>
      intro l₂ hlen a b
      cases l₂ with
      | nil => simp at hlen
      | cons y ys =>
          simp only [List.length_cons, Nat.succ.injEq] at hlen
          have hi := ih ys hlen a b
          simp only [List.cons_append, List.cons_le_cons_iff, List.cons_lt_cons_iff]
          rw [hi]
          constructor
          · intro h
            rcases h with hxy | ⟨hxy, htail⟩
            · exact Or.inl (Or.inl hxy)
            · subst y
              rcases htail with hlt | ⟨heq, hle⟩
              · exact Or.inl (Or.inr ⟨rfl, hlt⟩)
              · exact Or.inr ⟨by simp [heq], hle⟩
          · intro h
            rcases h with h | ⟨heq, hle⟩
            · rcases h with hxy | ⟨hxy, hlt⟩
              · exact Or.inl hxy
              · subst y
                exact Or.inr ⟨rfl, Or.inl hlt⟩
            · injection heq with hxy hys
              subst y
              exact Or.inr ⟨rfl, Or.inr ⟨hys, hle⟩⟩

theorem list_lt_iff_le_ne : ∀ {α : Type} [LT α] [Std.Trichotomous (· < · : α → α → Prop)]
    [Std.Asymm (· < · : α → α → Prop)] (l₁ l₂ : List α),
    l₁ < l₂ ↔ l₁ ≤ l₂ ∧ l₁ ≠ l₂ := by
  intro α instLT instTrich instAsymm l₁ l₂
  constructor
  · intro hlt
    constructor
    · exact List.le_of_lt hlt
    · intro heq
      subst l₂
      exact (List.lt_irrefl l₁) hlt
  · intro h
    by_cases hlt : l₁ < l₂
    · exact hlt
    · have hle' : l₂ ≤ l₁ := (List.not_lex_lt (l₁ := l₁) (l₂ := l₂)).mp hlt
      exact False.elim (h.2 (List.le_antisymm h.1 hle'))

-- padding with marker
def padFullC (n c : Nat) (s : Bytes) : Bytes :=
  s ++ List.replicate (n - s.length) 0 ++ [(s.length + c).toUInt8]

theorem u8_ofNat_le_of_le {c d : Nat} (hd : d ≤ 16) (hcd : c ≤ d) :
    c.toUInt8 ≤ d.toUInt8 := by
  change UInt8.ofNat c ≤ UInt8.ofNat d
  rw [UInt8.ofNat_le_iff (m := c) (by omega : c < 256)]
  simpa [Nat.mod_eq_of_lt (by omega : d < 256)] using hcd

theorem u8_ofNat_lt_of_lt {c d : Nat} (hd : d ≤ 16) (hcd : c < d) :
    c.toUInt8 < d.toUInt8 := by
  change UInt8.ofNat c < UInt8.ofNat d
  rw [UInt8.ofNat_lt_iff (m := c) (by omega : c < 256)]
  simpa [Nat.mod_eq_of_lt (by omega : d < 256)] using hcd

theorem u8_not_lt_zero (x : UInt8) : ¬ x < 0 := by
  intro hx
  change x < UInt8.ofNat 0 at hx
  rw [UInt8.lt_ofNat_iff (m := 0) (by decide : 0 < 256)] at hx
  omega

theorem u8_zero_lt_or_eq (a : UInt8) : 0 < a ∨ 0 = a := by
  by_cases h : (0 : UInt8) = a
  · exact Or.inr h
  · left
    have hn : a.toNat ≠ 0 := by
      intro hn
      apply h
      exact (UInt8.toNat.inj (by simpa [eq_comm] using hn)).symm
    have hpos : 0 < a.toNat := Nat.pos_of_ne_zero hn
    change UInt8.ofNat 0 < a
    rw [UInt8.ofNat_lt_iff (m := 0) (by decide : 0 < 256)]
    exact hpos

theorem padFullC_length (n c : Nat) (s : Bytes) (hs : s.length ≤ n) :
    (padFullC n c s).length = n + 1 := by
  simp [padFullC]
  omega

theorem padFullC_nil_eq (n c : Nat) :
    padFullC n c [] = List.replicate n 0 ++ [c.toUInt8] := by
  simp [padFullC]

theorem padFullC_cons (n c : Nat) (x : UInt8) (xs : Bytes) (h : (x :: xs).length ≤ n) :
    padFullC n c (x :: xs) = x :: padFullC (n - 1) (c + 1) xs := by
  unfold padFullC
  simp only [List.length_cons, List.cons_append]
  have hsub : n - (xs.length + 1) = n - 1 - xs.length := by omega
  have hmark : xs.length + 1 + c = xs.length + (c + 1) := by omega
  rw [hsub, hmark]

theorem padFullC_nil_mono (n c d : Nat) (hd : d ≤ 16) (hcd : c ≤ d) :
    padFullC n c [] ≤ padFullC n d [] := by
  rw [padFullC_nil_eq, padFullC_nil_eq]
  have h := append_le_append_eq_len (List.replicate n 0) (List.replicate n 0) rfl
      [c.toUInt8] [d.toUInt8]
  rw [h]
  right
  constructor
  · rfl
  · have hsing : [c.toUInt8] ≤ [d.toUInt8] := by
      by_cases hEq : c = d
      · subst d
        simp
      · have hlt := u8_ofNat_lt_of_lt hd (Nat.lt_of_le_of_ne hcd hEq)
        rw [List.cons_le_cons_iff]
        exact Or.inl hlt
    exact hsing

theorem padFullC_nil_le (n c : Nat) : ∀ t : Bytes, t.length ≤ n →
    c + n ≤ 16 → padFullC n c [] ≤ padFullC n c t
  | [], ht, hb => by simp [padFullC]
  | y :: ys, ht, hb => by
      have ht0 : ys.length + 1 ≤ n := by simpa [List.length_cons] using ht
      have ht' : ys.length ≤ n - 1 := by omega
      have hn : 0 < n := by omega
      have hrep : List.replicate n (0 : UInt8) = 0 :: List.replicate (n - 1) 0 := by
        cases n with
        | zero => omega
        | succ n' => simp [List.replicate_succ]
      rw [padFullC_nil_eq, padFullC_cons n c y ys ht, hrep]
      simp only [List.cons_append, List.cons_le_cons_iff]
      rcases u8_zero_lt_or_eq y with hy | hy
      · exact Or.inl hy
      · subst y
        have ht1 : ys.length + 1 ≤ n := by simpa [List.length_cons] using ht
        have ht2 : ys.length ≤ n - 1 := by omega
        right
        constructor
        · rfl
        · rw [← padFullC_nil_eq (n - 1) c]
          exact List.le_trans (padFullC_nil_mono (n - 1) c (c + 1) (by omega) (by omega))
                (padFullC_nil_le (n - 1) (c + 1) ys ht2 (by omega))
termination_by t => t.length

theorem padFullC_gt_nil (n c d : Nat) (hdc : d < c) (hbudget : c + n ≤ 16) : ∀ s : Bytes,
    s.length ≤ n → ¬ padFullC n c s ≤ padFullC n d []
  | [], hs, hle => by
      rw [padFullC_nil_eq, padFullC_nil_eq] at hle
      have h := append_le_append_eq_len (List.replicate n 0) (List.replicate n 0) rfl
          [c.toUInt8] [d.toUInt8]
      rw [h] at hle
      rcases hle with hlt | ⟨heq, hle2⟩
      · exact False.elim ((List.lt_irrefl (List.replicate n 0)) hlt)
      · have hcd' : c ≤ d := by
          have hle' : c.toUInt8 < d.toUInt8 ∨ c.toUInt8 = d.toUInt8 := by
            simpa [List.cons_le_cons_iff, List.cons_lt_cons_iff] using hle2
          rcases hle' with hlt | heq
          · have hcvd : c < d := by
              change UInt8.ofNat c < UInt8.ofNat d at hlt
              rw [UInt8.ofNat_lt_iff (m := c) (by omega : c < 256)] at hlt
              simpa [Nat.mod_eq_of_lt (by omega : d < 256)] using hlt
            omega
          · have heq' : c = d := by
              change UInt8.ofNat c = UInt8.ofNat d at heq
              simpa [Nat.mod_eq_of_lt (by omega : c < 256), Nat.mod_eq_of_lt (by omega : d < 256)]
                using congrArg UInt8.toNat heq
            omega
        omega
  | x :: xs, hs, hle => by
      have hs0 : xs.length + 1 ≤ n := by simpa [List.length_cons] using hs
      have hs' : xs.length ≤ n - 1 := by omega
      rw [padFullC_cons n c x xs hs, padFullC_nil_eq] at hle
      have hrep : List.replicate n (0 : UInt8) = 0 :: List.replicate (n - 1) 0 := by
        cases n with
        | zero => omega
        | succ n' => simp [List.replicate_succ]
      rw [hrep] at hle
      simp only [List.cons_append, List.cons_le_cons_iff] at hle
      rcases hle with hx | ⟨hx, htail⟩
      · exact u8_not_lt_zero x hx
      · subst x
        rw [← padFullC_nil_eq (n - 1) d] at htail
        exact padFullC_gt_nil (n - 1) (c + 1) d (by omega) (by omega) xs hs' htail
termination_by s => s.length

theorem padFullC_le_iff (n c : Nat) : ∀ s t : Bytes, s.length ≤ n → t.length ≤ n →
    c + n ≤ 16 → (padFullC n c s ≤ padFullC n c t ↔ s ≤ t)
  | [], t, hs, ht, hb => by
      cases t with
      | nil => simp [padFullC]
      | cons y ys =>
          have hle := padFullC_nil_le n c (y :: ys) ht hb
          simp [hle]
  | x :: xs, t, hs, ht, hb => by
      cases t with
      | nil =>
          have h0 : xs.length + 1 ≤ n := by simpa [List.length_cons] using hs
          have hs' : xs.length ≤ n - 1 := by omega
          have hn : 0 < n := by omega
          have hnot := padFullC_gt_nil (n - 1) (c + 1) c (by omega) (by omega) xs hs'
          rw [padFullC_cons n c x xs hs, padFullC_nil_eq]
          have hrep : List.replicate n (0 : UInt8) = 0 :: List.replicate (n - 1) 0 := by
            cases n with
            | zero => omega
            | succ n' => simp [List.replicate_succ]
          rw [hrep]
          simp only [List.cons_append, List.cons_le_cons_iff]
          constructor
          · intro hbad
            rcases hbad with hxlt | ⟨hx, htail⟩
            · exact False.elim (u8_not_lt_zero x hxlt)
            · rw [← padFullC_nil_eq (n - 1) c] at htail
              exact False.elim (hnot (by simpa [hx] using htail))
          · intro hfalse
            simpa using hfalse
      | cons y ys =>
          have hs0 : xs.length + 1 ≤ n := by simpa [List.length_cons] using hs
          have ht0 : ys.length + 1 ≤ n := by simpa [List.length_cons] using ht
          have hn : 0 < n := by omega
          rw [padFullC_cons n c x xs hs, padFullC_cons n c y ys ht]
          rw [List.cons_le_cons_iff]
          rw [padFullC_le_iff (n - 1) (c + 1) xs ys (by omega) (by omega) (by omega)]
          rw [List.cons_le_cons_iff]
termination_by s => s.length

theorem padFullC_eq_iff (n c : Nat) (s t : Bytes) (hs : s.length ≤ n) (ht : t.length ≤ n)
    (hb : c + n ≤ 16) : padFullC n c s = padFullC n c t ↔ s = t := by
  constructor
  · intro h
    apply List.le_antisymm
    · exact (padFullC_le_iff n c s t hs ht hb).mp (by rw [h]; simp)
    · exact (padFullC_le_iff n c t s ht hs hb).mp (by rw [h]; simp)
  · intro h
    subst t
    rfl

theorem padFullC_lt_iff (n c : Nat) (s t : Bytes) (hs : s.length ≤ n) (ht : t.length ≤ n)
    (hb : c + n ≤ 16) : padFullC n c s < padFullC n c t ↔ s < t := by
  rw [list_lt_iff_le_ne, list_lt_iff_le_ne]
  rw [padFullC_le_iff n c s t hs ht hb]
  constructor
  · intro h
    constructor
    · exact h.1
    · intro heq
      exact h.2 (by subst t; rfl)
  · intro h
    constructor
    · exact h.1
    · intro heq
      exact h.2 ((padFullC_eq_iff n c s t hs ht hb).mp heq)

theorem replicate_le_of_length : ∀ (k : Nat) (l : Bytes), l.length = k → List.replicate k 0 ≤ l
  | 0, [], h => by simp
  | k + 1, y :: ys, h => by
      have hys : ys.length = k := by simpa [List.length_cons] using h
      simp only [List.replicate_succ, List.cons_le_cons_iff]
      rcases u8_zero_lt_or_eq y with hy | hy
      · exact Or.inl hy
      · exact Or.inr ⟨hy, replicate_le_of_length k ys hys⟩

theorem pad_le_take (n : Nat) (s t : Bytes) (hs : s.length ≤ n) (ht : n ≤ t.length) :
    (s ++ List.replicate (n - s.length) 0) ≤ t.take n ↔ s ≤ t.take s.length := by
  have hlen1 : s.length ≤ (s ++ List.replicate (n - s.length) 0).length := by simp
  have hlen2 : s.length ≤ (t.take n).length := by simpa [ht] using hs
  rw [lex_eq_prefix s.length _ _ hlen1 hlen2]
  simp only [List.take_append_of_le_length (Nat.le_refl s.length), List.take_take,
    Nat.min_eq_left hs, List.drop_append_of_le_length (Nat.le_refl s.length),
    List.take_length, List.drop_length, Nat.min_eq_left hs]
  have hdroplen : ((t.take n).drop s.length).length = n - s.length := by simp [ht]
  have hzero : List.replicate (n - s.length) 0 ≤ (t.take n).drop s.length :=
    replicate_le_of_length _ _ hdroplen
  constructor
  · intro h
    rcases h with hlt | ⟨heq, _⟩
    · exact List.le_of_lt hlt
    · rw [← heq]
      simp
  · intro h
    by_cases heq : s = t.take s.length
    · right
      exact ⟨heq, hzero⟩
    · left
      have hle := h
      rw [list_lt_iff_le_ne]
      exact ⟨hle, heq⟩

theorem le_take_iff (s t : Bytes) (hs : s.length ≤ t.length) :
    s ≤ t ↔ s ≤ t.take s.length := by
  have h := lex_eq_prefix s.length s t (Nat.le_refl _) hs
  rw [h]
  simp only [List.take_length, List.drop_length, Nat.min_eq_left hs]
  constructor
  · intro h
    rcases h with hlt | ⟨heq, _⟩
    · exact List.le_of_lt hlt
    · rw [← heq]
      simp
  · intro h
    by_cases heq : s = t.take s.length
    · right
      exact ⟨heq, by simp⟩
    · left
      rw [list_lt_iff_le_ne]
      exact ⟨h, heq⟩

theorem body_of_short : ∀ s : Bytes, s.length ≤ 8 → body s = padFullC 8 0 s := by
  intro s hs
  match s with
  | [] => simp [body, padFullC]
  | [a] => simp [body, padFullC]
  | [a, b] => simp [body, padFullC]
  | [a, b, c] => simp [body, padFullC]
  | [a, b, c, d] => simp [body, padFullC]
  | [a, b, c, d, e] => simp [body, padFullC]
  | [a, b, c, d, e, f] => simp [body, padFullC]
  | [a, b, c, d, e, f, g] => simp [body, padFullC]
  | [a, b, c, d, e, f, g, h] => simp [body, padFullC]
  | a :: b :: c :: d :: e :: f :: g :: h :: i :: rest => simp at hs

theorem body_of_long : ∀ s : Bytes, 9 ≤ s.length → body s = s.take 8 ++ [9] ++ body (s.drop 8) := by
  intro s hs
  match s with
  | [] => simp at hs
  | [a] => simp at hs
  | [a, b] => simp at hs
  | [a, b, c] => simp at hs
  | [a, b, c, d] => simp at hs
  | [a, b, c, d, e] => simp at hs
  | [a, b, c, d, e, f] => simp at hs
  | [a, b, c, d, e, f, g] => simp at hs
  | [a, b, c, d, e, f, g, h] => simp at hs
  | a :: b :: c :: d :: e :: f :: g :: h :: i :: rest => simp [body]

theorem padFullC_ne_block (x y : Bytes) (hx : x.length ≤ 8) (hy : 9 ≤ y.length) :
    padFullC 8 0 x ≠ y.take 8 ++ [9] := by
  intro h
  have hget := congrArg (fun l : Bytes => l.getD 8 0) h
  have hy8 : 8 ≤ y.length := by omega
  have htake : (y.take 8).length = 8 := by simp [List.length_take, Nat.min_eq_left hy8]
  have hgetR : (y.take 8 ++ [9]).getD 8 0 = 9 := by
    simp [List.getD, htake]
  rw [hgetR] at hget
  match x with
  | [] => simp [padFullC, List.getD] at hget
  | [a] => simp [padFullC, List.getD] at hget
  | [a, b] => simp [padFullC, List.getD] at hget
  | [a, b, c] => simp [padFullC, List.getD] at hget
  | [a, b, c, d] => simp [padFullC, List.getD] at hget
  | [a, b, c, d, e] => simp [padFullC, List.getD] at hget
  | [a, b, c, d, e, f] => simp [padFullC, List.getD] at hget
  | [a, b, c, d, e, f, g] => simp [padFullC, List.getD] at hget
  | [a, b, c, d, e, f, g, h] => simp [padFullC, List.getD] at hget

theorem padFullC_lt_block (x y : Bytes) (hx : x.length ≤ 8) (hy : 9 ≤ y.length) :
    padFullC 8 0 x < y.take 8 ++ [9] ↔ x < y := by
  have hxlen : (x ++ List.replicate (8 - x.length) 0).length = 8 := by
    simp
    omega
  have hy8 : 8 ≤ y.length := by omega
  have hylen : (y.take 8).length = 8 := by simp [List.length_take, Nat.min_eq_left hy8]
  have happ := append_lt_append_eq_len (x ++ List.replicate (8 - x.length) 0) (y.take 8)
      (by rw [hxlen, hylen]) [x.length.toUInt8] [9]
  have hmarker : (x.length.toUInt8 : UInt8) < 9 := by
    change UInt8.ofNat x.length < UInt8.ofNat 9
    rw [UInt8.ofNat_lt_iff (m := x.length) (by omega : x.length < 256)]
    simp [Nat.mod_eq_of_lt (by omega : x.length < 256)]
    omega
  rw [show padFullC 8 0 x = (x ++ List.replicate (8 - x.length) 0) ++ [x.length.toUInt8] by
    simp [padFullC]]
  rw [happ]
  have hmarkerList : [x.length.toUInt8] < ([9] : Bytes) := by simp [List.cons_lt_cons_iff, hmarker]
  simp [hmarkerList]
  have hpad := pad_le_take 8 x y hx hy8
  have htake := le_take_iff x y (by omega : x.length ≤ y.length)
  have hleft :
      (x ++ List.replicate (8 - x.length) 0 < y.take 8 ∨
        x ++ List.replicate (8 - x.length) 0 = y.take 8) ↔
      x ++ List.replicate (8 - x.length) 0 ≤ y.take 8 := by
    rw [list_lt_iff_le_ne]
    constructor
    · intro h
      rcases h with h | heq
      · exact h.1
      · rw [heq]
        simp
    · intro h
      by_cases heq : x ++ List.replicate (8 - x.length) 0 = y.take 8
      · exact Or.inr heq
      · exact Or.inl ⟨h, heq⟩
  rw [hleft, hpad]
  constructor
  · intro h
    have hle : x ≤ y := htake.mpr h
    rw [list_lt_iff_le_ne]
    constructor
    · exact hle
    · intro heq
      subst y
      omega
  · intro h
    exact htake.mp (List.le_of_lt h)




theorem not_lt_replicate_zero_of_length_eq : ∀ (l : Bytes) (k : Nat), l.length = k → ¬ l < List.replicate k 0
  | [], 0, hl, hlt => by simp at hlt
  | x :: xs, k + 1, hl, hlt => by
      have hxs : xs.length = k := by simpa [List.length_cons] using hl
      simp only [List.replicate_succ, List.cons_lt_cons_iff] at hlt
      rcases hlt with hxlt | ⟨hx, htail⟩
      · exact u8_not_lt_zero x hxlt
      · exact not_lt_replicate_zero_of_length_eq xs k hxs htail

theorem take_of_length_le {α : Type} : ∀ (l : List α) (n : Nat), l.length ≤ n → l.take n = l
  | [], n, h => by simp
  | x :: xs, 0, h => by simp at h
  | x :: xs, n + 1, h => by
      simp only [List.length_cons, Nat.succ_le_succ_iff] at h
      simp [List.take_succ_cons, take_of_length_le xs n h]

theorem block_lt_pad (n : Nat) (x y : Bytes) (hx : n ≤ x.length) (hy : y.length ≤ n) :
    x.take n < y ++ List.replicate (n - y.length) 0 ↔ x.take y.length < y := by
  have hlen1 : y.length ≤ (x.take n).length := by simpa [hx] using hy
  have hlen2 : y.length ≤ (y ++ List.replicate (n - y.length) 0).length := by simp
  have hpref := lex_eq_prefix y.length (x.take n) (y ++ List.replicate (n - y.length) 0) hlen1 hlen2
  have hdrop : ((x.take n).drop y.length).length = n - y.length := by simp [hx]
  have hdropEq : ∀ (l : Bytes) (k : Nat), l.length = k → l ≤ List.replicate k 0 → l = List.replicate k 0 := by
    intro l k hl hle
    exact List.le_antisymm hle (replicate_le_of_length k l hl)
  rw [list_lt_iff_le_ne]
  rw [hpref]
  simp only [List.take_take, Nat.min_eq_left hy, List.drop_take,
    List.take_append_of_le_length (Nat.le_refl y.length), List.drop_append_of_le_length (Nat.le_refl y.length),
    List.take_length, List.drop_length]
  constructor
  · intro h
    rcases h.1 with hlt | ⟨heq, htail⟩
    · exact hlt
    · have hdrop2 : (List.take (n - y.length) (x.drop y.length)).length = n - y.length := by
        simp
        omega
      have heqdrop : List.take (n - y.length) (x.drop y.length) = List.replicate (n - y.length) 0 :=
        hdropEq _ _ hdrop2 (by simpa using htail)
      have htaken : x.take n = y ++ List.take (n - y.length) (x.drop y.length) := by
        rw [← List.take_append_drop y.length x]
        rw [List.take_append]
        simp only [heq]
        simp [List.drop_append_of_le_length (Nat.le_refl y.length)]
        rw [take_of_length_le y n hy]
      have heqfull : x.take n = y ++ List.replicate (n - y.length) 0 := by
        rw [htaken, heqdrop]
      exact False.elim (h.2 heqfull)
  · intro h
    constructor
    · exact Or.inl h
    · intro heq
      have hne1 : (x.take n).take y.length = (y ++ List.replicate (n - y.length) 0).take y.length := by rw [heq]
      simp only [List.take_take, Nat.min_eq_left hy, List.take_append_of_le_length (Nat.le_refl y.length)] at hne1
      rw [hne1] at h
      exact (List.lt_irrefl y) (by simpa using h)

theorem lt_take_iff_of_long (x y : Bytes) (h : y.length < x.length) :
    x < y ↔ x.take y.length < y := by
  have hle : y.length ≤ x.length := Nat.le_of_lt h
  have hpref := lex_eq_prefix y.length x y hle (Nat.le_refl y.length)
  have hdropne : x.drop y.length ≠ [] := by
    intro hdrop
    have hlenle : x.length ≤ y.length := List.drop_eq_nil_iff.mp hdrop
    omega
  rw [list_lt_iff_le_ne]
  rw [hpref]
  simp only [List.take_length, List.drop_length]
  constructor
  · intro hgoal
    rcases hgoal.1 with hlt | ⟨heq, hdrop⟩
    · exact hlt
    · exact False.elim (hdropne (List.le_nil.mp hdrop))
  · intro hlt
    constructor
    · exact Or.inl hlt
    · intro heq
      subst y
      omega

theorem block_lt_padFullC (x y : Bytes) (hx : 9 ≤ x.length) (hy : y.length ≤ 8) :
    x.take 8 ++ [9] < padFullC 8 0 y ↔ x < y := by
  have hx8 : 8 ≤ x.length := by omega
  have hxylen : (x.take 8).length = 8 := by simp [List.length_take, Nat.min_eq_left hx8]
  have hyylen : (y ++ List.replicate (8 - y.length) 0).length = 8 := by
    simp
    omega
  have happ := append_lt_append_eq_len (x.take 8) (y ++ List.replicate (8 - y.length) 0)
      (by rw [hxylen, hyylen]) [9] [y.length.toUInt8]
  have hmark_le : y.length.toUInt8 ≤ (9 : UInt8) := by
    change UInt8.ofNat y.length ≤ UInt8.ofNat 9
    rw [UInt8.ofNat_le_iff (m := y.length) (by omega : y.length < 256)]
    simp [Nat.mod_eq_of_lt (by omega : y.length < 256)]
    omega
  have hmark_lt : y.length.toUInt8 < (9 : UInt8) := by
    change UInt8.ofNat y.length < UInt8.ofNat 9
    rw [UInt8.ofNat_lt_iff (m := y.length) (by omega : y.length < 256)]
    simp [Nat.mod_eq_of_lt (by omega : y.length < 256)]
    omega
  have hnotmark : ¬ ([9] : Bytes) < [y.length.toUInt8] := by
    intro hlt
    have hlt' : (9 : UInt8) < y.length.toUInt8 := by simpa [List.cons_lt_cons_iff] using hlt
    exact (Std.Asymm.asymm (r := (· < · : UInt8 → UInt8 → Prop)) (9 : UInt8) y.length.toUInt8 hlt' hmark_lt)
  rw [show padFullC 8 0 y = (y ++ List.replicate (8 - y.length) 0) ++ [y.length.toUInt8] by
    simp [padFullC]]
  rw [happ]
  simp [hnotmark]
  rw [block_lt_pad 8 x y hx8 hy]
  exact (lt_take_iff_of_long x y (by omega)).symm

theorem long_lt_of_take8 (x y : Bytes) (hx : 9 ≤ x.length) (hy : 9 ≤ y.length) :
    x < y ↔ x.take 8 < y.take 8 ∨ (x.take 8 = y.take 8 ∧ x.drop 8 < y.drop 8) := by
  have hpref := lex_eq_prefix 8 x y (by omega) (by omega)
  have heqdecomp : x = y ↔ x.take 8 = y.take 8 ∧ x.drop 8 = y.drop 8 := by
    constructor
    · intro h
      subst y
      exact ⟨rfl, rfl⟩
    · intro h
      rw [← List.take_append_drop 8 x, ← List.take_append_drop 8 y]
      rw [h.1, h.2]
  have hneq : x ≠ y ↔ ¬ (x.take 8 = y.take 8 ∧ x.drop 8 = y.drop 8) := by
    constructor
    · intro h hboth
      exact h (heqdecomp.mpr hboth)
    · intro h heq
      exact h (heqdecomp.mp heq)
  rw [list_lt_iff_le_ne]
  rw [hpref]
  rw [hneq]
  constructor
  · intro h
    rcases h.1 with hlt | ⟨heq, hle⟩
    · exact Or.inl hlt
    · have hdne : x.drop 8 ≠ y.drop 8 := by
        intro hd
        exact h.2 ⟨heq, hd⟩
      exact Or.inr ⟨heq, (list_lt_iff_le_ne (x.drop 8) (y.drop 8)).mpr ⟨hle, hdne⟩⟩
  · intro h
    rcases h with hlt | ⟨heq, hlt⟩
    · exact ⟨Or.inl hlt, by
        intro hboth
        have htake := hboth.1
        rw [htake] at hlt
        exact (List.lt_irrefl _) hlt⟩
    · exact ⟨Or.inr ⟨heq, List.le_of_lt hlt⟩, by
        intro heq'
        exact (List.lt_irrefl _) (by simpa [heq'] using hlt)⟩

theorem long_eq_of_take8 (x y : Bytes) (hx : 9 ≤ x.length) (hy : 9 ≤ y.length) :
    x = y ↔ x.take 8 = y.take 8 ∧ x.drop 8 = y.drop 8 := by
  constructor
  · intro h
    subst y
    exact ⟨rfl, rfl⟩
  · intro h
    rw [← List.take_append_drop 8 x, ← List.take_append_drop 8 y]
    rw [h.1, h.2]

theorem body_append_le_iff : ∀ x y : Bytes, ∀ a b : List UInt8,
    body x ++ a ≤ body y ++ b ↔ x < y ∨ (x = y ∧ a ≤ b) := by
  intro x y
  by_cases hxshort : x.length ≤ 8
  · by_cases hyshort : y.length ≤ 8
    · intro a b
      rw [body_of_short x hxshort, body_of_short y hyshort]
      have hxlen := padFullC_length 8 0 x hxshort
      have hylen := padFullC_length 8 0 y hyshort
      have happ := append_le_append_eq_len (padFullC 8 0 x) (padFullC 8 0 y)
          (by rw [hxlen, hylen]) a b
      rw [happ]
      rw [padFullC_lt_iff 8 0 x y hxshort hyshort (by decide : 0 + 8 ≤ 16)]
      rw [padFullC_eq_iff 8 0 x y hxshort hyshort (by decide : 0 + 8 ≤ 16)]
    · have hylong : 9 ≤ y.length := by omega
      intro a b
      rw [body_of_short x hxshort, body_of_long y hylong]
      rw [List.append_assoc (y.take 8 ++ [9]) (body (y.drop 8)) b]
      change padFullC 8 0 x ++ a ≤ (y.take 8 ++ [9]) ++ (body (y.drop 8) ++ b) ↔ x < y ∨ x = y ∧ a ≤ b
      have hxlen := padFullC_length 8 0 x hxshort
      have hylen : (y.take 8 ++ [9]).length = 9 := by simp [Nat.min_eq_left (by omega : 8 ≤ y.length)]
      have happ := append_le_append_eq_len (padFullC 8 0 x) (y.take 8 ++ [9])
          (by rw [hxlen, hylen]) a (body (y.drop 8) ++ b)
      rw [happ]
      have hne := padFullC_ne_block x y hxshort hylong
      have hlt := padFullC_lt_block x y hxshort hylong
      have hxney : x ≠ y := by intro heq; subst y; omega
      simp [hne, hlt, hxney]
  · have hxlong : 9 ≤ x.length := by omega
    by_cases hyshort : y.length ≤ 8
    · intro a b
      rw [body_of_long x hxlong, body_of_short y hyshort]
      simp only [List.append_assoc]
      rw [← List.append_assoc (x.take 8) [9] (body (x.drop 8) ++ a)]
      have hxylen : (x.take 8 ++ [9]).length = 9 := by simp [Nat.min_eq_left (by omega : 8 ≤ x.length)]
      have hylen := padFullC_length 8 0 y hyshort
      have happ := append_le_append_eq_len (x.take 8 ++ [9]) (padFullC 8 0 y)
          (by rw [hxylen, hylen]) (body (x.drop 8) ++ a) b
      rw [happ]
      have hxney : x ≠ y := by intro heq; subst y; omega
      have hne : x.take 8 ++ [9] ≠ padFullC 8 0 y := by
        intro heq
        have hne' := padFullC_ne_block y x hyshort hxlong
        exact hne' heq.symm
      have hlt := block_lt_padFullC x y hxlong hyshort
      simp [hne, hlt, hxney]
    · have hylong : 9 ≤ y.length := by omega
      intro a b
      rw [body_of_long x hxlong, body_of_long y hylong]
      simp only [List.append_assoc]
      rw [← List.append_assoc (x.take 8) [9] (body (x.drop 8) ++ a)]
      rw [← List.append_assoc (y.take 8) [9] (body (y.drop 8) ++ b)]
      have hlen1 : (x.take 8 ++ [9]).length = 9 := by simp [Nat.min_eq_left (by omega : 8 ≤ x.length)]
      have hlen2 : (y.take 8 ++ [9]).length = 9 := by simp [Nat.min_eq_left (by omega : 8 ≤ y.length)]
      have happ := append_le_append_eq_len (x.take 8 ++ [9]) (y.take 8 ++ [9])
          (by rw [hlen1, hlen2]) (body (x.drop 8) ++ a) (body (y.drop 8) ++ b)
      rw [happ]
      have hblocklt : x.take 8 ++ [9] < y.take 8 ++ [9] ↔ x.take 8 < y.take 8 := by
        have h := append_lt_append_eq_len (x.take 8) (y.take 8)
          (by simp [Nat.min_eq_left (by omega : 8 ≤ x.length), Nat.min_eq_left (by omega : 8 ≤ y.length)])
            ([9] : Bytes) [9]
        rw [h]
        simp
      have hblockeq : x.take 8 ++ [9] = y.take 8 ++ [9] ↔ x.take 8 = y.take 8 := by
        constructor
        · intro h
          have h' := congrArg (fun l : Bytes => l.take 8) h
          simpa [List.take_append, List.take_take,
                 Nat.min_eq_left (by omega : 8 ≤ x.length),
                 Nat.min_eq_left (by omega : 8 ≤ y.length)] using h'
        · intro h
          rw [h]
      rw [hblocklt, hblockeq]
      rw [body_append_le_iff (x.drop 8) (y.drop 8) a b]
      constructor
      · intro h
        rcases h with hlt8 | ⟨heq8, hrest⟩
        · exact Or.inl ((long_lt_of_take8 x y hxlong hylong).mpr (Or.inl hlt8))
        · rcases hrest with hdltd | ⟨hdeq, ha⟩
          · exact Or.inl ((long_lt_of_take8 x y hxlong hylong).mpr (Or.inr ⟨heq8, hdltd⟩))
          · exact Or.inr ⟨(long_eq_of_take8 x y hxlong hylong).mpr ⟨heq8, hdeq⟩, ha⟩
      · intro h
        rcases h with hlt | ⟨heq, ha⟩
        · have htake := (long_lt_of_take8 x y hxlong hylong).mp hlt
          rcases htake with hlt8 | ⟨heq8, hdlt⟩
          · exact Or.inl hlt8
          · exact Or.inr ⟨heq8, Or.inl hdlt⟩
        · have heq8 := (long_eq_of_take8 x y hxlong hylong).mp heq
          exact Or.inr ⟨heq8.1, Or.inr ⟨heq8.2, ha⟩⟩
termination_by x y => (x.length, y.length)
decreasing_by
  all_goals
    simp only [List.length_drop]
    omega

theorem encode_append_le_iff (x y : Bytes) (a b : List UInt8) :
    encode x ++ a ≤ encode y ++ b ↔ x < y ∨ (x = y ∧ a ≤ b) := by
  change 2 :: (body x ++ a) ≤ 2 :: (body y ++ b) ↔ _
  rw [List.cons_le_cons_iff]
  rw [body_append_le_iff]
  simp

end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeysCommon
open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

theorem groups_short_none (initial : Bool) (l : Bytes) (h : l.length < 9) : groups initial l = none := by
  cases l with
  | nil => simp [groups]
  | cons a l =>
    cases l with
    | nil => simp [groups]
    | cons b l =>
      cases l with
      | nil => simp [groups]
      | cons c l =>
        cases l with
        | nil => simp [groups]
        | cons d l =>
          cases l with
          | nil => simp [groups]
          | cons e l =>
            cases l with
            | nil => simp [groups]
            | cons f l =>
              cases l with
              | nil => simp [groups]
              | cons g l =>
                cases l with
                | nil => simp [groups]
                | cons h8 l =>
                  cases l with
                  | nil => simp [groups]
                  | cons i l =>
                    simp at h
                    omega

theorem groups_cont (initial : Bool) (a b c d e f g h : UInt8) (rest : Bytes) :
    groups initial ([a,b,c,d,e,f,g,h,9] ++ rest) =
      (groups false rest).bind (fun p => some ([a,b,c,d,e,f,g,h] ++ p.1, p.2)) := by
  simp [groups]

theorem groups_body_aux (fuel : Nat) : ∀ (initial : Bool) (s : Bytes), s.length = fuel →
    (initial = false → s ≠ []) → ∀ tail : Bytes, groups initial (body s ++ tail) = some (s, tail) := by
  induction fuel using Nat.strongRecOn with
  | ind fuel ih =>
      intro initial s hlen hne tail
      by_cases hf0 : fuel = 0
      · have hlen0 : s.length = 0 := by omega
        have hs : s = [] := List.length_eq_zero_iff.mp hlen0
        subst s
        have hinit : initial = true := by cases initial <;> simp_all
        simp [body, groups, hinit]
      · cases s with
        | nil =>
          simp at hlen
          omega
        | cons a s =>
          cases s with
          | nil =>
            simp [body, groups]
          | cons b s =>
            cases s with
            | nil =>
              simp [body, groups]
            | cons c s =>
              cases s with
              | nil =>
                simp [body, groups]
              | cons d s =>
                cases s with
                | nil =>
                  simp [body, groups]
                | cons e s =>
                  cases s with
                  | nil =>
                    simp [body, groups]
                  | cons f s =>
                    cases s with
                    | nil =>
                      simp [body, groups]
                    | cons g s =>
                      cases s with
                      | nil =>
                        simp [body, groups]
                      | cons h s =>
                        cases s with
                        | nil =>
                          cases initial <;> simp [body, groups] at hne ⊢
                        | cons i rest =>
                          have htail_lt : (i :: rest).length < fuel := by
                            rw [show (i :: rest).length = rest.length + 1 by simp [Nat.add_assoc]]
                            rw [show (a :: b :: c :: d :: e :: f :: g :: h :: i :: rest).length = rest.length + 9 by simp [Nat.add_assoc]] at hlen
                            omega
                          rw [show body (a :: b :: c :: d :: e :: f :: g :: h :: i :: rest) =
                                [a,b,c,d,e,f,g,h,9] ++ body (i :: rest) by rfl]
                          rw [List.append_assoc]
                          rw [groups_cont]
                          have hrec := ih (i :: rest).length htail_lt false (i :: rest) rfl (by intro hf; simp) tail
                          rw [hrec]
                          simp

theorem encode_append_eq_iff (x y : Bytes) (a b : List UInt8) :
    encode x ++ a = encode y ++ b ↔ x = y ∧ a = b := by
  constructor
  · intro h
    have h1 : encode x ++ a ≤ encode y ++ b := by rw [h]; exact List.le_refl _
    have h2 : encode y ++ b ≤ encode x ++ a := by rw [← h]; exact List.le_refl _
    rw [encode_append_le_iff] at h1 h2
    rcases h1 with hxy | ⟨hxy, hab_le⟩
    · rcases h2 with hyx | ⟨hyx, _⟩
      · exact False.elim ((List.lt_irrefl x) (List.lt_trans hxy hyx))
      · subst y
        exact False.elim ((List.lt_irrefl x) hxy)
    · rcases h2 with hyx | ⟨hyx, hba_le⟩
      · subst y
        exact False.elim ((List.lt_irrefl x) hyx)
      · subst y
        exact ⟨rfl, List.le_antisymm hab_le hba_le⟩
  · intro h
    rcases h with ⟨rfl, rfl⟩
    rfl

theorem encode_append_lt_iff (x y : Bytes) (a b : List UInt8) :
    encode x ++ a < encode y ++ b ↔ x < y ∨ (x = y ∧ a < b) := by
  rw [list_lt_iff_le_ne, encode_append_le_iff]
  constructor
  · intro h
    rcases h.1 with hlt | ⟨rfl, hle⟩
    · exact Or.inl hlt
    · right
      constructor
      · rfl
      · rw [list_lt_iff_le_ne]
        refine ⟨hle, ?_⟩
        intro heq
        apply h.2
        rw [heq]
  · intro h
    rcases h with hlt | ⟨rfl, hlt⟩
    · exact ⟨Or.inl hlt, by
        intro heq
        have heq' := (encode_append_eq_iff x y a b).mp heq
        rcases heq' with ⟨rfl, rfl⟩
        exact False.elim ((List.lt_irrefl x) hlt)⟩
    · exact ⟨Or.inr ⟨rfl, List.le_of_lt hlt⟩, by
        intro heq
        have heq' := (encode_append_eq_iff x x a b).mp heq
        rcases heq' with ⟨_, rfl⟩
        exact False.elim ((List.lt_irrefl a) hlt)⟩

end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeysCommon

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_AcceptedKeyPrefixCanonical

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

private theorem groups_short_none (initial : Bool) (l : Bytes) (h : l.length < 9) : groups initial l = none := by
  cases l with
  | nil => simp [groups]
  | cons a l =>
    cases l with
    | nil => simp [groups]
    | cons b l =>
      cases l with
      | nil => simp [groups]
      | cons c l =>
        cases l with
        | nil => simp [groups]
        | cons d l =>
          cases l with
          | nil => simp [groups]
          | cons e l =>
            cases l with
            | nil => simp [groups]
            | cons f l =>
              cases l with
              | nil => simp [groups]
              | cons g l =>
                cases l with
                | nil => simp [groups]
                | cons h8 l =>
                  cases l with
                  | nil => simp [groups]
                  | cons i l =>
                    simp at h
                    omega

private theorem groups_cont (initial : Bool) (a b c d e f g h : UInt8) (rest : Bytes) :
    groups initial ([a,b,c,d,e,f,g,h,9] ++ rest) =
      (groups false rest).bind (fun p => some ([a,b,c,d,e,f,g,h] ++ p.1, p.2)) := by
  simp [groups]



private theorem body_append8 (block more : Bytes) (hblock : block.length = 8) (hmore : more ≠ []) :
    body (block ++ more) = block ++ [9] ++ body more := by
  rcases List.exists_cons_of_length_eq_add_one (by omega : block.length = 7 + 1) with ⟨a, t, rfl⟩
  simp at hblock
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 6 + 1) with ⟨b, t, rfl⟩
  simp at hblock
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 5 + 1) with ⟨c, t, rfl⟩
  simp at hblock
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 4 + 1) with ⟨d, t, rfl⟩
  simp at hblock
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 3 + 1) with ⟨e, t, rfl⟩
  simp at hblock
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 2 + 1) with ⟨f, t, rfl⟩
  simp at hblock
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 1 + 1) with ⟨g, t, rfl⟩
  simp at hblock
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 0 + 1) with ⟨h, t, rfl⟩
  simp at hblock
  have ht : t = [] := by omega
  subst t
  cases more with
  | nil => contradiction
  | cons i rest => simp [body]


private theorem body_short (s : Bytes) (h : s.length ≤ 8) :
    body s = s ++ List.replicate (8 - s.length) 0 ++ [s.length.toUInt8] := by
  cases s with
  | nil => simp [body]
  | cons a s =>
    cases s with
    | nil => simp [body]
    | cons b s =>
      cases s with
      | nil => simp [body]
      | cons c s =>
        cases s with
        | nil => simp [body]
        | cons d s =>
          cases s with
          | nil => simp [body]
          | cons e s =>
            cases s with
            | nil => simp [body]
            | cons f s =>
              cases s with
              | nil => simp [body]
              | cons g s =>
                cases s with
                | nil => simp [body]
                | cons h8 tail0 =>
                  have ht : tail0 = [] := by
                    apply List.length_eq_zero_iff.mp
                    simp only [List.length_cons] at h
                    omega
                  subst tail0
                  simp [body]

private theorem groups_canonical_aux (n : Nat) : ∀ (wire : Bytes), wire.length = n →
    ∀ (initial : Bool) s tail, groups initial wire = some (s, tail) →
      wire = body s ++ tail ∧ (initial = false → s ≠ []) := by
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro wire hlen initial s tail hget
      cases wire with
      | nil => simp [groups] at hget
      | cons a wire =>
        cases wire with
        | nil => simp [groups] at hget
        | cons b wire =>
          cases wire with
          | nil => simp [groups] at hget
          | cons c wire =>
            cases wire with
            | nil => simp [groups] at hget
            | cons d wire =>
              cases wire with
              | nil => simp [groups] at hget
              | cons e wire =>
                cases wire with
                | nil => simp [groups] at hget
                | cons f wire =>
                  cases wire with
                  | nil => simp [groups] at hget
                  | cons g wire =>
                    cases wire with
                    | nil => simp [groups] at hget
                    | cons h wire =>
                      cases wire with
                      | nil => simp [groups] at hget
                      | cons flag rest =>
                        simp only [List.length_cons] at hlen
                        have hrest_lt : rest.length < n := by omega
                        rw [groups] at hget
                        by_cases hflag9 : (flag == 9) = true
                        · rw [if_pos hflag9] at hget
                          cases hg : groups false rest with
                          | none => simp [hg] at hget
                          | some p =>
                              rcases p with ⟨more, tail2⟩
                              have hrec := ih rest.length hrest_lt rest rfl false more tail2 hg
                              rcases hrec with ⟨hrest_eq, hmorene⟩
                              simp [hg] at hget
                              rcases hget with ⟨hs, ht⟩
                              subst s
                              subst tail
                              constructor
                              · rw [hrest_eq]
                                have hf : flag = 9 := beq_iff_eq.mp hflag9
                                rw [hf]
                                cases more with
                                | nil => exact (hmorene rfl rfl).elim
                                | cons i rest =>
                                    simp [body, List.append_assoc]
                              · intro hi
                                simp
                        · rw [if_neg hflag9] at hget
                          by_cases hcond : flag.toNat > 8 || (flag == 0 && !initial) || !(([a,b,c,d,e,f,g,h] : Bytes).drop flag.toNat).all (· == 0)
                          · rw [if_pos hcond] at hget
                            simp at hget
                          · rw [if_neg hcond] at hget
                            have hle8 : flag.toNat ≤ 8 := by
                              by_cases hle : flag.toNat ≤ 8
                              · exact hle
                              · exfalso
                                apply hcond
                                simp [Nat.lt_of_not_ge hle]
                            have hzero : (flag == 0) → initial = true := by
                              intro hf
                              cases initial <;> simp_all
                            have hpad : (([a,b,c,d,e,f,g,h] : Bytes).drop flag.toNat).all (· == 0) = true := by
                              by_cases hp : (([a,b,c,d,e,f,g,h] : Bytes).drop flag.toNat).all (· == 0) = true
                              · exact hp
                              · exfalso
                                apply hcond
                                simp [hp]
                            simp at hget
                            rcases hget with ⟨hs, ht⟩
                            subst s
                            subst tail
                            let k := flag.toNat
                            let block : Bytes := [a,b,c,d,e,f,g,h]
                            let pad := block.drop k
                            have hpad' : pad.all (· == 0) = true := by simpa [pad, block, k] using hpad
                            have hpadLen : pad.length = 8 - k := by simp [pad, block, List.length_drop, k]
                            have hpadEq : pad = List.replicate (8 - k) 0 := by
                              have hall : ∀ x ∈ pad, x = 0 := by
                                intro x hx
                                have hx' := (List.all_eq_true.mp hpad') x hx
                                exact beq_iff_eq.mp hx'
                              rw [← hpadLen]
                              exact List.eq_replicate_of_mem hall
                            have htakeLen : (block.take k).length = k := by
                              have hblockLen : block.length = 8 := by simp [block]
                              rw [List.length_take, hblockLen, Nat.min_eq_left hle8]
                            have hflagEq : k.toUInt8 = flag := by
                              rw [← UInt8.toNat_inj]
                              simp [k]
                            change a :: b :: c :: d :: e :: f :: g :: h :: flag :: rest = body (block.take k) ++ rest ∧ (initial = false → block.take k ≠ [])
                            constructor
                            · rw [body_short (block.take k) (by omega)]
                              rw [htakeLen, hflagEq]
                              rw [← hpadEq]
                              rw [List.take_append_drop]
                              rfl
                            · intro hi
                              by_cases hk0 : k = 0
                              · have hf0 : flag = 0 := by
                                  rw [← hflagEq]
                                  simp [hk0]
                                have hinitTrue := hzero (by simp [hf0])
                                exfalso
                                cases initial <;> simp_all
                              · intro he
                                have : k = 0 := by
                                  have hh := congrArg List.length he
                                  simpa [htakeLen] using hh
                                exact hk0 this

theorem sound : AcceptedKeyPrefixCanonical.Goal := by
  intro wire s tail h
  cases wire with
  | nil => simp [decode] at h
  | cons tag rest =>
      by_cases ht : (tag == 2) = true
      · have htag : tag = 2 := beq_iff_eq.mp ht
        subst tag
        simp [decode] at h
        have hc := groups_canonical_aux rest.length rest rfl true s tail h
        rcases hc with ⟨hw, _⟩
        simp [encode, hw]
      · have hne : tag ≠ 2 := by intro he; exact ht (by simp [he])
        simp [decode, hne] at h
end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_AcceptedKeyPrefixCanonical

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeyOrderEmbedding
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeysCommon (encode_append_eq_iff encode_append_lt_iff)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas



theorem sound : BinaryKeyOrderEmbedding.Goal := by
  intro a b
  have h := encode_append_lt_iff a b ([] : List UInt8) []
  simp at h
  exact h

end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeyOrderEmbedding

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeySelfDelimiting
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeysCommon (groups_body_aux groups_cont groups_short_none)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys





theorem sound : BinaryKeySelfDelimiting.Goal := by
  intro s tail
  dsimp [decode, encode]
  exact groups_body_aux s.length true s rfl (by intro h; cases h) tail
end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeySelfDelimiting

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundKeyComponentIdentity
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeysCommon (groups_body_aux groups_cont groups_short_none)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys





example : BinaryKeySelfDelimiting.Goal := by
  intro s tail
  dsimp [decode, encode]
  exact groups_body_aux s.length true s rfl (by intro h; cases h) tail

private theorem decode_encode_append (s : Bytes) (tail : Bytes) :
    decode (encode s ++ tail) = some (s, tail) := by
  dsimp [decode, encode]
  exact groups_body_aux s.length true s rfl (by intro h; cases h) tail

theorem sound : CompoundKeyComponentIdentity.Goal := by
  intro a b
  constructor
  · intro h
    induction a generalizing b with
    | nil =>
        cases b with
        | nil => rfl
        | cons b0 btl =>
            have hlen := congrArg List.length h
            simp [List.flatMap, encode, body] at hlen
    | cons a0 atl ih =>
        cases b with
        | nil =>
            have hlen := congrArg List.length h
            simp [List.flatMap, encode, body] at hlen
        | cons b0 btl =>
            have hdec := congrArg decode h
            simp only [List.flatMap_cons] at hdec
            rw [decode_encode_append, decode_encode_append] at hdec
            have hp : (a0, List.flatMap encode atl) = (b0, List.flatMap encode btl) := Option.some.inj hdec
            have hhead : a0 = b0 := congrArg Prod.fst hp
            have htail : List.flatMap encode atl = List.flatMap encode btl := congrArg Prod.snd hp
            subst b0
            have htail' := ih btl htail
            subst btl
            rfl
  · intro h
    subst b
    rfl
end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundKeyComponentIdentity

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundSuffixCannotReverseKey
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeysCommon (encode_append_eq_iff encode_append_lt_iff)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas



theorem sound : CompoundSuffixCannotReverseKey.Goal := by
  intro a b x y hab
  have h := encode_append_lt_iff a b x y
  rw [h]
  simp [hab]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundSuffixCannotReverseKey

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_EmptyTerminatorOnlyAtStart

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

theorem sound : EmptyTerminatorOnlyAtStart.Goal := by
  intro block rest h
  rcases List.exists_cons_of_length_eq_add_one (by omega : block.length = 7 + 1) with ⟨a, t, rfl⟩
  simp at h
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 6 + 1) with ⟨b, t, rfl⟩
  simp at h
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 5 + 1) with ⟨c, t, rfl⟩
  simp at h
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 4 + 1) with ⟨d, t, rfl⟩
  simp at h
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 3 + 1) with ⟨e, t, rfl⟩
  simp at h
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 2 + 1) with ⟨f, t, rfl⟩
  simp at h
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 1 + 1) with ⟨g, t, rfl⟩
  simp at h
  rcases List.exists_cons_of_length_eq_add_one (by omega : t.length = 0 + 1) with ⟨h8, t, rfl⟩
  simp at h
  have ht : t = [] := by omega
  subst t
  simp [decode, groups, body]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_EmptyTerminatorOnlyAtStart

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_IncompleteFieldIsNotEmpty

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

private theorem groups_short_none (initial : Bool) (l : Bytes) (h : l.length < 9) : groups initial l = none := by
  cases l with
  | nil => simp [groups]
  | cons a l =>
    cases l with
    | nil => simp [groups]
    | cons b l =>
      cases l with
      | nil => simp [groups]
      | cons c l =>
        cases l with
        | nil => simp [groups]
        | cons d l =>
          cases l with
          | nil => simp [groups]
          | cons e l =>
            cases l with
            | nil => simp [groups]
            | cons f l =>
              cases l with
              | nil => simp [groups]
              | cons g l =>
                cases l with
                | nil => simp [groups]
                | cons h8 l =>
                  cases l with
                  | nil => simp [groups]
                  | cons i l =>
                    simp at h
                    omega

private theorem groups_cont (initial : Bool) (a b c d e f g h : UInt8) (rest : Bytes) :
    groups initial ([a,b,c,d,e,f,g,h,9] ++ rest) =
      (groups false rest).bind (fun p => some ([a,b,c,d,e,f,g,h] ++ p.1, p.2)) := by
  simp [groups]

private theorem groups_take_none_aux (fuel : Nat) : ∀ (s : Bytes), s.length = fuel →
    ∀ (initial : Bool) n, n < (body s).length → groups initial ((body s).take n) = none := by
  induction fuel using Nat.strongRecOn with
  | ind fuel ih =>
      intro s hlen initial n hn
      by_cases hf0 : fuel = 0
      · have hlen0 : s.length = 0 := by omega
        have hs : s = [] := List.length_eq_zero_iff.mp hlen0
        subst s
        apply groups_short_none
        have hn9small : n < 9 := by simpa [body] using hn
        rw [List.length_take]
        simpa [body, Nat.min_eq_left (Nat.le_of_lt hn9small)] using hn9small
      · cases s with
        | nil =>
          apply groups_short_none
          simp [body] at hn ⊢
          omega
        | cons a s =>
          cases s with
          | nil =>
            apply groups_short_none
            simp [body] at hn ⊢
            omega
          | cons b s =>
            cases s with
            | nil =>
              apply groups_short_none
              simp [body] at hn ⊢
              omega
            | cons c s =>
              cases s with
              | nil =>
                apply groups_short_none
                simp [body] at hn ⊢
                omega
              | cons d s =>
                cases s with
                | nil =>
                  apply groups_short_none
                  simp [body] at hn ⊢
                  omega
                | cons e s =>
                  cases s with
                  | nil =>
                    apply groups_short_none
                    simp [body] at hn ⊢
                    omega
                  | cons f s =>
                    cases s with
                    | nil =>
                      apply groups_short_none
                      simp [body] at hn ⊢
                      omega
                    | cons g s =>
                      cases s with
                      | nil =>
                        apply groups_short_none
                        simp [body] at hn ⊢
                        omega
                      | cons h s =>
                        cases s with
                        | nil =>
                          apply groups_short_none
                          simp [body] at hn ⊢
                          omega
                        | cons i rest =>
                          have htail_lt : (i :: rest).length < fuel := by
                            rw [show (i :: rest).length = rest.length + 1 by simp [Nat.add_assoc]]
                            rw [show (a :: b :: c :: d :: e :: f :: g :: h :: i :: rest).length = rest.length + 9 by simp [Nat.add_assoc]] at hlen
                            omega
                          simp only [body] at hn ⊢
                          by_cases hn9 : n < 9
                          · apply groups_short_none
                            rw [List.length_take]
                            omega
                          · rw [List.take_append]
                            have hlen9 : ([a,b,c,d,e,f,g,h,9] : Bytes).length = 9 := by simp
                            rw [List.take_of_length_le (by omega : 9 ≤ n)]
                            change groups initial ([a,b,c,d,e,f,g,h,9] ++ List.take (n - 9) (body (i :: rest))) = none
                            rw [groups_cont]
                            have hlt : n - 9 < (body (i :: rest)).length := by
                              simp only [body, List.length_append, List.length_cons] at hn
                              rw [Nat.sub_lt_iff_lt_add (Nat.le_of_not_gt hn9)]
                              simpa [Nat.add_comm] using hn
                            have hrec := ih (i :: rest).length htail_lt (i :: rest) rfl false (n - 9) hlt
                            rw [hrec]
                            simp

theorem sound : IncompleteFieldIsNotEmpty.Goal := by
  intro s n hn
  cases n with
  | zero => simp [decode]
  | succ n' =>
      have hnbody : n' < (body s).length := by
        simpa [encode] using hn
      simp [encode, decode]
      exact groups_take_none_aux s.length s rfl true n' hnbody
end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_IncompleteFieldIsNotEmpty
