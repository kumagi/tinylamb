
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4473991bd0

namespace V1
def SAsc (l : List Nat) : Prop :=
  match l with
  | [] => True
  | [_] => True
  | a :: b :: r => a < b ∧ SAsc (b :: r)

def Asc (l : List Nat) : Prop :=
  match l with
  | [] => True
  | [_] => True
  | a :: b :: r => a ≤ b ∧ Asc (b :: r)

def cumY (ys : List Nat) (i : Nat) : Nat := (ys.take i).sum

def attrib (nlen : Nat) (L : List Nat) (g : Nat) : Option Nat :=
  match L[L.findIdx (g < ·)]? with
  | none => none
  | some e => if g + nlen ≤ e then some (L.findIdx (g < ·)) else none

theorem sasc_tail : ∀ (l : List Nat) (a : Nat), SAsc (a :: l) → SAsc l := by
  intro l a h
  cases l with
  | nil => exact True.intro
  | cons b t => exact h.2

theorem asc_tail : ∀ (l : List Nat) (a : Nat), Asc (a :: l) → Asc l := by
  intro l a h
  cases l with
  | nil => exact True.intro
  | cons b t => exact h.2

theorem sasc_cons_all (a : Nat) :
    ∀ (l : List Nat), (∀ x ∈ l, a < x) → SAsc l → SAsc (a :: l) := by
  intro l hall hs
  cases l with
  | nil => exact True.intro
  | cons b t => exact ⟨hall b (List.mem_cons.mpr (Or.inl rfl)), hs⟩

theorem asc_cons_all_le (a : Nat) :
    ∀ (l : List Nat), (∀ x ∈ l, a ≤ x) → Asc l → Asc (a :: l) := by
  intro l hall hs
  cases l with
  | nil => exact True.intro
  | cons b t => exact ⟨hall b (List.mem_cons.mpr (Or.inl rfl)), hs⟩

theorem sasc_head : ∀ (a : Nat) (l : List Nat), SAsc (a :: l) → ∀ x ∈ l, a < x := by
  intro a l
  induction l generalizing a with
  | nil => intro _ x hx; exact absurd hx List.not_mem_nil
  | cons b t ih =>
    intro h x hx
    have hb : a < b := h.1
    rw [List.mem_cons] at hx
    rcases hx with rfl | hut
    · exact hb
    · have hbx : b < x := ih b h.2 x hut
      omega

theorem asc_head : ∀ (a : Nat) (l : List Nat), Asc (a :: l) → ∀ x ∈ l, a ≤ x := by
  intro a l
  induction l generalizing a with
  | nil => intro _ x hx; exact absurd hx List.not_mem_nil
  | cons b t ih =>
    intro h x hx
    have hb : a ≤ b := h.1
    rw [List.mem_cons] at hx
    rcases hx with rfl | hut
    · exact hb
    · have hbx : b ≤ x := ih b h.2 x hut
      omega

theorem sasc_filter :
    ∀ (l : List Nat), SAsc l → ∀ (p : Nat → Bool), SAsc (l.filter p) := by
  intro l
  induction l with
  | nil => intro _ _; exact True.intro
  | cons a t ih =>
    intro hs p
    cases h : p a with
    | true =>
      rw [List.filter_cons_of_pos h]
      refine sasc_cons_all a (List.filter p t) ?_ (ih (sasc_tail t a hs) p)
      intro x hx
      rw [List.mem_filter] at hx
      exact sasc_head a t hs x hx.1
    | false =>
      rw [List.filter_cons_of_neg (by simpa using h)]
      exact ih (sasc_tail t a hs) p

theorem asc_filter :
    ∀ (l : List Nat), Asc l → ∀ (p : Nat → Bool), Asc (l.filter p) := by
  intro l
  induction l with
  | nil => intro _ _; exact True.intro
  | cons a t ih =>
    intro hs p
    cases h : p a with
    | true =>
      rw [List.filter_cons_of_pos h]
      refine asc_cons_all_le a (List.filter p t) ?_ (ih (asc_tail t a hs) p)
      intro x hx
      rw [List.mem_filter] at hx
      exact asc_head a t hs x hx.1
    | false =>
      rw [List.filter_cons_of_neg (by simpa using h)]
      exact ih (asc_tail t a hs) p

theorem sasc_append_last :
    ∀ (l : List Nat) (a : Nat), SAsc l → (∀ x ∈ l, x < a) → SAsc (l ++ [a]) := by
  intro l
  induction l with
  | nil => intro a _ _; exact True.intro
  | cons b t ih =>
    intro a hs hall
    show SAsc (b :: (t ++ [a]))
    cases t with
    | nil => exact ⟨hall b (List.mem_cons.mpr (Or.inl rfl)), True.intro⟩
    | cons c u =>
      refine ⟨hs.1, ih a hs.2 ?_⟩
      intro x hx
      exact hall x (List.mem_cons.mpr (Or.inr hx))

theorem sasc_range : ∀ (n : Nat), SAsc (List.range n) := by
  intro n
  induction n with
  | zero => exact True.intro
  | succ k ih =>
    rw [List.range_succ]
    refine sasc_append_last (List.range k) k ih ?_
    intro x hx
    rw [List.mem_range] at hx
    exact hx

theorem eq_of_mem_sasc : ∀ (l₁ : List Nat), SAsc l₁ → ∀ (l₂ : List Nat), SAsc l₂ →
    (∀ x, x ∈ l₁ ↔ x ∈ l₂) → l₁ = l₂ := by
  intro l₁
  induction l₁ with
  | nil =>
    intro _ l₂ _ hmem
    cases l₂ with
    | nil => rfl
    | cons b t =>
      exact absurd ((hmem b).mpr (List.mem_cons.mpr (Or.inl rfl))) List.not_mem_nil
  | cons a r ih =>
    intro hs l₂ ht hmem
    cases l₂ with
    | nil =>
      exact absurd ((hmem a).mp (List.mem_cons.mpr (Or.inl rfl))) List.not_mem_nil
    | cons b t =>
      have ha : a ∈ b :: t := (hmem a).mp (List.mem_cons.mpr (Or.inl rfl))
      have hb : b ∈ a :: r := (hmem b).mpr (List.mem_cons.mpr (Or.inl rfl))
      rcases List.mem_cons.mp ha with hab | har
      · have hrest : ∀ x, x ∈ r ↔ x ∈ t := by
          intro x
          constructor
          · intro hx
            have h2 : x ∈ a :: r := List.mem_cons.mpr (Or.inr hx)
            rcases List.mem_cons.mp ((hmem x).mp h2) with hxb | hxt
            · exact absurd (sasc_head a r hs a (hab.symm ▸ (hxb ▸ hx))) (Nat.lt_irrefl _)
            · exact hxt
          · intro hx
            have h2 : x ∈ b :: t := List.mem_cons.mpr (Or.inr hx)
            rcases List.mem_cons.mp ((hmem x).mpr h2) with hxa | hxr
            · exact absurd (hab ▸ (sasc_head b t ht a (hxa ▸ hx))) (Nat.lt_irrefl _)
            · exact hxr
        subst hab
        rw [ih (sasc_tail r _ hs) t (sasc_tail t _ ht) hrest]
      · have hba : b < a := sasc_head b t ht a har
        rcases List.mem_cons.mp hb with hbq | hbr
        · exact absurd (hbq ▸ hba) (Nat.lt_irrefl _)
        · have h2 : a < b := sasc_head a r hs b hbr
          omega

theorem and_true {p q : Bool} (h : (p && q) = true) : p = true ∧ q = true := by
  cases p <;> cases q <;> simp_all

theorem and_intro {p q : Bool} (hp : p = true) (hq : q = true) : (p && q) = true := by
  cases p <;> cases q <;> simp_all

theorem nonempty_mem :
    ∀ (l : List α), l.isEmpty = false → ∃ x, x ∈ l := by
  intro l hl
  cases l with
  | nil =>
    exact absurd hl (by simp [List.isEmpty])
  | cons x _ => exact ⟨x, List.mem_cons.mpr (Or.inl rfl)⟩

theorem foldl_add : ∀ (ys : List Nat) (s : Nat), ys.foldl (·+·) s = s + ys.sum := by
  intro ys
  induction ys with
  | nil => intro s; rfl
  | cons y ys ih =>
    intro s
    simp only [List.foldl_cons, List.sum_cons]
    rw [ih (s + y)]
    omega

theorem scanl_get (ys : List Nat) (s i : Nat) (hi : i ≤ ys.length) :
    (ys.scanl (·+·) s)[i]? = some (s + (ys.take i).sum) := by
  rw [List.getElem?_scanl, ite_eq_left hi, foldl_add]

theorem cumY_cons (y : Nat) (ys : List Nat) (j : Nat) :
    cumY (y :: ys) (j + 1) = y + cumY ys j := by
  rw [cumY, cumY, show ((y :: ys).take (j + 1)) = y :: ys.take j from rfl, List.sum_cons]

theorem cumY_succ :
    ∀ (ys : List Nat) (i : Nat), i < ys.length → cumY ys (i + 1) = cumY ys i + ys[i]! := by
  intro ys
  induction ys with
  | nil => intro i hi; exact absurd hi (by simp)
  | cons y t ih =>
    intro i hi
    cases i with
    | zero =>
      have he1 : cumY (y :: t) 1 = y + cumY t 0 := cumY_cons y t 0
      have he2 : cumY (y :: t) 0 = 0 := rfl
      have he3 : (y :: t)[0]! = y := rfl
      have he4 : cumY t 0 = 0 := rfl
      rw [he1, he2, he3, he4]
      omega
    | succ j =>
      have hlt : j < t.length := by simpa using hi
      have hrec : cumY t (j + 1) = cumY t j + t[j]! := ih j hlt
      have he1 : cumY (y :: t) (j + 1 + 1) = y + cumY t (j + 1) := cumY_cons y t (j + 1)
      have he2 : cumY (y :: t) (j + 1) = y + cumY t j := cumY_cons y t j
      have he3 : (y :: t)[j + 1]! = t[j]! := rfl
      rw [he1, he2, he3, hrec]
      omega

theorem cumY_mono :
    ∀ (ys : List Nat) (j i : Nat), j ≤ i → cumY ys j ≤ cumY ys i := by
  intro ys
  induction ys with
  | nil => intro j i _; cases j <;> cases i <;> exact Nat.le_refl _
  | cons y t ih =>
    intro j i hij
    show cumY (y :: t) j ≤ cumY (y :: t) i
    cases j with
    | zero =>
      cases i with
      | zero => exact Nat.le_refl _
      | succ k =>
        rw [show cumY (y :: t) 0 = 0 from rfl, cumY_cons]
        exact Nat.zero_le _
    | succ k =>
      cases i with
      | zero => exact absurd hij (by omega)
      | succ l =>
        rw [cumY_cons, cumY_cons]
        exact Nat.add_le_add_left (ih k l (by omega)) _

theorem cumY_last (ys : List Nat) : cumY ys ys.length = ys.sum := by
  rw [cumY, List.take_length]

theorem get!? {α : Type} [Inhabited α] :
    ∀ (l : List α) (i : Nat) (a : α), l[i]? = some a → l[i]! = a := by
  intro l
  induction l with
  | nil => intro i a h; exact absurd h (by cases i <;> simp_all)
  | cons b t ih =>
    intro i a h
    cases i with
    | zero => cases h; exact rfl
    | succ j =>
      have h1 : (b :: t)[j + 1]? = t[j]? := rfl
      have h2 : (b :: t)[j + 1]! = t[j]! := rfl
      have h3 : t[j]! = a := ih j a (h1 ▸ h)
      rw [h2, h3]

theorem drop_append_le' :
    ∀ (a b : List α) (n : Nat), n ≤ a.length → (a ++ b).drop n = a.drop n ++ b := by
  intro a
  induction a with
  | nil =>
    intro b n hn
    have h0 : ([] : List α).length = 0 := rfl
    rw [h0] at hn
    have hn0 : n = 0 := by omega
    subst hn0
    exact rfl
  | cons c t ih =>
    intro b n hn
    cases n with
    | zero => exact rfl
    | succ m =>
      have h1 : ((c :: t) ++ b).drop (m + 1) = (t ++ b).drop m := rfl
      have h2 : List.drop (m + 1) (c :: t) ++ b = List.drop m t ++ b := rfl
      have hl : (c :: t).length = t.length + 1 := rfl
      rw [hl] at hn
      rw [h1, ih b m (by omega), h2]

theorem findIdx_intro (g : Nat) :
    ∀ (l : List Nat) (i : Nat), i < l.length → decide (g < l[i]!) = true →
      (∀ j < i, decide (g < l[j]!) = false) → l.findIdx (g < ·) = i := by
  intro l
  induction l with
  | nil => intro i hi _ _; exact absurd hi (by simp)
  | cons a t ih =>
    intro i hi hval hmin
    rw [List.findIdx_cons]
    split <;> rename_i hc
    · cases i with
      | zero => rfl
      | succ k =>
        exfalso
        have h0 := hmin 0 (by omega)
        rw [show (a :: t)[0]! = a from rfl] at h0
        exact absurd hc (by simpa using h0)
    · cases i with
      | zero =>
        rw [show (a :: t)[0]! = a from rfl] at hval
        exact absurd hval hc
      | succ k =>
        have hk : List.findIdx (g < ·) t = k := by
          refine ih k (by simpa using hi) ?_ ?_
          · rw [← show (a :: t)[k + 1]! = t[k]! from rfl]
            exact hval
          · intro j hj
            rw [← show (a :: t)[j + 1]! = t[j]! from rfl]
            exact hmin (j + 1) (by omega)
        rw [hk]

theorem findIdx_elim (g : Nat) :
    ∀ (l : List Nat) (i : Nat), l.findIdx (g < ·) = i → i < l.length →
      decide (g < l[i]!) = true ∧ ∀ j < i, decide (g < l[j]!) = false := by
  intro l
  induction l with
  | nil => intro i hi hlen; exact absurd hlen (by simp)
  | cons a t ih =>
    intro i hi hlen
    rw [List.findIdx_cons] at hi
    split at hi <;> rename_i hc
    · subst hi
      constructor
      · rw [show (a :: t)[0]! = a from rfl]
        exact hc
      · intro j hj
        omega
    · cases i with
      | zero => exact absurd hi (by simp)
      | succ k =>
        have hkk : List.findIdx (g < ·) t = k := Nat.succ.inj hi
        have hlt : k < t.length := by simpa using hlen
        obtain ⟨hva, hm⟩ := ih k hkk hlt
        constructor
        · rw [show (a :: t)[k + 1]! = t[k]! from rfl]
          exact hva
        · intro j hj
          cases j with
          | zero =>
            rw [show (a :: t)[0]! = a from rfl]
            exact (by simpa using hc)
          | succ m =>
            rw [show (a :: t)[m + 1]! = t[m]! from rfl]
            exact hm m (by omega)

theorem fmono (l : List Nat) (g₁ g₂ i₁ i₂ : Nat) (hgle : g₁ ≤ g₂)
    (h₁ : l.findIdx (g₁ < ·) = i₁) (hlt₁ : i₁ < l.length)
    (h₂ : l.findIdx (g₂ < ·) = i₂) (hlt₂ : i₂ < l.length) : i₁ ≤ i₂ := by
  by_cases h : i₁ ≤ i₂
  · exact h
  · have h2v : decide (g₂ < l[i₂]!) = true := (findIdx_elim g₂ l i₂ h₂ hlt₂).1
    have h1m : decide (g₁ < l[i₂]!) = false := (findIdx_elim g₁ l i₁ h₁ hlt₁).2 i₂ (by omega)
    have hv₂ : g₂ < l[i₂]! := of_decide_eq_true h2v
    have h1n : ¬ g₁ < l[i₂]! := of_decide_eq_false h1m
    have hb : g₁ < l[i₂]! := by omega
    exact absurd hb h1n

theorem attrib_spec (nlen : Nat) (L : List Nat) (g x : Nat) :
    attrib nlen L g = some x ↔
      ∃ e, L[L.findIdx (g < ·)]? = some e ∧ g + nlen ≤ e ∧ x = L.findIdx (g < ·) := by
  have hdef : attrib nlen L g =
      (match L[L.findIdx (g < ·)]? with
        | none => none
        | some e => if g + nlen ≤ e then some (L.findIdx (g < ·)) else none) := rfl
  cases h : L[L.findIdx (g < ·)]? with
  | none =>
    constructor
    · intro hx
      rw [hdef, h] at hx
      simp at hx
    · intro ⟨e, h1, _, _⟩
      exact absurd h1 (by simp)
  | some e =>
    have h2 : attrib nlen L g =
        (if g + nlen ≤ e then some (L.findIdx (g < ·)) else none) := by
      rw [hdef, h]
    constructor
    · intro hx
      rw [h2] at hx
      by_cases hle : g + nlen ≤ e
      · rw [if_pos hle] at hx
        exact ⟨e, rfl, hle, (Option.some.inj hx).symm⟩
      · rw [if_neg hle] at hx
        exact absurd hx (by simp)
    · intro ⟨e', h1, hle, hx⟩
      have he : e = e' := Option.some.inj h1
      subst he
      rw [h2, hx]
      exact if_pos hle

theorem attrib_mono (nlen : Nat) (L : List Nat) (g₁ g₂ i₁ i₂ : Nat) (hgle : g₁ ≤ g₂)
    (h₁ : attrib nlen L g₁ = some i₁) (h₂ : attrib nlen L g₂ = some i₂) : i₁ ≤ i₂ := by
  rw [attrib_spec] at h₁ h₂
  obtain ⟨e₁, hge₁, _, hi₁⟩ := h₁
  obtain ⟨e₂, hge₂, _, hi₂⟩ := h₂
  obtain ⟨hlt₁, _⟩ := List.getElem?_eq_some_iff.mp hge₁
  obtain ⟨hlt₂, _⟩ := List.getElem?_eq_some_iff.mp hge₂
  have hb₁ : i₁ < L.length := hi₁.symm ▸ hlt₁
  have hb₂ : i₂ < L.length := hi₂.symm ▸ hlt₂
  exact fmono L g₁ g₂ i₁ i₂ hgle hi₁.symm hb₁ hi₂.symm hb₂

theorem asc_attrib (nlen : Nat) (L : List Nat) :
    ∀ (l : List Nat), SAsc l → Asc (l.filterMap (attrib nlen L)) := by
  intro l
  induction l with
  | nil => intro _; exact True.intro
  | cons a t ih =>
    intro hs
    rw [List.filterMap_cons]
    cases hfa : attrib nlen L a with
    | none => exact ih (sasc_tail t a hs)
    | some i =>
      refine asc_cons_all_le i _ ?_ (ih (sasc_tail t a hs))
      intro y hy
      obtain ⟨g, hg, hgy⟩ := List.mem_filterMap.mp hy
      refine attrib_mono nlen L a g i y ?_ hfa hgy
      have hlt := sasc_head a t hs g hg
      omega

theorem natbeq : ∀ a : Nat, (a == a) = true := by
  intro a
  induction a with
  | zero => rfl
  | succ m ih => exact ih

theorem len_filter_le (p : Nat → Bool) (l : List Nat) :
    (l.filter p).length ≤ l.length := by
  induction l with
  | nil => exact Nat.zero_le _
  | cons a t ih =>
    cases h : p a with
    | false =>
      rw [List.filter_cons_of_neg (by simpa using h)]
      have hl : (a :: t).length = t.length + 1 := rfl
      omega
    | true =>
      rw [List.filter_cons_of_pos h]
      have hl1 : (a :: List.filter p t).length = (List.filter p t).length + 1 := rfl
      have hl2 : (a :: t).length = t.length + 1 := rfl
      omega

theorem asc_eraseDups_aux : ∀ (n : Nat) (l : List Nat), l.length ≤ n →
    Asc l → SAsc (l.eraseDups) := by
  intro n
  induction n with
  | zero =>
    intro l hle _
    cases l with
    | nil => exact True.intro
    | cons a t =>
      exact absurd hle (by rw [List.length_cons]; omega)
  | succ k ih =>
    intro l hle ha
    cases l with
    | nil => exact True.intro
    | cons a t =>
      cases t with
      | nil => exact True.intro
      | cons b r =>
        rw [List.eraseDups_cons]
        refine sasc_cons_all a _ ?_ (ih (List.filter (fun y => !y == a) (b :: r)) ?_ ?_)
        · intro x hx
          rw [List.mem_eraseDups] at hx
          rw [List.mem_filter] at hx
          have hle' : a ≤ x := asc_head a (b :: r) ha x hx.1
          have hne : x ≠ a := by
            intro he
            rw [he] at hx
            have h2 : (a == a) = true := natbeq a
            have h3 : !(a == a) = true := hx.2
            rw [h2] at h3
            exact absurd h3 (by decide)
          omega
        · have hlen : (List.filter (fun y => !y == a) (b :: r)).length ≤ (b :: r).length :=
            len_filter_le (fun y => !y == a) (b :: r)
          have h2 : (a :: (b :: r)).length ≤ k + 1 := hle
          rw [List.length_cons, Nat.succ_le_succ_iff] at h2
          exact Nat.le_trans hlen h2
        · exact asc_filter (b :: r) (asc_tail (b :: r) a ha) (fun y => !y == a)

theorem asc_eraseDups (l : List Nat) (ha : Asc l) : SAsc (l.eraseDups) :=
  asc_eraseDups_aux l.length l (Nat.le_refl _) ha

theorem zipIdx_cons_k {α : Type} (x : α) (xs : List α) (k : Nat) :
    (x :: xs).zipIdx k = (x, k) :: xs.zipIdx (k + 1) := rfl

theorem zipIdx_mem_get {α : Type} [Inhabited α] :
    ∀ (xs : List α) (i k : Nat), i < xs.length → (xs[i]!, k + i) ∈ xs.zipIdx k := by
  intro xs
  induction xs with
  | nil => intro i k hi; exact absurd hi (by simp)
  | cons a t ih =>
    intro i k hi
    cases i with
    | zero =>
      rw [zipIdx_cons_k, Nat.add_zero]
      exact List.mem_cons.mpr (Or.inl rfl)
    | succ j =>
      have hlt : j < t.length := by simpa using hi
      rw [zipIdx_cons_k]
      rw [show k + (j + 1) = (k + 1) + j from by omega]
      refine List.Mem.tail _ (ih j (k + 1) hlt)

theorem filterMap_congr {α β : Type} {f g : α → Option β} (l : List α)
    (h : ∀ a ∈ l, f a = g a) : l.filterMap f = l.filterMap g := by
  induction l with
  | nil => rfl
  | cons a t ih =>
    rw [List.filterMap_cons, List.filterMap_cons, h a (List.mem_cons.mpr (Or.inl rfl))]
    rw [ih (fun x hx => h x (List.mem_cons.mpr (Or.inr hx)))]

theorem obind_cases (x : Option Nat) (f : Nat → Option Nat) :
    Option.bind x f = (match x with
      | none => none
      | some a => f a) := by
  cases x with
  | none => rfl
  | some a => rfl

theorem do_eq (L : List Nat) (nlen pos : Nat) :
    ((do
      let i := L.findIdx (pos < ·)
      let e ← L[i]?
      if pos + nlen ≤ e then some i else none) : Option Nat) = attrib nlen L pos := by
  have h1 : ((do
      let i := L.findIdx (pos < ·)
      let e ← L[i]?
      if pos + nlen ≤ e then some i else none) : Option Nat) =
      Option.bind L[L.findIdx (pos < ·)]? (fun e =>
        if pos + nlen ≤ e then some (L.findIdx (pos < ·)) else none) := rfl
  have h2 : attrib nlen L pos = Option.bind L[L.findIdx (pos < ·)]? (fun e =>
      if pos + nlen ≤ e then some (L.findIdx (pos < ·)) else none) := by
    unfold attrib
    exact (obind_cases _ _).symm
  rw [h1, h2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4473991bd0
