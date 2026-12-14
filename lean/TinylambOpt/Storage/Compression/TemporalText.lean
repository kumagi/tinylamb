import TinylambOpt.Storage.Compression.Text

/-!
# Fixed-layout ASCII temporal text compression (`YYYY-MM-DD HH:MM:SS+00`)

This module models bijective 47-bit integer packing for 22-byte ASCII UTC
timestamp strings (`YYYY-MM-DD HH:MM:SS+00`), preserving exact byte spelling
including leading zeros and binary collation order (C++ backing:
`table/tlcs_compression.hpp`, `table/tlcs_file.hpp`).

Proved soundness, order-preservation, and layout invariants (11 theorems):
- Bijection & collation: `sound_LexicalInverse`, `sound_CodeDomain`,
  `sound_LexicalOrder`, `sound_RangeScan`.
- 47-bit packed access & framing: `sound_PackedSeek`, `sound_FixedWidthCharge`,
  `sound_AlignedAppend`.
- Mixed-spelling exceptions & date factoring: `sound_MixedSpelling`,
  `sound_ExceptionCharge`, `sound_SharedDay`, `sound_CrossColumnDate`.

Refuted strawman (1 theorem):
- `refutation_DiscardSuffix` — dropping the 3-byte UTC suffix does not preserve
  arbitrary non-`+00` suffixes.
-/

namespace TinylambOpt.Storage.Compression.TemporalText

open TinylambOpt.Storage.Compression.Helpers
open TinylambOpt.Storage.Compression.Wire
open TinylambOpt.Storage.Compression.Text (Words raw)

/-! ## Codec definitions -/

def layout : List (Option Nat) :=
  [none, none, none, none, some 45, none, none, some 45, none, none, some 32,
   none, none, some 58, none, none, some 58, none, none, some 43, some 48, some 48]

def digits : List (Option Nat) → Bytes → Option (List Nat)
  | [], [] => some []
  | none :: fmt, b :: bs => if 48 ≤ b && b ≤ 57 then (digits fmt bs).map ((b - 48) :: ·) else none
  | some t :: fmt, b :: bs => if t == b then digits fmt bs else none
  | _, _ => none

def value (ds : List Nat) := ds.foldl (fun n d => 10 * n + d) 0
def code (s : Bytes) := (digits layout s).map value

def paint : List (Option Nat) → List Nat → Bytes
  | [], _ => []
  | some t :: fmt, ds => t :: paint fmt ds
  | none :: fmt, d :: ds => (48 + d) :: paint fmt ds
  | none :: _, [] => []

def spell (v : Nat) := paint layout ((List.range 14).reverse.map (fun i => v / 10 ^ i % 10))
def stream (ws : Words) := (ws.mapM code).map (pack 47)
def extract (bs : Bytes) (i : Nat) := spell (takeAt bs 47 i)
def exceptions (ws : Words) := ws.zipIdx.filter (fun (w, _) => (code w).isNone)
def masked (ws : Words) := pack 47 (ws.map (fun w => (code w).getD 0))
def exceptionBody (ws : Words) := (exceptions ws).flatMap (fun (w, i) => uleb i ++ uleb w.length ++ w)

/-! ## Goal specifications -/

/-- Spelling back a recognized timestamp code recovers the exact original 22 bytes. -/
def LexicalInverse.Goal : Prop := ∀ w v, code w = some v → spell v = w

/-- The codomain of `code` is exactly `[0, 10^14)`, fitting inside 47 bits. -/
def CodeDomain.Goal : Prop := ∀ v, (∃ w, code w = some v) ↔ v < 10 ^ 14

/-- Binary lexicographic order on recognized timestamp strings matches numeric code order. -/
def LexicalOrder.Goal : Prop := ∀ a b x y, code a = some x → code b = some y →
  (a < b ↔ x < y)

/-- Point lookup from a 47-bit packed block recovers row `i` using only adjacent bytes. -/
def PackedSeek.Goal : Prop := ∀ ws bs i, stream ws = some bs → i < ws.length →
  some (extract bs i) = ws[i]?

/-- Raw TLCS size is `26 * n` bytes while the 47-bit packed stream is `byteCount (47 * n)`. -/
def FixedWidthCharge.Goal : Prop := ∀ ws bs, stream ws = some bs →
  raw ws = 26 * ws.length ∧ bs.length = byteCount (47 * ws.length)

/-- Concatenating two blocks whose prefix row count is a multiple of 8 requires no repacking. -/
def AlignedAppend.Goal : Prop := ∀ a b first second, a.length % 8 = 0 →
  stream a = some first → stream b = some second → stream (a ++ b) = some (first ++ second)

/-- Mixed blocks storing non-conforming rows in an exception table round-trip every row. -/
def MixedSpelling.Goal : Prop := ∀ ws i, i < ws.length →
  let ex := (exceptions ws).find? (fun e => e.2 == i)
  (ex.map Prod.fst).getD (extract (masked ws) i) = ws[i]?.getD []

/-- Exact byte charge comparison for masked 47-bit packing plus sparse non-conforming exceptions. -/
def ExceptionCharge.Goal : Prop := ∀ ws h,
  (h + (masked ws).length + (exceptionBody ws).length < raw ws ↔
    h + byteCount (47 * ws.length) +
      ((exceptions ws).map (fun (w, i) => ubytes i + ubytes w.length + w.length)).sum < raw ws)

/-- Factoring a shared day prefix lets the 6-digit time-of-day pack in 20 bits per row. -/
def SharedDay.Goal : Prop := ∀ (ws : Words) vs day, ws.mapM code = some vs →
  (∀ x ∈ vs, x / 10 ^ 6 = day) →
  let bs := pack 20 (vs.map (· % 10 ^ 6))
  (List.range vs.length).map (fun i => spell (day * 10 ^ 6 + takeAt bs 20 i)) = ws

/-- Sharing the date prefix across timestamp columns reconstructs the second column losslessly. -/
def CrossColumnDate.Goal : Prop := ∀ (a b : Words) xs ys, a.mapM code = some xs → b.mapM code = some ys →
  xs.map (· / 10 ^ 6) = ys.map (· / 10 ^ 6) →
  xs.zipWith (fun x y => spell ((x / 10 ^ 6) * 10 ^ 6 + y % 10 ^ 6)) ys = b

/-- Pushing a string range filter onto the integer codes preserves matching rows and order. -/
def RangeScan.Goal : Prop := ∀ lo hi l h (ws : Words) (vs : List Nat), code lo = some l → code hi = some h →
  ws.mapM code = some vs →
  ws.filter (fun w => lo ≤ w && w < hi) = (vs.filter (fun v => l ≤ v && v < h)).map spell

/-- Strawman hypothesis: replacing the 3-byte UTC suffix leaves the original spelling unchanged. -/
def DiscardSuffix.Goal : Prop := ∀ x (off : Bytes), x < 10 ^ 14 → off.length = 3 →
  (spell x).take 19 ++ off = spell x

/-! ## Private ASCII parser and decimal-value helpers -/

private theorem digits_spec (fmt : List (Option Nat)) (s : Bytes) (ds : List Nat)
    (h : digits fmt s = some ds) :
    s.length = fmt.length ∧ ds.length = (fmt.filter (fun x => x.isNone)).length ∧
      ∀ d ∈ ds, d < 10 := by
  induction fmt generalizing s ds with
  | nil =>
      cases s with
      | nil =>
          simp [digits] at h
          subst ds
          simp
      | cons b bs => simp [digits] at h
  | cons f fmt ih =>
      cases s with
      | nil => simp [digits] at h
      | cons b bs =>
          cases f with
          | none =>
              simp [digits] at h
              rcases h with ⟨hcond, ds', hd, rfl⟩
              have ih' := ih bs ds' hd
              simp only [List.length_cons, List.filter_cons, Option.isNone_none, ite_true]
              constructor
              · omega
              constructor
              · omega
              · intro d hdmem
                simp only [List.mem_cons] at hdmem
                rcases hdmem with rfl | hdmem
                · omega
                · exact ih'.2.2 d hdmem
          | some t =>
              simp [digits] at h
              rcases h with ⟨ht, hd⟩
              have ih' := ih bs ds hd
              simpa [Option.isNone_some] using ih'

private theorem digits_inj (fmt : List (Option Nat)) :
    ∀ s₁ s₂ ds, digits fmt s₁ = some ds → digits fmt s₂ = some ds → s₁ = s₂ := by
  induction fmt with
  | nil =>
      intro s₁ s₂ ds h₁ h₂
      cases s₁ <;> cases s₂ <;> simp [digits] at h₁ h₂ ⊢
  | cons f fmt ih =>
      intro s₁ s₂ ds h₁ h₂
      cases s₁ with
      | nil => simp [digits] at h₁
      | cons b₁ bs₁ =>
          cases s₂ with
          | nil => simp [digits] at h₂
          | cons b₂ bs₂ =>
              cases f with
              | none =>
                  simp [digits] at h₁ h₂
                  rcases h₁ with ⟨hb₁, ds₁, hd₁, heq₁⟩
                  rcases h₂ with ⟨hb₂, ds₂, hd₂, heq₂⟩
                  have hhead : b₁ - 48 = b₂ - 48 := by
                    have := congrArg List.head? (heq₁.trans heq₂.symm)
                    simpa using this
                  have htail : ds₁ = ds₂ := by
                    have := congrArg List.tail? (heq₁.trans heq₂.symm)
                    simpa using this
                  have hb : b₁ = b₂ := by omega
                  rw [hb, ih bs₁ bs₂ ds₁ hd₁ (by simpa [htail] using hd₂)]
              | some t =>
                  simp [digits] at h₁ h₂
                  rcases h₁ with ⟨hb₁, hd₁⟩
                  rcases h₂ with ⟨hb₂, hd₂⟩
                  rw [← hb₁, ← hb₂]
                  rw [ih bs₁ bs₂ ds hd₁ hd₂]

private theorem digits_paint (fmt : List (Option Nat)) (ds : List Nat)
    (hlen : ds.length = (fmt.filter (fun x => x.isNone)).length)
    (hlt : ∀ d ∈ ds, d < 10) : digits fmt (paint fmt ds) = some ds := by
  induction fmt generalizing ds with
  | nil =>
      have hdnil : ds = [] := List.eq_nil_of_length_eq_zero (by simpa using hlen)
      subst ds
      rfl
  | cons f fmt ih =>
      cases f with
      | none =>
          cases ds with
          | nil => simp at hlen
          | cons d ds' =>
              have ih' : digits fmt (paint fmt ds') = some ds' := by
                apply ih ds'
                · simpa using hlen
                · intro x hx; exact hlt x (by simp [hx])
              simp [digits, paint, ih']
              have hdlt := hlt d (by simp)
              omega
      | some t =>
          simp [digits, paint]
          apply ih ds
          · simpa using hlen
          · exact hlt

private theorem digits_spell (v : Nat) : digits layout (spell v) =
    some ((List.range 14).reverse.map (fun i => v / 10 ^ i % 10)) := by
  unfold spell
  apply digits_paint
  · simp [layout]
  · intro d hdm
    rcases List.mem_map.mp hdm with ⟨i, _, rfl⟩
    exact Nat.mod_lt _ (by decide : 0 < 10)

private theorem valueAux_eq (ds : List Nat) (acc : Nat) :
    ds.foldl (fun n d => 10 * n + d) acc = acc * 10 ^ ds.length + value ds := by
  induction ds generalizing acc with
  | nil =>
      change acc = acc * 1 + 0
      omega
  | cons d ds ih =>
      rw [List.foldl_cons]
      unfold value
      rw [List.foldl_cons]
      change ds.foldl (fun n x => 10 * n + x) (10 * acc + d) =
        acc * 10 ^ (ds.length + 1) + ds.foldl (fun n x => 10 * n + x) (10 * 0 + d)
      simp only [Nat.mul_zero, Nat.zero_add]
      rw [ih (10 * acc + d), ih d]
      rw [Nat.pow_succ']
      simp only [Nat.add_mul, Nat.mul_assoc]
      ac_rfl

private theorem value_cons (d : Nat) (ds : List Nat) :
    value (d :: ds) = d * 10 ^ ds.length + value ds := by
  change ds.foldl (fun n d => 10 * n + d) (10 * 0 + d) = d * 10 ^ ds.length + value ds
  simp only [Nat.mul_zero, Nat.zero_add]
  rw [valueAux_eq]

private theorem value_lt_pow (ds : List Nat) (hlt : ∀ d ∈ ds, d < 10) :
    value ds < 10 ^ ds.length := by
  induction ds with
  | nil => simp [value]
  | cons d ds ih =>
      have hd : d < 10 := hlt d (by simp)
      have hi := ih (fun x hx => hlt x (by simp [hx]))
      rw [value_cons]
      calc
        d * 10 ^ ds.length + value ds < d * 10 ^ ds.length + 10 ^ ds.length :=
          Nat.add_lt_add_left hi _
        _ = (d + 1) * 10 ^ ds.length := by rw [Nat.succ_mul]
        _ ≤ 10 * 10 ^ ds.length := Nat.mul_le_mul_right _ (Nat.succ_le_of_lt hd)
        _ = 10 ^ (ds.length + 1) := by rw [Nat.pow_succ']

private theorem value_rev (ds : List Nat) : value ds = lval ds.reverse := by
  induction ds with
  | nil => rfl
  | cons d ds ih =>
      rw [value_cons, ih]
      rw [List.reverse_cons]
      rw [lval_append_singleton]
      simp only [List.length_reverse]
      ac_rfl

private theorem value_decDigits (v : Nat) (hv : v < 10 ^ 14) :
    value ((List.range 14).reverse.map (fun i => v / 10 ^ i % 10)) = v := by
  rw [value_rev]
  have hrev : ((List.range 14).reverse.map (fun i => v / 10 ^ i % 10)).reverse =
      (List.range 14).map (fun i => v / 10 ^ i % 10) := by
    rw [List.map_reverse, List.reverse_reverse]
  rw [hrev, lval_digits_lt]
  exact Nat.mod_eq_of_lt hv

private theorem value_digits (ds : List Nat) (hlt : ∀ d ∈ ds, d < 10) :
    ((List.range ds.length).reverse.map (fun i => value ds / 10 ^ i % 10)) = ds := by
  let l := ds.reverse
  have hl : ∀ d ∈ l, d < 10 := by
    intro d hd
    exact hlt d (by simpa [l] using hd)
  calc
    (List.range ds.length).reverse.map (fun i => value ds / 10 ^ i % 10)
        = (List.range l.length).reverse.map (fun i => lval l / 10 ^ i % 10) := by
            simp only [l, List.length_reverse]
            congr 2
            funext i
            rw [value_rev]
    _ = (List.range l.length).reverse.map (fun i => l[i]?.getD 0) := by
            apply List.map_congr_left
            intro i hi
            have hiR : i ∈ List.range l.length := by simpa using (List.mem_reverse.mp hi)
            exact lval_digit l hl i (List.mem_range.mp hiR)
    _ = ((List.range l.length).map (fun i => l[i]?.getD 0)).reverse := by
            rw [List.map_reverse]
    _ = l.reverse := by rw [map_range_getD]
    _ = ds := by simp [l]

/-! ## LexicalInverse and CodeDomain -/

theorem sound_LexicalInverse : LexicalInverse.Goal := by
  intro w v hcode
  unfold code at hcode
  cases hdig : digits layout w with
  | none => simp [hdig] at hcode
  | some ds =>
      simp [hdig, Option.some.injEq] at hcode
      subst v
      have hspec := digits_spec layout w ds hdig
      have hlen : ds.length = (layout.filter (fun x => x.isNone)).length := hspec.2.1
      have hcount : (layout.filter (fun x => x.isNone)).length = 14 := by simp [layout]
      have hds14 : ds.length = 14 := hlen.trans hcount
      have hdigit := hspec.2.2
      have hpaint : digits layout (paint layout ds) = some ds :=
        digits_paint layout ds (by simpa [hcount] using hlen) hdigit
      have hw : w = paint layout ds := digits_inj layout w (paint layout ds) ds hdig hpaint
      rw [spell, ← hds14, value_digits ds hdigit, hw]

theorem sound_CodeDomain : CodeDomain.Goal := by
  intro v
  constructor
  · rintro ⟨w, hcode⟩
    unfold code at hcode
    cases hdig : digits layout w with
    | none => simp [hdig] at hcode
    | some ds =>
        simp [hdig, Option.some.injEq] at hcode
        subst v
        have hspec := digits_spec layout w ds hdig
        have hlt := hspec.2.2
        have hpow := value_lt_pow ds hlt
        have h14 : ds.length ≤ 14 := by
          have := hspec.2.1
          simp [layout] at this
          omega
        exact Nat.lt_of_lt_of_le hpow (Nat.pow_le_pow_right (by decide : 0 < 10) h14)
  · intro hv
    refine ⟨spell v, ?_⟩
    unfold code
    rw [digits_spell]
    simp only [Option.map_some]
    rw [value_decDigits v hv]

/-! ## Lexicographic order of the fixed layout -/

private theorem lex_cons_cons (a b : Nat) (l₁ l₂ : List Nat) :
    ((a :: l₁ : List Nat) < (b :: l₂)) ↔ a < b ∨ (a = b ∧ l₁ < l₂) := by
  constructor
  · intro h
    change List.Lex (fun x y : Nat => x < y) (a :: l₁) (b :: l₂) at h
    cases h with
    | rel hlt => exact Or.inl hlt
    | cons hlex => exact Or.inr ⟨rfl, hlex⟩
  · rintro (hlt | ⟨hab, hlex⟩)
    · exact List.Lex.rel hlt
    · subst b
      exact List.Lex.cons hlex

private theorem paint_layout_lex (fmt : List (Option Nat)) (ds es : List Nat)
    (hdl : ds.length = (fmt.filter (fun x => x.isNone)).length)
    (hel : es.length = (fmt.filter (fun x => x.isNone)).length)
    (hdd : ∀ d ∈ ds, d < 10) (hde : ∀ e ∈ es, e < 10) :
    (paint fmt ds < paint fmt es) ↔ ds < es := by
  induction fmt generalizing ds es with
  | nil =>
      have hdn : ds = [] := List.eq_nil_of_length_eq_zero (by simpa using hdl)
      have hen : es = [] := List.eq_nil_of_length_eq_zero (by simpa using hel)
      subst ds
      subst es
      rfl
  | cons f fmt ih =>
      cases f with
      | some t =>
          simp only [paint]
          rw [lex_cons_cons]
          simp at hdl hel ⊢
          exact ih ds es hdl hel hdd hde
      | none =>
          cases ds with
          | nil =>
              simp at hdl
          | cons d ds' =>
              cases es with
              | nil =>
                  simp at hel
              | cons e es' =>
                  simp only [paint]
                  rw [lex_cons_cons, lex_cons_cons]
                  have ih' := ih ds' es' (by simpa using hdl) (by simpa using hel)
                    (fun x hx => hdd x (by simp [hx])) (fun x hx => hde x (by simp [hx]))
                  by_cases hdeq : d = e
                  · subst e
                    simp [ih']
                  · rcases Nat.lt_or_gt_of_ne hdeq with hdlt | hedlt
                    · have hlt : 48 + d < 48 + e := by omega
                      simp [hlt, hdlt, hdeq]
                    · have hlt : ¬ (48 + d < 48 + e) := by omega
                      have hnd : ¬ d < e := by omega
                      simp [hlt, hnd, hdeq]

private theorem value_lt_of_lt_head (d e : Nat) (ds es : List Nat) (hde : d < e)
    (hb : value ds < 10 ^ ds.length) (hlen : ds.length = es.length) :
    value (d :: ds) < value (e :: es) := by
  rw [value_cons, value_cons]
  let p := 10 ^ ds.length
  have hsucc : (d + 1) * p ≤ e * p := Nat.mul_le_mul_right p (Nat.succ_le_of_lt hde)
  have hadd : d * p + p ≤ e * p := by simpa [Nat.succ_mul] using hsucc
  calc
    d * p + value ds < d * p + p := Nat.add_lt_add_left hb _
    _ ≤ e * p := hadd
    _ = e * 10 ^ es.length := by
      change e * 10 ^ ds.length = e * 10 ^ es.length
      rw [hlen]
    _ ≤ e * 10 ^ es.length + value es := Nat.le_add_right _ _

private theorem digits_lex_value (ds es : List Nat) (hlen : ds.length = es.length)
    (hdd : ∀ d ∈ ds, d < 10) (hde : ∀ e ∈ es, e < 10) :
    (ds < es ↔ value ds < value es) := by
  induction ds generalizing es with
  | nil =>
      have hen : es = [] := List.eq_nil_of_length_eq_zero (by simpa using hlen.symm)
      subst es
      simp
  | cons d ds ih =>
      cases es with
      | nil => simp at hlen
      | cons e es =>
          have htail : ds.length = es.length := by simpa using hlen
          have hdd' : ∀ x ∈ ds, x < 10 := fun x hx => hdd x (by simp [hx])
          have hde' : ∀ x ∈ es, x < 10 := fun x hx => hde x (by simp [hx])
          by_cases hdeq : d = e
          · subst e
            constructor
            · intro hlex
              rw [lex_cons_cons] at hlex
              have htaillex : ds < es := by
                rcases hlex with hlt | ⟨_, h⟩
                · omega
                · exact h
              have hv := (ih es htail hdd' hde').mp htaillex
              rw [value_cons, value_cons, htail]
              omega
            · intro hv
              have hv' : value ds < value es := by
                rw [value_cons, value_cons, htail] at hv
                omega
              have htaillex := (ih es htail hdd' hde').mpr hv'
              rw [lex_cons_cons]
              exact Or.inr ⟨rfl, htaillex⟩
          · rcases Nat.lt_or_gt_of_ne hdeq with hdlt | hedlt
            · have hvlt := value_lt_of_lt_head d e ds es hdlt (value_lt_pow ds hdd') htail
              constructor
              · intro _
                exact hvlt
              · intro _
                rw [lex_cons_cons]
                exact Or.inl hdlt
            · have hvgt := value_lt_of_lt_head e d es ds hedlt (value_lt_pow es hde') htail.symm
              constructor
              · intro hlex
                rw [lex_cons_cons] at hlex
                rcases hlex with hlt | ⟨heq, _⟩
                · omega
                · subst d
                  omega
              · intro hv
                omega

theorem sound_LexicalOrder : LexicalOrder.Goal := by
  intro a b x y hca hcb
  have ha := sound_LexicalInverse a x hca
  have hb := sound_LexicalInverse b y hcb
  subst a
  subst b
  let da := (List.range 14).reverse.map (fun i => x / 10 ^ i % 10)
  let db := (List.range 14).reverse.map (fun i => y / 10 ^ i % 10)
  have hxlt : x < 10 ^ 14 := (sound_CodeDomain x).mp ⟨spell x, hca⟩
  have hylt : y < 10 ^ 14 := (sound_CodeDomain y).mp ⟨spell y, hcb⟩
  have hdlt : ∀ d ∈ da, d < 10 := by
    intro d hd
    rcases List.mem_map.mp hd with ⟨i, _, rfl⟩
    exact Nat.mod_lt _ (by decide : 0 < 10)
  have hedlt : ∀ e ∈ db, e < 10 := by
    intro d hd
    rcases List.mem_map.mp hd with ⟨i, _, rfl⟩
    exact Nat.mod_lt _ (by decide : 0 < 10)
  have hlen : da.length = db.length := by simp [da, db]
  have hcount : (layout.filter (fun c => c.isNone)).length = 14 := by simp [layout]
  have hlda : da.length = (layout.filter (fun c => c.isNone)).length := by simp [hcount, da]
  have hldb : db.length = (layout.filter (fun c => c.isNone)).length := by simp [hcount, db]
  rw [show spell x = paint layout da by rfl, show spell y = paint layout db by rfl]
  rw [paint_layout_lex layout da db hlda hldb hdlt hedlt, digits_lex_value da db hlen hdlt hedlt]
  rw [value_decDigits x hxlt, value_decDigits y hylt]

/-! ## FixedWidthCharge and ExceptionCharge -/

private theorem flatten_length_all (ws : Words) (n : Nat) (h : ∀ w ∈ ws, w.length = n) :
    ws.flatten.length = n * ws.length := by
  induction ws with
  | nil => simp
  | cons w ws ih =>
      have hw : w.length = n := h w (by simp)
      have ht : ∀ x ∈ ws, x.length = n := fun x hx => h x (by simp [hx])
      have ih' := ih ht
      simp only [List.flatten_cons, List.length_append, List.length_cons]
      rw [hw, ih']
      rw [Nat.mul_succ]
      ac_rfl

theorem sound_FixedWidthCharge : FixedWidthCharge.Goal := by
  intro ws bs hstream
  unfold stream at hstream
  cases hm : ws.mapM code with
  | none => simp [hm] at hstream
  | some vs =>
      have hbs : pack 47 vs = bs := by simpa [hm] using hstream
      have hlen : vs.length = ws.length := mapM_length code ws vs hm
      have hwordlen : ∀ w ∈ ws, w.length = 22 := by
        intro w hw
        rcases List.mem_iff_getElem.mp hw with ⟨i, hi, rfl⟩
        have hvi : i < vs.length := by omega
        have hcopt := mapM_get code ws vs hm i
        have hc : code ws[i] = some vs[i] := by
          simpa [List.getElem?_eq_getElem hi, List.getElem?_eq_getElem hvi] using hcopt
        cases hcd : digits layout ws[i] with
        | none => simp [code, hcd] at hc
        | some ds =>
            have hspec := digits_spec layout ws[i] ds hcd
            have hlay : layout.length = 22 := by simp [layout]
            omega
      have hflat : ws.flatten.length = 22 * ws.length := flatten_length_all ws 22 hwordlen
      constructor
      · unfold raw
        rw [hflat]
        omega
      · rw [← hbs]
        simp only [pack, little, List.length_map, List.length_range]
        rw [hlen]
        congr 1
        omega

theorem sound_ExceptionCharge : ExceptionCharge.Goal := by
  intro ws h
  have hmask : (masked ws).length = byteCount (47 * ws.length) := by
    simp [masked, pack, little, List.length_map, List.length_range]
    rw [Nat.mul_comm]
  have hbody : (exceptionBody ws).length =
      ((exceptions ws).map (fun (w, i) => ubytes i + ubytes w.length + w.length)).sum := by
    unfold exceptionBody
    rw [List.length_flatMap]
    congr 1
    apply List.map_congr_left
    intro e _
    rcases e with ⟨w, i⟩
    simp [uleb_length]
    omega
  rw [hmask, hbody]

/-! ## CrossColumnDate, AlignedAppend, PackedSeek, SharedDay, MixedSpelling, RangeScan -/

private theorem mapM_tail {α β : Type} (f : α → Option β) (a : α) (l : List α)
    (x : β) (xs : List β) : (a :: l).mapM f = some (x :: xs) → l.mapM f = some xs := by
  intro h
  simp only [List.mapM_cons] at h
  cases hf : f a with
  | none => simp [hf] at h
  | some y =>
      cases hm : l.mapM f with
      | none => simp [hf, hm] at h
      | some ys =>
          simp [hf, hm] at h
          have hyxs : ys = xs := h.2
          subst xs
          rfl

private theorem mapM_code_at (l : Words) (vs : List Nat) (h : l.mapM code = some vs)
    (i : Nat) (hi : i < l.length) (hvi : i < vs.length) : code l[i] = some vs[i] := by
  have hopt := mapM_get code l vs h i
  simpa [List.getElem?_eq_getElem hi, List.getElem?_eq_getElem hvi] using hopt

private theorem code_le_iff {w lo : Bytes} {v l : Nat}
    (hc : code w = some v) (hlo : code lo = some l) : (lo ≤ w ↔ l ≤ v) := by
  have hlt2 := sound_LexicalOrder w lo v l hc hlo
  constructor
  · intro hle
    by_cases hvl : l ≤ v
    · exact hvl
    · exfalso
      have hvlt : v < l := Nat.lt_of_not_ge hvl
      have hwlt : w < lo := hlt2.mpr hvlt
      exact (List.not_le).2 hwlt hle
  · intro hle
    by_cases hwl : lo ≤ w
    · exact hwl
    · exfalso
      have hwlt : w < lo := (List.not_le).1 hwl
      have hvlt : v < l := hlt2.mp hwlt
      omega

theorem sound_CrossColumnDate : CrossColumnDate.Goal := by
  intro a b xs ys ha hb hday
  have hxa : xs.length = a.length := mapM_length code a xs ha
  have hyb : ys.length = b.length := mapM_length code b ys hb
  have hxy : xs.length = ys.length := by
    have := congrArg List.length hday
    simpa using this
  apply List.ext_getElem?
  intro i
  by_cases hi : i < ys.length
  · have hxi : i < xs.length := by omega
    have hbi : i < b.length := by omega
    have hcb := mapM_code_at b ys hb i hbi hi
    have hbspell : spell ys[i] = b[i] := sound_LexicalInverse b[i] ys[i] hcb
    have hdi : xs[i] / 10 ^ 6 = ys[i] / 10 ^ 6 := by
      have h := congrArg (fun l : List Nat => l[i]?) hday
      simpa [List.getElem?_map, List.getElem?_eq_getElem hxi,
        List.getElem?_eq_getElem hi] using h
    have hval : (xs[i] / 10 ^ 6) * 10 ^ 6 + ys[i] % 10 ^ 6 = ys[i] := by
      rw [hdi]
      simpa [Nat.mul_comm] using Nat.div_add_mod (ys[i]) (10 ^ 6)
    have hxopt : xs[i]? = some xs[i] := List.getElem?_eq_getElem hxi
    have hyopt : ys[i]? = some ys[i] := List.getElem?_eq_getElem hi
    rw [List.getElem?_zipWith, hxopt, hyopt]
    dsimp only
    rw [hval, hbspell, List.getElem?_eq_getElem hbi]
  · have hyo : ys[i]? = none := List.getElem?_eq_none (by omega)
    have hbo : b[i]? = none := List.getElem?_eq_none (by omega)
    rw [List.getElem?_zipWith, hyo, hbo]
    simp

private theorem little_concat (ba bb A B : Nat)
    (hA : A < 256 ^ ba) (hB : B < 256 ^ bb) :
    little (A + 256 ^ ba * B) (ba + bb) = little A ba ++ little B bb := by
  induction ba generalizing bb A B with
  | zero =>
      have hA0 : A = 0 := by
        have hlt : A < 1 := by simpa using hA
        exact Nat.lt_one_iff.mp hlt
      subst A
      simp [little]
  | succ ba ih =>
      rw [show ba + 1 + bb = ba + bb + 1 from by omega]
      have hL : little (A + 256 ^ (ba + 1) * B) (ba + bb + 1) =
          (A + 256 ^ (ba + 1) * B) % 256 ::
            little ((A + 256 ^ (ba + 1) * B) / 256) (ba + bb) := little_cons _ _
      rw [hL]
      have hR : little A (ba + 1) = A % 256 :: little (A / 256) ba := little_cons _ _
      rw [hR, List.cons_append]
      have hNmod : (A + 256 ^ (ba + 1) * B) % 256 = A % 256 := by
        have hpow : 256 ^ (ba + 1) = 256 * 256 ^ ba := Nat.pow_succ'
        rw [hpow]
        have hassoc : (256 * 256 ^ ba) * B = 256 * (256 ^ ba * B) := by
          rw [Nat.mul_assoc]
        rw [hassoc]
        exact Nat.add_mul_mod_self_left A 256 (256 ^ ba * B)
      rw [hNmod]
      congr 1
      have hNdiv : (A + 256 ^ (ba + 1) * B) / 256 = A / 256 + 256 ^ ba * B := by
        have hpow : 256 ^ (ba + 1) = 256 * 256 ^ ba := Nat.pow_succ'
        rw [hpow]
        have hassoc : (256 * 256 ^ ba) * B = 256 * (256 ^ ba * B) := by
          rw [Nat.mul_assoc]
        rw [hassoc]
        exact Nat.add_mul_div_left A (256 ^ ba * B) (by decide : 0 < 256)
      rw [hNdiv]
      have hA' : A / 256 < 256 ^ ba := by
        have hpow : 256 ^ (ba + 1) = 256 ^ ba * 256 := Nat.pow_succ 256 ba
        rw [hpow] at hA
        exact (Nat.div_lt_iff_lt_mul (by decide : 0 < 256)).mpr hA
      exact ih _ _ _ hA' hB

theorem sound_AlignedAppend : AlignedAppend.Goal := by
  intro a b first second ha hfirst hsecond
  unfold stream at hfirst hsecond ⊢
  cases hma : a.mapM code with
  | none => simp [hma] at hfirst
  | some va =>
      cases hmb : b.mapM code with
      | none => simp [hmb] at hsecond
      | some vb =>
          simp [hma] at hfirst
          simp [hmb] at hsecond
          subst first
          subst second
          rw [mapM_append code a b va vb hma hmb]
          simp only [Option.map_some, Option.some.injEq]
          have hla : va.length = a.length := mapM_length code a va hma
          let q := va.length / 8
          have hva8 : va.length = 8 * q := by
            have hmod : va.length % 8 = 0 := by rw [hla]; exact ha
            have hdiv := Nat.div_add_mod va.length 8
            dsimp [q]
            omega
          let ba := byteCount (va.length * 47)
          let bb := byteCount (vb.length * 47)
          have hba_eq : ba = 47 * q := by
            dsimp [ba]
            rw [hva8]
            unfold byteCount
            omega
          have hbc_sum : byteCount ((va ++ vb).length * 47) = ba + bb := by
            rw [List.length_append, Nat.add_mul, hva8]
            have hcomm : 8 * q * 47 + vb.length * 47 = vb.length * 47 + 8 * (47 * q) := by omega
            rw [hcomm, byteCount_add_mul_eight, hba_eq]
            dsimp [bb]
            omega
          have hpow_eq : 2 ^ (47 * va.length) = 256 ^ ba := by
            rw [hba_eq, hva8]
            have h256 : (256 : Nat) = 2 ^ 8 := by decide
            rw [h256, ← Nat.pow_mul]
            congr 1
            omega
          have hA : word 47 va < 256 ^ ba := by
            rw [← hpow_eq, Nat.mul_comm 47 va.length]
            exact word_lt_pow 47 va
          have hB : word 47 vb < 256 ^ bb := by
            have h256 : 256 ^ bb = 2 ^ (8 * bb) := by
              have h : (256 : Nat) = 2 ^ 8 := by decide
              rw [h, ← Nat.pow_mul]
            rw [h256]
            exact Nat.lt_of_lt_of_le (word_lt_pow 47 vb)
              (Nat.pow_le_pow_right (by decide : 0 < 2) (bits_le_byteCount (vb.length * 47)))
          unfold pack
          rw [hbc_sum, word_append, hpow_eq]
          exact little_concat ba bb (word 47 va) (word 47 vb) hA hB

private theorem code_lt_2pow47 (w : Bytes) (v : Nat) (h : code w = some v) : v < 2 ^ 47 := by
  have hv : v < 10 ^ 14 := (sound_CodeDomain v).1 ⟨w, h⟩
  have hp : 10 ^ 14 < 2 ^ 47 := by decide
  exact Nat.lt_trans hv hp

private theorem mapM_code_bound : ∀ (ws : Words) (vs : List Nat),
    ws.mapM code = some vs → ∀ x ∈ vs, x < 2 ^ 47 := by
  intro ws
  induction ws with
  | nil =>
      intro vs h x hx
      simp at h
      subst vs
      simp at hx
  | cons w ws ih =>
      intro vs h x hx
      simp only [List.mapM_cons] at h
      cases hf : code w with
      | none => simp [hf] at h
      | some v =>
          cases hm : ws.mapM code with
          | none => simp [hf, hm] at h
          | some vs' =>
              simp [hf, hm] at h
              cases h
              simp at hx
              cases hx with
              | inl heq =>
                  subst x
                  exact code_lt_2pow47 w v hf
              | inr hxmem =>
                  exact ih vs' hm x hxmem

theorem sound_PackedSeek : PackedSeek.Goal := by
  intro ws bs i hstream hi
  unfold stream at hstream
  cases hm : ws.mapM code with
  | none => simp [hm] at hstream
  | some vs =>
      simp [hm] at hstream
      subst bs
      have hlen : vs.length = ws.length := mapM_length code ws vs hm
      have hbound : ∀ x ∈ vs, x < 2 ^ 47 := mapM_code_bound ws vs hm
      have hcode := mapM_code_at ws vs hm i hi (by omega)
      have hspell : spell vs[i] = ws[i] := sound_LexicalInverse ws[i] vs[i] hcode
      have htake : takeAt (pack 47 vs) 47 i = vs[i] :=
        takeAt_pack 47 i vs hbound (by omega)
      simp [extract, htake, hspell, List.getElem?_eq_getElem hi]

theorem sound_SharedDay : SharedDay.Goal := by
  intro ws vs day hws hday
  have hlen := mapM_length code ws vs hws
  let codes := vs.map (fun x => x % 10 ^ 6)
  have hbound : ∀ x ∈ codes, x < 2 ^ 20 := by
    intro x hx
    rcases List.mem_map.mp hx with ⟨v, _, rfl⟩
    have hlt : v % 10 ^ 6 < 10 ^ 6 := Nat.mod_lt _ (by decide : 0 < 10 ^ 6)
    have hp : 10 ^ 6 < 2 ^ 20 := by decide
    exact Nat.lt_trans hlt hp
  apply List.ext_getElem?
  intro i
  by_cases hi : i < vs.length
  · have hci : i < codes.length := by simp [codes, hi]
    have htake : takeAt (pack 20 codes) 20 i = codes[i] :=
      takeAt_pack 20 i codes hbound hci
    have hcati : codes[i] = vs[i] % 10 ^ 6 := by simp [codes]
    have hcode := mapM_code_at ws vs hws i (by omega) hi
    have hspell : spell vs[i] = ws[i] := sound_LexicalInverse ws[i] vs[i] hcode
    have hdi : vs[i] / 10 ^ 6 = day := hday vs[i] (List.getElem_mem hi)
    have hval : day * 10 ^ 6 + vs[i] % 10 ^ 6 = vs[i] := by
      rw [← hdi]
      simpa [Nat.mul_comm] using Nat.div_add_mod (vs[i]) (10 ^ 6)
    simp [List.getElem?_map, List.getElem?_range (by simpa using hi),
      htake, hcati, hval, hspell, codes]
  · have hi' : vs.length ≤ i := by omega
    have hwi : ws.length ≤ i := by omega
    have hrange : (List.range vs.length)[i]? = none :=
      List.getElem?_eq_none (l := List.range vs.length) (by simpa using hi')
    have hwsnone : ws[i]? = none := List.getElem?_eq_none hwi
    simp [List.getElem?_map, hrange, hwsnone]

private theorem find_mem {α : Type} (p : α → Bool) :
    ∀ (l : List α) (a : α), l.find? p = some a → a ∈ l := by
  intro l
  induction l with
  | nil => simp
  | cons x xs ih =>
      intro a h
      by_cases hp : p x = true
      · simp [hp] at h
        subst a
        simp
      · simp [hp] at h
        exact List.mem_cons_of_mem x (ih a h)

private theorem find_true {α : Type} (p : α → Bool) :
    ∀ (l : List α) (a : α), l.find? p = some a → p a = true := by
  intro l
  induction l with
  | nil => simp
  | cons x xs ih =>
      intro a h
      by_cases hp : p x = true
      · simp [hp] at h
        subst a
        exact hp
      · simp [hp] at h
        exact ih a h

private theorem zipIdx_mem_from {α : Type} (ws : List α) (k i : Nat)
    (hi : i < ws.length) : (ws[i], k + i) ∈ ws.zipIdx k := by
  induction ws generalizing i k with
  | nil => simp at hi
  | cons w ws ih =>
      cases i with
      | zero => simp
      | succ i =>
          simp at hi ⊢
          simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using ih (k + 1) i hi

private theorem zipIdx_mem {α : Type} (ws : List α) (i : Nat) (hi : i < ws.length) :
    (ws[i], i) ∈ ws.zipIdx := by
  simpa using zipIdx_mem_from ws 0 i hi

private theorem codeMaskBound (w : Bytes) : (code w).getD 0 < 2 ^ 47 := by
  cases hc : code w with
  | none => simp
  | some v =>
      simp
      exact code_lt_2pow47 w v hc

theorem sound_MixedSpelling : MixedSpelling.Goal := by
  intro ws i hi
  dsimp
  cases hfind : (exceptions ws).find? (fun e => e.2 == i) with
  | none =>
      have hnone := (List.find?_eq_none).1 hfind
      cases hc : code ws[i] with
      | none =>
          have hzmem : (ws[i], i) ∈ ws.zipIdx := zipIdx_mem ws i hi
          have hmem : (ws[i], i) ∈ exceptions ws := by
            simp [exceptions, List.mem_filter, hzmem, hc]
          exact (hnone (ws[i], i) hmem (by simp)).elim
      | some v =>
          have hbound : ∀ x ∈ ws.map (fun w => (code w).getD 0), x < 2 ^ 47 := by
            intro x hx
            rcases List.mem_map.mp hx with ⟨w, _, rfl⟩
            exact codeMaskBound w
          have himap : i < (ws.map (fun w => (code w).getD 0)).length := by
            simpa using hi
          have htake : takeAt (pack 47 (ws.map (fun w => (code w).getD 0))) 47 i =
              (ws.map (fun w => (code w).getD 0))[i] :=
            takeAt_pack 47 i (ws.map (fun w => (code w).getD 0)) hbound himap
          have hval : (ws.map (fun w => (code w).getD 0))[i] = v := by
            simp [hc]
          have hspell : spell v = ws[i] := sound_LexicalInverse ws[i] v hc
          simp [masked, extract, htake, hval, hspell,
            List.getElem?_eq_getElem hi]
  | some e =>
      rcases e with ⟨w, j⟩
      have hmem : (w, j) ∈ exceptions ws :=
        find_mem (fun e : Bytes × Nat => e.2 == i) (exceptions ws) (w, j) hfind
      have hpred := find_true (fun e : Bytes × Nat => e.2 == i) (exceptions ws) (w, j) hfind
      have hji : j = i := beq_iff_eq.mp hpred
      have hz := (List.mem_filter).1 hmem
      have hz' := List.mem_zipIdx (x := w) (i := j) (xs := ws) (k := 0) hz.1
      have hw : w = ws[i] := by
        simpa [hji] using hz'.2.2
      simp [hw, List.getElem?_eq_getElem hi]

/-- Counterexample: replacing the `+00` suffix of `spell 1` with `[0, 0, 0]` changes the bytes. -/
private theorem discard_suffix_counterexample :
    (spell 1).take 19 ++ [0, 0, 0] ≠ spell 1 := by
  decide

theorem refutation_DiscardSuffix : ¬ DiscardSuffix.Goal := by
  intro h
  exact discard_suffix_counterexample (h 1 [0, 0, 0] (by decide) (by decide))

theorem sound_RangeScan : RangeScan.Goal := by
  intro lo hi l h ws vs hlo hhi hws
  induction ws generalizing vs with
  | nil =>
      simp at hws
      subst vs
      simp
  | cons w ws ih =>
      cases vs with
      | nil =>
          cases hc : code w with
          | none => simp [hc] at hws
          | some x =>
              cases hm : ws.mapM code with
              | none => simp [hc, hm] at hws
              | some ys => simp [hc, hm] at hws
      | cons v vs =>
          have htail : ws.mapM code = some vs := mapM_tail code w ws v vs hws
          have hc : code w = some v := by
            have hopt := mapM_get code (w :: ws) (v :: vs) hws 0
            simpa using hopt
          have hspell : spell v = w := sound_LexicalInverse w v hc
          have hle := code_le_iff hc hlo
          have hlt := sound_LexicalOrder w hi v h hc hhi
          have htest : (lo ≤ w && w < hi) = (l ≤ v && v < h) := by
            simp [hle, hlt]
          cases hb : (lo ≤ w && w < hi)
          · have hv : (l ≤ v && v < h) = false := by rw [← htest, hb]
            simp [hb, hv, ih vs htail]
          · have hv : (l ≤ v && v < h) = true := by rw [← htest, hb]
            simp [hb, hv, hspell, ih vs htail]

end TinylambOpt.Storage.Compression.TemporalText
