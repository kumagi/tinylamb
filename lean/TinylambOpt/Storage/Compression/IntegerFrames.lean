import TinylambOpt.Storage.Compression.Wire

/-!
# Patched frame-of-reference (PFOR), GCD stride, and Rice integer codecs

This module models integer-column frame codecs used in compressed columnar pages
(C++ backing: `table/tlcs_compression.hpp`, `table/tlcs_file.cpp`,
`table/tlcs_file.hpp`):

- Patched Frame-of-Reference (`lows`, `patches`, `high`, `patched`, `body`,
  `charge`) with bit-packed low bits and sparse high-part exception lists;
- Gap-encoded strictly increasing exception ordinals (`gaps`, `undoGaps`);
- Signed frame-of-reference (`SignedFor`), GCD stride factoring (`divisor`),
  and Golomb-Rice coding (`rice`).

Proved soundness & cost-model invariants (15 theorems):
- PFOR: `sound_PatchedInverse`, `sound_ExactQuote`, `sound_ExceptionDrop`,
  `sound_FiniteSearch`, `sound_GapOrdinals`, `sound_GapDominance`,
  `sound_HighStreamBudget`, `sound_ForEnvelope`.
- Stride & signed FOR: `sound_StrideFactor`, `sound_GcdBudget`, `sound_SignedFor`,
  `sound_TwoStrideSegments`.
- Golomb-Rice: `sound_RiceCharge`, `sound_RiceStep`, `sound_RiceUnimodal`.

Refuted strawman (1 theorem):
- `refutation_FewestExceptions` — widening the frame to `width (peak xs)` to
  eliminate all exceptions does not always minimize total byte size.

This module also exports `undo_gaps` for reuse by `Nullable`.
-/

namespace TinylambOpt.Storage.Compression.IntegerFrames

open TinylambOpt.Storage.Compression.Wire
open TinylambOpt.Storage.Compression.Helpers (countP_le_of_imp)

/-! ## Codec definitions -/

def lows (w : Nat) (xs : List Nat) := xs.map (· % 2 ^ w)
def patches (w : Nat) (xs : List Nat) :=
  (xs.zipIdx.filter (fun (v, _) => 2 ^ w ≤ v)).map (fun (v, i) => (i, v / 2 ^ w))
def high (ps : List (Nat × Nat)) (i : Nat) :=
  ((ps.find? (fun e => e.1 == i)).map Prod.snd).getD 0
def patched (w : Nat) (xs : List Nat) (i : Nat) :=
  takeAt (pack w (lows w xs)) w i + 2 ^ w * high (patches w xs) i
def patchStream (ps : List (Nat × Nat)) := ps.flatMap (fun (i, h) => uleb i ++ uleb h)
def body (base : Int) (w : Nat) (xs : List Nat) :=
  let ps := patches w xs
  [1] ++ uleb xs.length ++ uleb (zig base) ++ uleb w ++ uleb ps.length ++
    pack w (lows w xs) ++ patchStream ps
def charge (base : Int) (w : Nat) (xs : List Nat) :=
  let ps := patches w xs
  1 + ubytes xs.length + sbytes base + ubytes w + ubytes ps.length + byteCount (w * xs.length) +
    (ps.map (fun (i, h) => ubytes i + ubytes h)).sum

def gaps : Nat → List Nat → List Nat
  | _, [] => []
  | p, i :: is => (i - p) :: gaps (i + 1) is

def undoGaps : Nat → List Nat → List Nat
  | _, [] => []
  | p, g :: gs => (p + g) :: undoGaps (p + g + 1) gs

def tlWidth (span : Nat) :=
  if span == 0 then 0 else if span < 256 then 1 else
  if span < 65536 then 2 else if span < 2 ^ 32 then 4 else 8

def divisor (xs : List Nat) := xs.foldl Nat.gcd 0

def rice (k v : Nat) :=
  List.replicate (v / 2 ^ k) true ++ [false] ++ (List.range k).map (fun i => v.testBit i)

/-! ## Goal specifications -/

/-- Recombining low bit-packed bits with sparse high-part patches recovers every row. -/
def PatchedInverse.Goal : Prop := ∀ w xs, (List.range xs.length).map (patched w xs) = xs

/-- Serialized PFOR frame length equals the exact `charge` formula. -/
def ExactQuote.Goal : Prop := ∀ base w xs, (body base w xs).length = charge base w xs

/-- Increasing the base width by 1 removes exactly the exceptions in `[2^w, 2^(w+1))`. -/
def ExceptionDrop.Goal : Prop := ∀ w xs, (patches w xs).length - (patches (w + 1) xs).length =
  xs.countP (fun v => 2 ^ w ≤ v && v < 2 ^ (w + 1))

/-- Searching widths in `0 .. width (peak xs)` attains the global minimum `charge`. -/
def FiniteSearch.Goal : Prop := ∀ base xs w,
  let widths := List.range (width (peak xs) + 1)
  (widths.map (fun k => charge base k xs)).min?.getD 0 ≤ charge base w xs

/-- Gap encoding of strictly increasing patch ordinals is invertible. -/
def GapOrdinals.Goal : Prop := ∀ w xs, let ids := (patches w xs).map Prod.fst
  undoGaps 0 (gaps 0 ids) = ids

/-- Gap-encoded patch ordinals never use more ULEB bytes than absolute ordinals. -/
def GapDominance.Goal : Prop := ∀ w xs, let ids := (patches w xs).map Prod.fst
  streamBytes (gaps 0 ids) ≤ streamBytes ids

/-- Exact byte comparison for bit-packing patch high parts vs ULEB-encoding them. -/
def HighStreamBudget.Goal : Prop := ∀ w xs,
  let hi := (patches w xs).map Prod.snd
  (pack (width (peak hi)) hi).length + ubytes (width (peak hi)) < streamBytes hi ↔
    byteCount (width (peak hi) * hi.length) + ubytes (width (peak hi)) < streamBytes hi

/-- Bit-packing never exceeds the fixed 1/2/4/8-byte TLCS width envelope. -/
def ForEnvelope.Goal : Prop := ∀ xs, peak xs < 2 ^ 64 → packedSize xs ≤ tlWidth (peak xs) * xs.length

/-- Dividing a column by its GCD stride is lossless upon multiplication. -/
def StrideFactor.Goal : Prop := ∀ xs, let d := divisor xs
  (xs.map (fun x => (x / d) * d)) = xs

/-- Break-even check for recording a GCD divisor depends only on `peak xs / d` and `xs.length`. -/
def GcdBudget.Goal : Prop := ∀ xs, let d := divisor xs
  (ubytes d + packedSize (xs.map (· / d)) < packedSize xs ↔
    ubytes d + byteCount (xs.length * width (peak xs / d)) < packedSize xs)

/-- Subtracting the column minimum shifts signed values into non-negative `Nat` offsets losslessly. -/
def SignedFor.Goal : Prop := ∀ xs : List Int, let lo := xs.min?.getD 0
  (xs.map (fun x => lo + ((x - lo).toNat : Int))) = xs

/-- Exact bit count of Golomb-Rice coding with parameter `k`. -/
def RiceCharge.Goal : Prop := ∀ k (xs : List Nat), (xs.flatMap (rice k)).length =
  xs.length * (k + 1) + (xs.map (· / 2 ^ k)).sum

/-- Incrementing Rice parameter `k` shrinks output iff quotient savings exceed `xs.length`. -/
def RiceStep.Goal : Prop := ∀ k (xs : List Nat),
  ((xs.flatMap (rice (k + 1))).length < (xs.flatMap (rice k)).length ↔
    xs.length < (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum)

/-- Golomb-Rice total bit length is unimodal in `k`: the first non-improving step is optimal. -/
def RiceUnimodal.Goal : Prop := ∀ k (xs : List Nat),
  (xs.flatMap (rice k)).length ≤ (xs.flatMap (rice (k + 1))).length →
  ∀ j ≥ k, (xs.flatMap (rice k)).length ≤ (xs.flatMap (rice j)).length

/-- Strawman hypothesis: eliminating all exceptions via `width (peak xs)` minimizes frame size. -/
def FewestExceptions.Goal : Prop := ∀ base xs w, charge base (width (peak xs)) xs ≤ charge base w xs

/-- Dividing each segment by its local GCD never exceeds dividing by any smaller common divisor. -/
def TwoStrideSegments.Goal : Prop := ∀ (a b : List Nat) da db, 0 < da → 0 < db →
  (∀ x ∈ a, da ∣ x) → (∀ x ∈ b, db ∣ x) →
  packedSize (a.map (· / divisor a)) + packedSize (b.map (· / divisor b)) ≤
    packedSize (a.map (· / da)) + packedSize (b.map (· / db))

/-! ## Exported gap-decoding helper -/

/-- `undoGaps` inverts `gaps` on any strictly increasing sequence of indices at least `p`. -/
theorem undo_gaps (p : Nat) : ∀ (ids : List Nat),
    (∀ i ∈ ids, p ≤ i) → ids.Pairwise (fun a b => a < b) →
    undoGaps p (gaps p ids) = ids
  | [], _, _ => rfl
  | i :: is, h, hpair => by
      have hi : p ≤ i := h i (by simp)
      have hpair' := (List.pairwise_cons.mp hpair).2
      have htail : ∀ j ∈ is, i + 1 ≤ j := by
        intro j hj
        have hij : i < j := (List.pairwise_cons.mp hpair).1 j hj
        omega
      simp only [gaps, undoGaps]
      rw [show p + (i - p) = i by omega]
      rw [undo_gaps (i + 1) is htail hpair']

/-! ## Patched inverse and exact quote -/

private theorem zipIdx_cons (x : Nat) (xs : List Nat) (n : Nat) :
    (x :: xs).zipIdx n = (x, n) :: (xs.zipIdx (n + 1)) := by
  simp [List.zipIdx]

private theorem zipIdx_index_ge (l : List Nat) (n : Nat) : ∀ p ∈ l.zipIdx n, n ≤ p.2 := by
  induction l generalizing n with
  | nil => simp [List.zipIdx]
  | cons x xs ih =>
      intro p hp
      rw [zipIdx_cons] at hp
      simp only [List.mem_cons] at hp
      rcases hp with hp | hp
      · subst p
        omega
      · exact Nat.le_trans (by omega : n ≤ n + 1) (ih (n + 1) p hp)

private theorem find?_eq_none_of_ne (ps : List (Nat × Nat)) (i : Nat)
    (h : ∀ p ∈ ps, p.1 ≠ i) : ps.find? (fun e => e.1 == i) = none := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      rw [List.find?_cons]
      by_cases hb : (p.1 == i) = true
      · have heq : p.1 = i := beq_iff_eq.mp hb
        exact False.elim ((h p (by simp)) heq)
      · have h' := ih (by intro q hq; exact h q (by simp [hq]))
        simpa [hb] using h'

private theorem high_zip (w n : Nat) : ∀ (xs : List Nat) (i : Nat),
    high (((xs.zipIdx n).filter (fun (v, _) => 2 ^ w ≤ v)).map (fun (v, j) => (j, v / 2 ^ w))) (n + i) =
      xs.getD i 0 / 2 ^ w
  | [], i => by simp [high, List.zipIdx]
  | x :: xs, 0 => by
      rw [zipIdx_cons]
      by_cases hx : 2 ^ w ≤ x
      · simp [hx, high]
      · have hxdiv : x / 2 ^ w = 0 := Nat.div_eq_of_lt (by omega)
        have hne : ∀ p ∈ ((xs.zipIdx (n + 1)).filter (fun (v, _) => 2 ^ w ≤ v)).map (fun (v, j) => (j, v / 2 ^ w)), p.1 ≠ n := by
          intro p hp
          obtain ⟨q, hq, rfl⟩ := List.mem_map.mp hp
          have hqin := (List.mem_filter.mp hq).1
          have hge := zipIdx_index_ge xs (n + 1) q hqin
          change q.snd ≠ n
          omega
        have hfind := find?_eq_none_of_ne _ _ hne
        simp [hx, hxdiv, high, hfind]
  | x :: xs, i + 1 => by
      rw [zipIdx_cons]
      by_cases hx : 2 ^ w ≤ x
      · simp [hx]
        have hh := high_zip w (n + 1) xs i
        rw [show n + 1 + i = n + (1 + i) by omega] at hh
        rw [show n + (i + 1) = n + (1 + i) by omega]
        simpa [high] using hh
      · simp [hx]
        have hh := high_zip w (n + 1) xs i
        rw [show n + 1 + i = n + (1 + i) by omega] at hh
        rw [show n + (i + 1) = n + (1 + i) by omega]
        simpa [high] using hh

private theorem high_patches (w : Nat) (xs : List Nat) (i : Nat) :
    high (patches w xs) i = xs.getD i 0 / 2 ^ w := by
  unfold patches
  simpa using high_zip w 0 xs i

theorem sound_PatchedInverse : PatchedInverse.Goal := by
  intro w xs
  apply List.ext_getElem
  · simp
  · intro i hi1 hi2
    have hi : i < xs.length := by simpa using hi1
    have ht := takeAt_pack w i (xs.map (fun x => x % 2 ^ w)) (by
        intro y hy
        rw [List.mem_map] at hy
        obtain ⟨x, hx, rfl⟩ := hy
        exact Nat.mod_lt _ (Nat.two_pow_pos w)) (by simpa using hi)
    have ht' : takeAt (pack w (xs.map (fun x => x % 2 ^ w))) w i = xs[i] % 2 ^ w := by
      rw [ht]
      simp
    simp [patched, lows, ht', high_patches]
    have hget : xs[i]?.getD 0 = xs[i] := by simp [hi]
    rw [hget]
    have h := Nat.mod_add_div (xs[i]) (2 ^ w)
    omega

private theorem patchStream_length (ps : List (Nat × Nat)) :
    (patchStream ps).length = (ps.map (fun (i, h) => ubytes i + ubytes h)).sum := by
  unfold patchStream
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.flatMap_cons, List.length_append, List.map_cons, List.sum_cons]
      rw [ih]
      simp [uleb_length]

theorem sound_ExactQuote : ExactQuote.Goal := by
  intro base w xs
  unfold body charge
  simp only [List.length_append, List.length_cons]
  rw [patchStream_length]
  simp [pack_length, uleb_length, sbytes, lows]
  rw [Nat.mul_comm w xs.length]

theorem sound_HighStreamBudget : HighStreamBudget.Goal := by
  intro w xs
  simp [pack_length]
  rw [Nat.mul_comm (width (peak ((patches w xs).map Prod.snd))) (patches w xs).length]

/-- Concrete counterexample: with `xs = 16 :: List.replicate 15 0` and `base = 0`,
    `width (peak xs) = 5` yields `charge 0 5 xs = 15`, whereas `w = 0` with one
    patched outlier yields `charge 0 0 xs = 7`. -/
theorem refutation_FewestExceptions : ¬ FewestExceptions.Goal := by
  intro h
  have hh := h 0 (16 :: List.replicate 15 0) 0
  have hnot : ¬ charge 0 (width (peak (16 :: List.replicate 15 0))) (16 :: List.replicate 15 0) ≤
      charge 0 0 (16 :: List.replicate 15 0) := by decide
  exact hnot hh

/-! ## Rice charge, stride, signed FOR, and envelope -/

private theorem rice_length (k v : Nat) : (rice k v).length = v / 2 ^ k + 1 + k := by
  simp [rice]
  omega

private theorem rice_flat_length (k : Nat) (xs : List Nat) :
    (xs.flatMap (rice k)).length = xs.length * (k + 1) + (xs.map (fun v => v / 2 ^ k)).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp only [List.flatMap_cons, List.length_append, rice_length, List.map_cons,
        List.sum_cons, List.length_cons]
      rw [ih]
      have hmul : (xs.length + 1) * (k + 1) = xs.length * (k + 1) + (k + 1) := by rw [Nat.succ_mul]
      rw [hmul]
      omega

theorem sound_RiceCharge : RiceCharge.Goal := by
  intro k xs
  exact rice_flat_length k xs

private theorem foldl_gcd_dvd_acc (acc : Nat) : ∀ xs : List Nat, xs.foldl Nat.gcd acc ∣ acc
  | [] => by change acc ∣ acc; exact ⟨1, by omega⟩
  | a :: xs => by
      change xs.foldl Nat.gcd (Nat.gcd acc a) ∣ acc
      exact Nat.dvd_trans (foldl_gcd_dvd_acc (Nat.gcd acc a) xs) (Nat.gcd_dvd_left acc a)

private theorem foldl_gcd_dvd_elem (acc : Nat) : ∀ (xs : List Nat) (x : Nat), x ∈ xs →
    xs.foldl Nat.gcd acc ∣ x
  | [], x, hx => by simp at hx
  | a :: xs, x, hx => by
      change xs.foldl Nat.gcd (Nat.gcd acc a) ∣ x
      rcases List.mem_cons.mp hx with h | h
      · subst x
        exact Nat.dvd_trans (foldl_gcd_dvd_acc (Nat.gcd acc a) xs) (Nat.gcd_dvd_right acc a)
      · exact foldl_gcd_dvd_elem (Nat.gcd acc a) xs x h

private theorem divisor_dvd (xs : List Nat) (x : Nat) (hx : x ∈ xs) : divisor xs ∣ x := by
  unfold divisor
  exact foldl_gcd_dvd_elem 0 xs x hx

theorem sound_StrideFactor : StrideFactor.Goal := by
  intro xs
  apply List.ext_getElem
  · simp
  · intro i hi1 hi2
    have hi : i < xs.length := by simpa using hi1
    have hd : divisor xs ∣ xs[i] := divisor_dvd xs (xs[i]) (List.getElem_mem hi)
    rw [List.getElem_map]
    rw [Nat.div_mul_cancel hd]

private theorem min_le_of_mem (xs : List Int) (x : Int) (hx : x ∈ xs) : xs.min?.getD 0 ≤ x := by
  cases hm : xs.min? with
  | none =>
      have hnil : xs = [] := List.min?_eq_none_iff.mp hm
      simp [hnil] at hx
  | some m =>
      have hm' := (List.min?_eq_some_iff.mp hm)
      simp
      exact hm'.2 x hx

theorem sound_SignedFor : SignedFor.Goal := by
  intro xs
  apply List.ext_getElem
  · simp
  · intro i hi1 hi2
    have hi : i < xs.length := by simpa using hi1
    let lo := xs.min?.getD 0
    have hle : lo ≤ xs[i] := min_le_of_mem xs (xs[i]) (List.getElem_mem hi)
    rw [List.getElem_map]
    rw [Int.toNat_of_nonneg (by omega : 0 ≤ xs[i] - lo)]
    omega

private theorem byteCount_mul_8 (n : Nat) : byteCount (8 * n) = n := by
  unfold byteCount
  calc
    (8 * n + 7) / 8 = (7 + 8 * n) / 8 := by congr 1 <;> omega
    _ = 7 / 8 + n := Nat.add_mul_div_left _ _ (by decide)
    _ = n := by have h : 7 / 8 = 0 := Nat.div_eq_of_lt (by decide); simp [h]

theorem sound_ForEnvelope : ForEnvelope.Goal := by
  intro xs hlt
  let p := peak xs
  have hbnd : width p ≤ 8 * tlWidth p := by
    unfold tlWidth
    by_cases h0 : p == 0
    · have hp0 : p = 0 := beq_iff_eq.mp h0
      simp [hp0, width]
    · by_cases h256 : p < 256
      · simp [h0, h256]
        have hw := width_le_of_lt_pow (n := p) (w := 8) (by omega)
        omega
      · by_cases h65536 : p < 65536
        · simp [h0, h256, h65536]
          have hw := width_le_of_lt_pow (n := p) (w := 16) (by omega)
          omega
        · by_cases h32 : p < 2 ^ 32
          · simp [h0, h256, h65536, h32]
            have hw := width_le_of_lt_pow (n := p) (w := 32) (by omega)
            omega
          · simp [h0, h256, h65536, h32]
            have hw := width_le_of_lt_pow (n := p) (w := 64) (by omega)
            omega
  have hbc := byteCount_mono (Nat.mul_le_mul_right xs.length hbnd)
  rw [show 8 * tlWidth p * xs.length = 8 * (tlWidth p * xs.length) by ac_rfl] at hbc
  rw [byteCount_mul_8] at hbc
  unfold packedSize
  rw [Nat.mul_comm xs.length (width (peak xs))]
  simpa [p] using hbc

/-! ## Exception counts and gap ordinals -/

private theorem filter_zipIdx_length (w n : Nat) (xs : List Nat) :
    ((xs.zipIdx n).filter (fun (v, _) => 2 ^ w ≤ v)).length = xs.countP (fun v => 2 ^ w ≤ v) := by
  induction xs generalizing n with
  | nil => simp [List.zipIdx]
  | cons x xs ih =>
      rw [zipIdx_cons]
      by_cases hx : 2 ^ w ≤ x
      · simp [hx, ih]
      · simp [hx, ih]

private theorem patches_length (w : Nat) (xs : List Nat) :
    (patches w xs).length = xs.countP (fun v => 2 ^ w ≤ v) := by
  unfold patches
  simpa using filter_zipIdx_length w 0 xs

private theorem countP_ge_sub (xs : List Nat) (p q : Nat → Bool)
    (himp : ∀ v, q v = true → p v = true) :
    xs.countP p - xs.countP q = xs.countP (fun v => p v && !q v) := by
  induction xs with
  | nil => simp
  | cons a as ih =>
      by_cases hp : p a = true
      · by_cases hq : q a = true
        · simp [hp, hq, ih]
        · have hle := countP_le_of_imp as p q (fun v _ hv => himp v hv)
          have hqf : q a = false := Bool.eq_false_of_ne_true hq
          simp [hp, hqf]
          omega
      · have hqf : q a = false := by
          by_cases hq : q a = true
          · exact False.elim (hp (himp a hq))
          · exact Bool.eq_false_of_ne_true hq
        simp [hp, hqf, ih]

theorem sound_ExceptionDrop : ExceptionDrop.Goal := by
  intro w xs
  rw [patches_length, patches_length]
  have hmono : ∀ v, decide (2 ^ (w + 1) ≤ v) = true → decide (2 ^ w ≤ v) = true := by
    intro v hv
    by_cases h2 : 2 ^ (w + 1) ≤ v
    · have h1 : 2 ^ w ≤ v := by
        rw [Nat.pow_succ] at h2
        omega
      simp [h1]
    · simp [h2] at hv
  rw [countP_ge_sub xs (fun v => 2 ^ w ≤ v) (fun v => 2 ^ (w + 1) ≤ v) hmono]
  congr 1
  funext v
  by_cases h1 : 2 ^ w ≤ v <;> by_cases h2 : 2 ^ (w + 1) ≤ v <;> simp [h1, h2]
  · rw [Nat.pow_succ] at h2 ⊢
    omega

private theorem filter_zipIdx_indices_ge (w n : Nat) (xs : List Nat) :
    ∀ i ∈ (((xs.zipIdx n).filter (fun (v, _) => 2 ^ w ≤ v)).map (fun p => p.2)), n ≤ i := by
  intro i hi
  obtain ⟨p, hp, hpi⟩ := List.mem_map.mp hi
  subst hpi
  exact zipIdx_index_ge xs n p (List.mem_filter.mp hp).1

private theorem patch_indices_strict (w n : Nat) : ∀ xs : List Nat,
    (List.Pairwise (fun a b => a < b))
      (((xs.zipIdx n).filter (fun (v, _) => 2 ^ w ≤ v)).map (fun p => p.2))
  | [] => by simp [List.zipIdx]
  | x :: xs => by
      rw [zipIdx_cons]
      by_cases hx : 2 ^ w ≤ x
      · have hxb : decide (2 ^ w ≤ x) = true := decide_eq_true_eq.mpr hx
        simpa [hxb] using
          (List.Pairwise.cons (fun i hi => by
            have hge := filter_zipIdx_indices_ge w (n + 1) xs i hi
            omega) (patch_indices_strict w (n + 1) xs))
      · have hxb : decide (2 ^ w ≤ x) = false :=
          Bool.eq_false_of_ne_true (fun h => hx (decide_eq_true_eq.mp h))
        simpa [hxb] using patch_indices_strict w (n + 1) xs

private theorem patch_indices_ge (w : Nat) (xs : List Nat) :
    ∀ i ∈ (patches w xs).map Prod.fst, 0 ≤ i := by
  intro i hi
  omega

private theorem patch_indices_strict' (w : Nat) (xs : List Nat) :
    List.Pairwise (fun a b => a < b) ((patches w xs).map Prod.fst) := by
  unfold patches
  simpa [List.map_map, Function.comp_def] using patch_indices_strict w 0 xs

theorem sound_GapOrdinals : GapOrdinals.Goal := by
  intro w xs
  dsimp only
  exact undo_gaps 0 _ (patch_indices_ge w xs) (patch_indices_strict' w xs)

private theorem gaps_stream_le (p : Nat) : ∀ (ids : List Nat),
    (∀ i ∈ ids, p ≤ i) → (List.Pairwise (fun a b => a < b) ids) →
    streamBytes (gaps p ids) ≤ streamBytes ids
  | [], _, _ => by simp [gaps, streamBytes]
  | i :: is, h, hpair => by
      have hi : p ≤ i := h i (by simp)
      have hpair' := (List.pairwise_cons.mp hpair).2
      have htail : ∀ j ∈ is, i + 1 ≤ j := by
        intro j hj
        have hij : i < j := (List.pairwise_cons.mp hpair).1 j hj
        omega
      change ubytes (i - p) + streamBytes (gaps (i + 1) is) ≤ ubytes i + streamBytes is
      have hfirst : ubytes (i - p) ≤ ubytes i := ubytes_mono (by omega)
      have hrest := gaps_stream_le (i + 1) is htail hpair'
      omega

theorem sound_GapDominance : GapDominance.Goal := by
  intro w xs
  dsimp only
  exact gaps_stream_le 0 _ (patch_indices_ge w xs) (patch_indices_strict' w xs)

/-! ## Finite width search and GCD budget -/

private theorem patches_empty_above (xs : List Nat) (w : Nat)
    (hw : width (peak xs) ≤ w) : patches w xs = [] := by
  unfold patches
  apply List.eq_nil_of_length_eq_zero
  rw [List.length_map]
  rw [filter_zipIdx_length]
  apply List.countP_eq_zero.mpr
  intro v hv
  have hvle : v ≤ peak xs := le_peak hv
  have hlt : peak xs < 2 ^ w := Nat.lt_of_lt_of_le (lt_two_pow_width (peak xs))
    (Nat.pow_le_pow_right (by omega) hw)
  simp [show ¬ 2 ^ w ≤ v by omega]

private theorem charge_at_width_le (base : Int) (xs : List Nat) (w : Nat)
    (hw : width (peak xs) ≤ w) : charge base (width (peak xs)) xs ≤ charge base w xs := by
  have h1 := patches_empty_above xs w hw
  have h2 := patches_empty_above xs (width (peak xs)) (by omega)
  unfold charge
  rw [h1, h2]
  simp
  have hu := ubytes_mono hw
  have hb := byteCount_mono (Nat.mul_le_mul_right xs.length hw)
  omega

private theorem min?_getD_le_of_mem (l : List Nat) (k : Nat) (hk : k ∈ l) :
    l.min?.getD 0 ≤ k := by
  cases hm : l.min? with
  | none =>
      have hnil : l = [] := List.min?_eq_none_iff.mp hm
      simp [hnil] at hk
  | some m =>
      simpa [hm] using (List.min?_eq_some_iff.mp hm).2 k hk

theorem sound_FiniteSearch : FiniteSearch.Goal := by
  intro base xs w
  dsimp only
  let W := width (peak xs)
  let l := (List.range (W + 1)).map (fun k => charge base k xs)
  have hWmem : W ∈ List.range (W + 1) := List.mem_range.mpr (by omega)
  have hminW : l.min?.getD 0 ≤ charge base W xs :=
    min?_getD_le_of_mem l (charge base W xs) (List.mem_map.mpr ⟨W, hWmem, rfl⟩)
  by_cases hw : w ≤ W
  · exact min?_getD_le_of_mem l (charge base w xs)
      (List.mem_map.mpr ⟨w, List.mem_range.mpr (by omega), rfl⟩)
  · have hc := charge_at_width_le base xs w (by omega : W ≤ w)
    exact Nat.le_trans hminW hc

private theorem peak_map_div (xs : List Nat) (d : Nat) :
    peak (xs.map (fun x => x / d)) = peak xs / d := by
  cases hm : xs.max? with
  | none =>
      have hnil : xs = [] := List.max?_eq_none_iff.mp hm
      simp [hnil, peak]
  | some p =>
      have hp := List.max?_eq_some_iff.mp hm
      have hmap : (xs.map (fun x => x / d)).max? = some (p / d) := by
        apply List.max?_eq_some_iff.mpr
        constructor
        · exact List.mem_map.mpr ⟨p, hp.1, rfl⟩
        · intro y hy
          obtain ⟨z, hz, rfl⟩ := List.mem_map.mp hy
          exact Nat.div_le_div_right (hp.2 z hz)
      simp [peak, hm, hmap]

theorem sound_GcdBudget : GcdBudget.Goal := by
  intro xs
  dsimp only
  unfold packedSize
  rw [List.length_map]
  rw [peak_map_div]

/-! ## Rice parameter steps -/

private theorem sub_add_sub (a b c d : Nat) (hb : b ≤ a) (hd : d ≤ c) :
    (a + c) - (b + d) = (a - b) + (c - d) := by omega

private theorem sum_div_le (k : Nat) (xs : List Nat) :
    (xs.map (fun x => x / 2 ^ (k + 1))).sum ≤ (xs.map (fun x => x / 2 ^ k)).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      have hle : x / 2 ^ (k + 1) ≤ x / 2 ^ k := by
        rw [Nat.pow_succ]
        apply Nat.div_le_div_left
        · omega
        · exact Nat.two_pow_pos k
      simp only [List.map_cons, List.sum_cons]
      omega

private theorem sum_div_diff (k : Nat) (xs : List Nat) :
    (xs.map (fun x => x / 2 ^ k)).sum - (xs.map (fun x => x / 2 ^ (k + 1))).sum =
      (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      have hle : x / 2 ^ (k + 1) ≤ x / 2 ^ k := by
        rw [Nat.pow_succ]
        apply Nat.div_le_div_left
        · omega
        · exact Nat.two_pow_pos k
      have hleS := sum_div_le k xs
      simp only [List.map_cons, List.sum_cons]
      rw [sub_add_sub _ _ _ _ hle hleS]
      rw [ih]

private theorem rice_step_iff (k : Nat) (xs : List Nat) :
    ((xs.flatMap (rice (k + 1))).length < (xs.flatMap (rice k)).length ↔
      xs.length < (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum) := by
  rw [rice_flat_length, rice_flat_length]
  have hsum := sum_div_diff k xs
  have hle := sum_div_le k xs
  have hmul : xs.length * (k + 2) = xs.length * (k + 1) + xs.length := by
    rw [show k + 2 = (k + 1) + 1 by omega, Nat.mul_succ]
  rw [hmul]
  omega

theorem sound_RiceStep : RiceStep.Goal := rice_step_iff

private theorem div2_div4 (A : Nat) : A / 2 - A / 4 ≤ A - A / 2 := by
  have hm := Nat.mod_add_div A 4
  have hr : A % 4 < 4 := Nat.mod_lt _ (by decide : 0 < 4)
  have hA : A = 4 * (A / 4) + A % 4 := by omega
  have hdiv2 : A / 2 = 2 * (A / 4) + (A % 4) / 2 := by
    rw [hA]
    rw [show 4 * (A / 4) + A % 4 = A % 4 + 2 * (2 * (A / 4)) by omega]
    rw [Nat.add_mul_div_left _ _ (by decide : 0 < 2)]
    omega
  rw [hdiv2]
  omega

private theorem rice_step_elem (k x : Nat) :
    x / 2 ^ (k + 1) - x / 2 ^ (k + 2) ≤ x / 2 ^ k - x / 2 ^ (k + 1) := by
  have h1 : x / 2 ^ (k + 1) = (x / 2 ^ k) / 2 := by
    rw [Nat.div_div_eq_div_mul, Nat.pow_succ]
  have h2 : x / 2 ^ (k + 2) = (x / 2 ^ k) / 4 := by
    rw [Nat.div_div_eq_div_mul, Nat.pow_add]
  rw [h1, h2]
  exact div2_div4 (x / 2 ^ k)

private theorem rice_step_sum_mono (k : Nat) (xs : List Nat) :
    (xs.map (fun x => x / 2 ^ (k + 1) - x / 2 ^ (k + 2))).sum ≤
      (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      have h := rice_step_elem k x
      omega

private theorem rice_step_sum_mono_ge (k d : Nat) (xs : List Nat) :
    (xs.map (fun x => x / 2 ^ (k + d) - x / 2 ^ (k + d + 1))).sum ≤
      (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum := by
  induction d with
  | zero => simp
  | succ d ih =>
      have hmid := rice_step_sum_mono (k + d) xs
      exact Nat.le_trans hmid ih

private theorem rice_len_mono_at (k : Nat) (xs : List Nat)
    (hstep : (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum ≤ xs.length) :
    (xs.flatMap (rice k)).length ≤ (xs.flatMap (rice (k + 1))).length := by
  rw [rice_flat_length, rice_flat_length]
  have hsum := sum_div_diff k xs
  have hmul : xs.length * (k + 2) = xs.length * (k + 1) + xs.length := by
    rw [show k + 2 = (k + 1) + 1 by omega, Nat.mul_succ]
  rw [hmul]
  omega

private theorem unimodal_aux (k d : Nat) (xs : List Nat)
    (hstep0 : (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum ≤ xs.length) :
    (xs.flatMap (rice k)).length ≤ (xs.flatMap (rice (k + d))).length := by
  induction d with
  | zero => simp
  | succ d ih =>
      have hmid := rice_step_sum_mono_ge k d xs
      have hstep : (xs.map (fun x => x / 2 ^ (k + d) - x / 2 ^ (k + d + 1))).sum ≤ xs.length :=
        Nat.le_trans hmid hstep0
      have hmono := rice_len_mono_at (k + d) xs hstep
      rw [show k + Nat.succ d = k + d + 1 by omega]
      exact Nat.le_trans ih hmono

theorem sound_RiceUnimodal : RiceUnimodal.Goal := by
  intro k xs hstart j hj
  have hstep0 : (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum ≤ xs.length := by
    have hnot : ¬ (xs.flatMap (rice (k + 1))).length < (xs.flatMap (rice k)).length := by omega
    have hnlt : ¬ xs.length < (xs.map (fun x => x / 2 ^ k - x / 2 ^ (k + 1))).sum := by
      intro hn
      apply hnot
      exact (rice_step_iff k xs).mpr hn
    omega
  have h := unimodal_aux k (j - k) xs hstep0
  rwa [show k + (j - k) = j by omega] at h

/-! ## Two stride segments -/

private theorem foldl_gcd_dvd_of (d acc : Nat) (xs : List Nat) (hacc : d ∣ acc)
    (hxs : ∀ x ∈ xs, d ∣ x) : d ∣ xs.foldl Nat.gcd acc := by
  induction xs generalizing acc with
  | nil => exact hacc
  | cons x xs ih =>
      apply ih (Nat.gcd acc x)
      · exact Nat.dvd_gcd hacc (hxs x (by simp))
      · intro y hy
        exact hxs y (by simp [hy])

private theorem peak_map_le_aux (f g : Nat → Nat) (hfg : ∀ x, f x ≤ g x) :
    ∀ xs : List Nat, peak (xs.map f) ≤ peak (xs.map g)
  | [] => by simp [peak]
  | x :: xs => by
      rw [List.map_cons, List.map_cons, peak_cons, peak_cons]
      exact Nat.max_le.mpr ⟨Nat.le_trans (hfg x) (Nat.le_max_left _ _),
        Nat.le_trans (peak_map_le_aux f g hfg xs) (Nat.le_max_right _ _)⟩

private theorem div_le_div_of_dvd (d da x : Nat) (hda : 0 < da) (hdvd : da ∣ d) :
    x / d ≤ x / da := by
  by_cases hd0 : d = 0
  · subst d
    simp
  · have hle : da ≤ d := Nat.le_of_dvd (by omega) hdvd
    exact Nat.div_le_div_left hle hda

private theorem packedSize_map_div_le (xs : List Nat) (d da : Nat)
    (hda : 0 < da) (hdvd : da ∣ d) :
    packedSize (xs.map (fun x => x / d)) ≤ packedSize (xs.map (fun x => x / da)) := by
  have hp : peak (xs.map (fun x => x / d)) ≤ peak (xs.map (fun x => x / da)) :=
    peak_map_le_aux _ _ (fun x => div_le_div_of_dvd d da x hda hdvd) xs
  unfold packedSize
  rw [List.length_map, List.length_map]
  exact byteCount_mono (Nat.mul_le_mul_left xs.length (width_mono hp))

theorem sound_TwoStrideSegments : TwoStrideSegments.Goal := by
  intro a b da db hda hdb hdiva hdivb
  have hdaD : da ∣ divisor a := by
    unfold divisor
    exact foldl_gcd_dvd_of da 0 a ⟨0, by omega⟩ hdiva
  have hdbD : db ∣ divisor b := by
    unfold divisor
    exact foldl_gcd_dvd_of db 0 b ⟨0, by omega⟩ hdivb
  have h1 := packedSize_map_div_le a (divisor a) da hda hdaD
  have h2 := packedSize_map_div_le b (divisor b) db hdb hdbD
  omega

end TinylambOpt.Storage.Compression.IntegerFrames
