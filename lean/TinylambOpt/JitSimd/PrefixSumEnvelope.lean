import Std

/-!
Peak-envelope overflow certificate for unchecked signed `SUM` accumulation
(`expression/jit.hpp` `CanUseUncheckedSum`).

Proves `SignedSum.PeakEnvelope.sound`: given an incoming signed accumulator `s` that fits in
a `w`-bit two's-complement range `[-2^(w-1), 2^(w-1))`, every intermediate running sum over
a nullable row batch `rs` stays in range (`cert SignedSum.update w s rs = true`) if and only
if `s` shifted by the minimum and maximum partial sums of `rs` stays within
`[-2^(w-1), 2^(w-1))`. This licenses hoisting per-row overflow checks to a single block-level
envelope check before running an unchecked SIMD/JIT sum loop.
-/

namespace TinylambOpt.JitSimd.PrefixSumEnvelope

def limit (w : Nat) : Int := 2 ^ (w - 1)

def fits (w : Nat) (v : Int) : Bool := -limit w ≤ v && v < limit w

abbrev Row := Option Int
abbrev Aff := Int × Int
abbrev Kernel := Row → Aff

def apply (f : Aff) (s : Int) : Int := f.1 * s + f.2

def compose (later early : Aff) : Aff := (later.1 * early.1, later.1 * early.2 + later.2)

def prefixes (k : Kernel) (rs : List Row) : List Aff :=
  (rs.map k).scanl (fun f g => compose g f) (1, 0)

def cert (k : Kernel) (w : Nat) (s : Int) (rs : List Row) : Bool :=
  ((prefixes k rs).drop 1).all (fun f => fits w (apply f s))

namespace SignedSum

/-- Nullable running SUM with arbitrary incoming total. -/
def update : Kernel := fun r => (1, r.getD 0)

def PeakEnvelope.Goal : Prop := ∀ w s rs,
  let ps := (rs.map (·.getD 0)).scanl (· + ·) 0
  fits w s → (cert update w s rs = true ↔
    -limit w ≤ s + ps.min?.getD 0 ∧ s + ps.max?.getD 0 < limit w)

end SignedSum

private theorem fits_true (w : Nat) (v : Int) :
    fits w v = true ↔ -limit w ≤ v ∧ v < limit w := by
  simp [fits, Bool.and_eq_true]

private theorem apply_compose (later early : Aff) (s : Int) :
    apply (compose later early) s = apply later (apply early s) := by
  cases later
  cases early
  simp only [apply, compose]
  rw [Int.mul_add, Int.mul_assoc, ← Int.add_assoc]

private theorem compose_id_right (f : Aff) : compose f (1, 0) = f := by
  cases f
  simp [compose]

/-- All accumulator values seen by the loop, starting with the incoming one. -/
private def states (k : Kernel) (s : Int) : List Row → List Int
  | [] => [s]
  | r :: rs => s :: states k (apply (k r) s) rs

private theorem states_cons (k : Kernel) (s : Int) (r : Row) (rs : List Row) :
    states k s (r :: rs) = s :: states k (apply (k r) s) rs :=
  rfl

private theorem scanl_apply_from (fs : List Aff) (A : Aff) (s : Int) :
    (fs.scanl (fun f g => compose g f) A).map (fun f => apply f s) =
      fs.scanl (fun x f => apply f x) (apply A s) := by
  induction fs generalizing A s with
  | nil => simp
  | cons f fs ih =>
      rw [List.scanl_cons, List.map_cons, List.scanl_cons]
      congr 1
      rw [ih (compose f A) s, apply_compose]

private theorem states_eq_scanl (k : Kernel) (s : Int) (rs : List Row) :
    states k s rs = (rs.map k).scanl (fun x f => apply f x) s := by
  induction rs generalizing s with
  | nil => simp [states]
  | cons r rs ih =>
      rw [states_cons, List.map_cons, List.scanl_cons, ih]

private theorem cert_states (k : Kernel) (w : Nat) (s : Int) (rs : List Row) :
    cert k w s rs = ((states k s rs).drop 1).all (fits w) := by
  unfold cert prefixes
  have h := scanl_apply_from (rs.map k) (1, 0) s
  have hdrop := congrArg (List.drop 1) h
  rw [← List.map_drop] at hdrop
  change (List.drop 1 ((rs.map k).scanl (fun f g => compose g f) (1, 0))).all
      (fits w ∘ fun f => apply f s) =
    ((states k s rs).drop 1).all (fits w)
  rw [← List.all_map, hdrop, states_eq_scanl]
  simp [apply]

private def minMaxAux : List Int → Int × Int
  | [] => (0, 0)
  | [x] => (x, x)
  | x :: y :: xs => let p := minMaxAux (y :: xs); (min x p.1, max x p.2)

private theorem min?_eq_aux : ∀ l : List Int, l.min?.getD 0 = (minMaxAux l).1 := by
  intro l
  induction l with
  | nil => rfl
  | cons x xs ih =>
      cases xs with
      | nil => simp [minMaxAux]
      | cons y ys =>
          cases hm : (y :: ys).min? with
          | none => simp at hm
          | some m =>
              have hmval : m = (minMaxAux (y :: ys)).1 := by
                rw [← ih, hm]
                simp
              simp [List.min?_cons, hm, hmval, minMaxAux]

private theorem max?_eq_aux : ∀ l : List Int, l.max?.getD 0 = (minMaxAux l).2 := by
  intro l
  induction l with
  | nil => rfl
  | cons x xs ih =>
      cases xs with
      | nil => simp [minMaxAux]
      | cons y ys =>
          cases hm : (y :: ys).max? with
          | none => simp at hm
          | some m =>
              have hmval : m = (minMaxAux (y :: ys)).2 := by
                rw [← ih, hm]
                simp
              simp [List.max?_cons, hm, hmval, minMaxAux]

private theorem all_fits_aux (w : Nat) (s : Int) (hs : fits w s = true) :
    ∀ l : List Int,
      l.all (fun p => fits w (s + p)) = true ↔
        -limit w ≤ s + (minMaxAux l).1 ∧ s + (minMaxAux l).2 < limit w := by
  intro l
  induction l with
  | nil =>
      simp [minMaxAux]
      have hs' := (fits_true w s).mp hs
      omega
  | cons x xs ih =>
      cases xs with
      | nil =>
          simp [minMaxAux, fits_true]
      | cons y ys =>
          change ((fits w (s + x) && (y :: ys).all (fun p => fits w (s + p))) = true) ↔
            -limit w ≤ s + min x (minMaxAux (y :: ys)).1 ∧
              s + max x (minMaxAux (y :: ys)).2 < limit w
          rw [Bool.and_eq_true, ih, fits_true]
          constructor
          · rintro ⟨hx, hmin, hmax⟩
            constructor
            · have hmn := Int.min_le_left x (minMaxAux (y :: ys)).1
              omega
            · have hmx := Int.le_max_left x (minMaxAux (y :: ys)).2
              omega
          · rintro ⟨hlo, hhi⟩
            have hmn := Int.min_le_left x (minMaxAux (y :: ys)).1
            have hmx := Int.le_max_left x (minMaxAux (y :: ys)).2
            constructor <;> constructor <;> omega

private theorem states_signedSum (s : Int) :
    ∀ rs : List Row, states SignedSum.update s rs =
      (rs.map (fun r => r.getD 0)).scanl (fun x y : Int => x + y) s := by
  intro rs
  induction rs generalizing s with
  | nil => simp [states]
  | cons r rs ih =>
      rw [states_cons, List.map_cons, List.scanl_cons, ih]
      simp [SignedSum.update, apply]

private theorem scanl_add_shift (l : List Int) (s : Int) :
    l.scanl (fun x y : Int => x + y) s =
      (l.scanl (fun x y : Int => x + y) 0).map (fun x => s + x) := by
  induction l generalizing s with
  | nil => simp
  | cons a t ih =>
      rw [List.scanl_cons, List.scanl_cons, List.map_cons]
      rw [ih (s + a)]
      have hzero : (0 : Int) + a = a := by omega
      rw [hzero, ih a, List.map_map]
      simp only [Int.add_zero]
      change s :: List.map (fun x : Int => s + a + x) (List.scanl (fun x y : Int => x + y) 0 t) =
        s :: List.map (fun x : Int => s + (a + x)) (List.scanl (fun x y : Int => x + y) 0 t)
      congr 1
      apply List.map_congr_left
      intro x _
      omega

private theorem cert_signedSum_ps (w : Nat) (s : Int) (rs : List Row) (hs : fits w s = true) :
    cert SignedSum.update w s rs =
      ((rs.map (fun r => r.getD 0)).scanl (fun x y : Int => x + y) 0).all
        (fun p => fits w (s + p)) := by
  rw [cert_states, states_signedSum, scanl_add_shift, ← List.map_drop, List.all_map]
  generalize hps : (List.scanl (fun x y : Int => x + y) 0 (List.map (fun r => r.getD 0) rs)) = ps
  cases ps with
  | nil => simp
  | cons x xs =>
      have hx : x = 0 := by
        have hh := congrArg List.head? hps
        simp at hh
        omega
      rw [hx]
      rw [List.drop_cons (by decide : 0 < 1)]
      simp only [Nat.sub_self, List.drop_zero]
      rw [List.all_cons]
      rw [show fits w (s + 0) = true by simpa using hs]
      simp
      apply List.all_congr rfl
      intro y
      rfl

theorem SignedSum.PeakEnvelope.sound : SignedSum.PeakEnvelope.Goal := by
  intro w s rs
  dsimp only
  intro hs
  rw [cert_signedSum_ps w s rs hs, min?_eq_aux, max?_eq_aux]
  exact all_fits_aux w s hs _

end TinylambOpt.JitSimd.PrefixSumEnvelope
