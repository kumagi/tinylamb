import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.StorageExecution.Common_OrderedFooters
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

def B : Nat := 257

def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => let p := gen n; p ++ p.flatMap (fun xs => [0 :: xs, 1 :: xs, 2 :: xs, 3 :: xs])

def hpow (xs : List Nat) : Nat := B ^ xs.length % M

def lo (xs : List Nat) : Nat := xs.min?.getD 0

def mask (xs : List Nat) : Nat :=
  xs.foldl (fun a x => a ||| 2 ^ (x % 64)) 0

def minFrom (start : Int) : List Int → Int
  | [] => start
  | x :: xs => min start (minFrom (start + x) xs)

def modulus : Nat := 65521

def fpHash (xs : List Nat) : Nat := xs.foldl (fun h x => (257 * h + x) % modulus) 0

def fpPow (xs : List Nat) : Nat := 257 ^ xs.length % modulus

def rawHash (xs : List Nat) : Nat := xs.foldl (fun h x => 257 * h + x) 0

def steps (xs : List Nat) : List Int :=
  xs.map (fun x => if x % 2 == 0 then ((x / 2 : Nat) : Int) else -((x / 2 + 1 : Nat) : Int))

def wsum (xs : List Nat) : Nat :=
  (xs.zipIdx.map (fun (v, i) => i * v)).sum

def genRuns : Nat → List (List (Nat × Nat))
  | 0 => [[]]
  | n + 1 =>
      let p := genRuns n
      p ++ p.flatMap (fun rs =>
        [(0, 0) :: rs, (0, 1) :: rs, (1, 2) :: rs, (2, 1) :: rs, (7, 3) :: rs, (3, 4) :: rs])

def mn (xs : List Nat) : Nat := xs.min?.getD 0

def sampleGen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => let p := sampleGen n; p ++ p.flatMap (fun xs => [0 :: xs, 1 :: xs, 2 :: xs])

def z (x : Nat) : Bool := x == 0

def P (xs : List Nat) : Nat := B ^ xs.length % M

def changes (xs : List Nat) : Nat :=
  (edges xs).countP (fun p : Nat × Nat => p.1 != p.2)

def suf (xs : List Nat) : Nat := (xs.reverse.takeWhile z).length

def run (xs : List Nat) (i : Nat) : Nat := ((xs.drop i).takeWhile z).length

def d (x : Nat) : Nat := if z x then 1 else 0

theorem cross_nil : cross [] = 0 := by simp [cross]

theorem edges_append (a b : List Nat) (ha : a ≠ []) (hb : b ≠ []) :
    edges (a ++ b) = edges a ++ ((a.getLast ha, b.head hb) :: edges b) := by
  induction a with
  | nil => contradiction
  | cons x xs ih =>
      cases xs with
      | nil =>
          cases b with
          | nil => contradiction
          | cons y ys => simp [edges]
      | cons y ys =>
          have ha' : y :: ys ≠ [] := by simp
          have hih := ih ha'
          cases b with
          | nil => contradiction
          | cons z zs =>
              simp [edges] at hih ⊢
              simpa [List.getLast_cons] using hih

theorem edges_cons (x : Nat) (zs : List Nat) (hzs : zs ≠ []) :
    edges (x :: zs) = (x, zs.head?.getD 0) :: edges zs := by
  cases zs with
  | nil => simp at hzs
  | cons y ys => simp [edges]

theorem edges_append_nonempty (a b : List Nat) (ha : a ≠ []) (hb : b ≠ []) :
    edges (a ++ b) = edges a ++ ((a.getLast?.getD 0, b.head?.getD 0) :: edges b) := by
  induction a with
  | nil => simp at ha
  | cons x xs ih =>
      cases xs with
      | nil =>
          cases b with
          | nil => simp at hb
          | cons y ys => simp [edges, List.getLast?_cons]
      | cons y ys =>
          have hne : (y :: ys) ++ b ≠ [] := by simp
          have hhead : (((y :: ys) ++ b).head?.getD 0) = y := by simp
          rw [show (x :: y :: ys) ++ b = x :: ((y :: ys) ++ b) by simp]
          rw [edges_cons x ((y :: ys) ++ b) hne, hhead]
          rw [edges_cons x (y :: ys) (by simp)]
          rw [ih (by simp)]
          simp [List.getLast?_cons]

theorem flatten_replicate_add (n m : Nat) (xs : List Nat) :
    (List.replicate (n + m) xs).flatten =
      (List.replicate n xs).flatten ++ (List.replicate m xs).flatten := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [show n + 1 + m = (n + m) + 1 by omega, List.replicate_succ,
        List.replicate_succ, List.flatten_cons, ih, List.flatten_cons]
      exact (List.append_assoc _ _ _).symm

theorem flatten_replicate_double (n : Nat) (xs : List Nat) :
    (List.replicate (n * 2) xs).flatten =
      (List.replicate n xs).flatten ++ (List.replicate n xs).flatten := by
  rw [← flatten_replicate_add]
  apply congrArg List.flatten
  apply congrArg (fun n => List.replicate n xs)
  omega

theorem flatten_replicate_rotate (n : Nat) (xs : List Nat) :
    (List.replicate n xs).flatten ++ xs = xs ++ (List.replicate n xs).flatten := by
  induction n with
  | zero => simp
  | succ n ih =>
      simp only [List.replicate_succ, List.flatten_cons]
      calc
        (xs ++ (List.replicate n xs).flatten) ++ xs =
            xs ++ ((List.replicate n xs).flatten ++ xs) := List.append_assoc _ _ _
        _ = xs ++ (xs ++ (List.replicate n xs).flatten) := by rw [ih]

theorem flatten_replicate_double_succ (n : Nat) (xs : List Nat) :
    ((List.replicate n xs).flatten ++ (List.replicate n xs).flatten) ++ xs =
      (List.replicate (n * 2 + 1) xs).flatten := by
  rw [show n * 2 + 1 = (n + n) + 1 by omega, List.replicate_succ,
    List.flatten_cons, flatten_replicate_add]
  let a := (List.replicate n xs).flatten
  calc
    (a ++ a) ++ xs = a ++ (a ++ xs) := List.append_assoc _ _ _
    _ = a ++ (xs ++ a) := by rw [flatten_replicate_rotate]
    _ = xs ++ (a ++ a) := by
      rw [← List.append_assoc, flatten_replicate_rotate, List.append_assoc]

theorem fold_with_acc {σ : Type} (join : σ → σ → σ) (e : σ) (a : σ)
    (hleft : ∀ x, join e x = x) (hright : ∀ x, join x e = x)
    (hassoc : ∀ x y z, join (join x y) z = join x (join y z)) :
    ∀ L : List σ, L.foldl join a = join a (L.foldl join e) := by
  intro L
  induction L generalizing a with
  | nil => simp [hright]
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [hleft x]
      rw [ih (a := join a x)]
      rw [ih (a := x)]
      rw [hassoc]

theorem amend_general {σ : Type} (join : σ → σ → σ) (ref : List Nat → σ) (e : σ)
    (hleft : ∀ x, join e x = x) (hright : ∀ x, join x e = x)
    (hassoc : ∀ x y z, join (join x y) z = join x (join y z)) :
    ∀ (a : σ) (ps : List (List Nat)) i xs, i < ps.length →
      ((ps.set i xs).map ref).foldl join a =
        join (((ps.take i).map ref).foldl join a)
          (join (ref xs) (((ps.drop (i + 1)).map ref).foldl join e)) := by
  intro a ps
  induction ps generalizing a with
  | nil =>
      intro i xs hi
      simp at hi
  | cons p ps ih =>
      intro i xs hi
      cases i with
      | zero =>
          simp only [List.set_cons_zero, List.take_zero, List.map_cons, List.foldl_cons]
          rw [fold_with_acc join e (join a (ref xs)) hleft hright hassoc]
          exact hassoc a (ref xs) ((ps.map ref).foldl join e)
      | succ k =>
          have hk : k < ps.length := by simpa using hi
          simpa [List.set, List.take, List.drop] using ih (join a (ref p)) k xs hk

theorem foldl_or (xs : List Nat) (init : Nat) :
    xs.foldl (fun a x => a ||| 2 ^ (x % 64)) init =
      init ||| xs.foldl (fun a x => a ||| 2 ^ (x % 64)) 0 := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [ih (init ||| 2 ^ (x % 64))]
      simp [ih (2 ^ (x % 64)), Nat.or_assoc]

theorem foldl_reference (h : stitch f) (l : List (List Nat)) (acc : List Nat) :
    List.foldl f.join (f.reference acc) (l.map f.reference) =
      f.reference (acc ++ l.flatten) := by
  induction l generalizing acc with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.foldl, List.flatten_cons]
      rw [h acc p, ih (acc ++ p)]
      simp only [List.append_assoc]

theorem fpPow_append (a b : List Nat) : fpPow (a ++ b) = fpPow a * fpPow b % modulus := by
  simp [fpPow, List.length_append, Nat.pow_add, Nat.mul_mod]

theorem raw_fold (v : Nat) (xs : List Nat) :
    xs.foldl (fun h x => 257 * h + x) v = v * 257 ^ xs.length + rawHash xs := by
  induction xs generalizing v with
  | nil => simp [rawHash]
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [ih]
      have hraw : rawHash (x :: xs) = x * 257 ^ xs.length + rawHash xs := by
        simpa [rawHash] using ih x
      rw [hraw]
      simp [Nat.pow_succ, Nat.add_mul, Nat.mul_assoc, Nat.mul_comm,
        Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]

theorem fold_mod (v : Nat) (hv : v < modulus) (xs : List Nat) :
    xs.foldl (fun h x => (257 * h + x) % modulus) v =
      xs.foldl (fun h x => 257 * h + x) v % modulus := by
  induction xs generalizing v with
  | nil => simp [Nat.mod_eq_of_lt hv]
  | cons x xs ih =>
      simp only [List.foldl_cons]
      have hv' : (257 * v + x) % modulus < modulus := Nat.mod_lt _ (by decide)
      rw [ih ((257 * v + x) % modulus) hv']
      rw [raw_fold, raw_fold]
      simp only [Nat.add_mod, Nat.mul_mod, Nat.mod_mod]

theorem fpHash_eq_raw_mod (xs : List Nat) : fpHash xs = rawHash xs % modulus := by
  simpa [fpHash, rawHash] using fold_mod 0 (by decide : 0 < modulus) xs

theorem raw_append (a b : List Nat) :
    rawHash (a ++ b) = rawHash a * 257 ^ b.length + rawHash b := by
  rw [show rawHash (a ++ b) = b.foldl (fun h x => 257 * h + x) (rawHash a) by
    simp [rawHash, List.foldl_append]]
  exact raw_fold (rawHash a) b

theorem fpHash_append (a b : List Nat) :
    fpHash (a ++ b) = (fpHash a * fpPow b + fpHash b) % modulus := by
  rw [fpHash_eq_raw_mod, fpHash_eq_raw_mod, fpHash_eq_raw_mod, fpPow, raw_append]
  simp only [Nat.add_mod, Nat.mul_mod, Nat.mod_mod]

theorem repeatPower_of_stitch {σ : Type} (f : Fold σ) (h : stitch f) : repeatPower f := by
  intro xs n
  induction n using Nat.strongRecOn with
  | _ k ih =>
    unfold repeatState
    by_cases hk : k = 0
    · simp [hk]
    · simp only [hk, dite_false]
      have hdiv : k / 2 < k := Nat.div_lt_self (by omega) (by decide)
      have ih2 := ih (k / 2) hdiv
      let a := repeatState f (f.reference xs) (k / 2)
      have ha' : a = f.reference (List.replicate (k / 2) xs).flatten := by simpa [a] using ih2
      have hjoin : f.join a a = f.reference ((List.replicate (k / 2) xs).flatten ++ (List.replicate (k / 2) xs).flatten) := by
        rw [ha']; exact h _ _
      have hrep2 : (List.replicate (k / 2) xs).flatten ++ (List.replicate (k / 2) xs).flatten =
          (List.replicate (k / 2 * 2) xs).flatten := by
        rw [← List.flatten_append]
        congr 1
        rw [show k / 2 * 2 = k / 2 + k / 2 by omega, ← List.replicate_append_replicate]
      by_cases he : k % 2 = 0
      · have hk2 : k / 2 * 2 = k := by omega
        have hcond : (k % 2 == 0) = true := by simp [he]
        simp only [hcond, ite_true]
        change f.join a a = f.reference (List.replicate k xs).flatten
        rw [hjoin, hrep2, hk2]
      · have hodd : k % 2 = 1 := by omega
        have hk1 : k = k / 2 * 2 + 1 := by omega
        have hcond : (k % 2 == 0) = false := by simp [hodd]
        simp only [hcond]
        change f.join (f.join a a) (f.reference xs) = f.reference (List.replicate k xs).flatten
        rw [hjoin, hrep2, h]
        congr 1
        rw [hk1, show k / 2 * 2 + 1 = (k / 2 + k / 2) + 1 by omega, ← List.replicate_append_replicate,
            List.flatten_append, List.replicate_one, List.flatten_singleton]
        have heq : (k / 2 + k / 2 + 1) / 2 * 2 = k / 2 + k / 2 := by omega
        simp [heq]

theorem runInput_of_stitch {σ : Type} (f : Fold σ) (h : stitch f) :
    runInput f := by
  intro rs
  have gen : ∀ (l : List (Nat × Nat)) (acc : List Nat),
      List.foldl f.join (f.reference acc)
        (l.map (fun (v, n) => repeatState f (f.reference [v]) n)) =
      f.reference (acc ++ l.flatMap (fun (v, n) => List.replicate n v)) := by
    intro l
    induction l with
    | nil => intro acc; simp
    | cons r rs ih =>
      obtain ⟨v, n⟩ := r
      intro acc
      simp only [List.map_cons, List.foldl, List.flatMap_cons]
      rw [repeatPower_of_stitch f h]
      rw [h acc (List.replicate n [v]).flatten]
      have hflat : (List.replicate n [v]).flatten = List.replicate n v := by
        induction n with
        | zero => simp
        | succ n ih2 => simp [List.replicate_succ, ih2]
      rw [hflat, ih (acc ++ List.replicate n v)]
      simp [List.append_assoc]
  simpa using gen rs []

theorem treeReduce_of_stitch {σ : Type} (f : Fold σ) (h : stitch f) : treeReduce f := by
  intro t
  induction t with
  | leaf xs => rfl
  | node a b iha ihb =>
      change f.join (rootState f a) (rootState f b) = f.reference (plain a ++ plain b)
      rw [iha, ihb, h]

theorem edges_append_cons (xs : List Nat) (y : Nat) (ys : List Nat) :
    ∀ x : Nat, edges ((x :: xs) ++ (y :: ys)) =
      edges (x :: xs) ++ (((x :: xs).getLast?.getD x, y) :: edges (y :: ys)) := by
  induction xs with
  | nil =>
      intro x
      simp [edges, List.getLast?_cons]
  | cons z zs ih =>
      intro x
      rw [show edges ((x :: z :: zs) ++ (y :: ys)) = (x, z) :: edges ((z :: zs) ++ (y :: ys)) by
        simp [edges]]
      rw [show edges (x :: z :: zs) = (x, z) :: edges (z :: zs) by simp [edges]]
      rw [ih z]
      simp [List.getLast?_cons]

theorem scanl_min?_some (start : Int) (l : List Int) :
    ∃ m, (l.scanl (· + ·) start).min? = some m := by
  cases l with
  | nil => exact ⟨start, by simp⟩
  | cons x xs => simp [List.scanl_cons]

theorem fold_or_shift (xs : List Nat) (p q : Nat) :
    xs.foldl (fun a x => a ||| 2 ^ (x % 64)) (p ||| q) =
      p ||| xs.foldl (fun a x => a ||| 2 ^ (x % 64)) q := by
  induction xs generalizing p q with
  | nil => simp
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [show (p ||| q) ||| 2 ^ (x % 64) = p ||| (q ||| 2 ^ (x % 64)) by
        simp [Nat.or_assoc]]
      exact ih p (q ||| 2 ^ (x % 64))

theorem mask_append (a b : List Nat) : mask (a ++ b) = mask a ||| mask b := by
  unfold mask
  rw [List.foldl_append]
  rw [show (List.foldl (fun a x => a ||| 2 ^ (x % 64)) 0 a) =
      (List.foldl (fun a x => a ||| 2 ^ (x % 64)) 0 a ||| 0) by simp]
  rw [fold_or_shift]
  simp

theorem tw_len_eq_iff_all (p : Nat → Bool) (l : List Nat) :
    (l.takeWhile p).length = l.length ↔ l.all p = true := by
  induction l with
  | nil => simp
  | cons y ys ih => by_cases h : p y <;> simp [h, ih]

theorem takeWhile_length_le (p : Nat → Bool) (l : List Nat) :
    (l.takeWhile p).length ≤ l.length := by
  induction l with
  | nil => simp
  | cons y ys ih => by_cases h : p y <;> simp [h] <;> omega

theorem flatMap_eq_map_flatten {α β : Type} (f : α → List β) (rs : List α) :
    rs.flatMap f = (rs.map f).flatten := by
  induction rs with
  | nil => simp
  | cons a rs ih => simp [ih]

theorem replicate_singleton_flatten (v n : Nat) :
    (List.replicate n [v]).flatten = List.replicate n v := by
  induction n with
  | zero => simp
  | succ n => simp

theorem suf_eq_length_iff_all (xs : List Nat) :
    suf xs = xs.length ↔ xs.all z = true := by
  unfold suf
  rw [← List.length_reverse (as := xs)]
  simpa [List.all_reverse] using (tw_len_eq_iff_all z xs.reverse)

theorem suf_le_length (xs : List Nat) : suf xs ≤ xs.length := by
  unfold suf
  rw [← List.length_reverse (as := xs)]
  exact takeWhile_length_le z xs.reverse

theorem max?_none_iff_nil (l : List Nat) : l.max? = none ↔ l = [] := by
  cases l with
  | nil => simp
  | cons y ys => simp [List.max?_cons]

def step (st : Nat × Nat × Nat × Nat) (x : Nat) : Nat × Nat × Nat × Nat :=
  match st with
  | (n, p, t, l) =>
      (n + 1, if p == n then n + d x else p,
        if z x then t + 1 else 0, max l (if z x then t + 1 else 0))

theorem hpow_append (a b : List Nat) : hpow (a ++ b) = hpow a * hpow b % M := by
  simp [hpow, List.length_append, Nat.pow_add, Nat.mul_mod]

theorem reorderNeighbors_of_stitch {σ : Type} (f : Fold σ) (h : stitch f) :
    reorderNeighbors f := by
  intro pre a b suf hcomm
  have stepCtx : ∀ x y : List Nat,
      f.reference (pre ++ x ++ y ++ suf) =
        f.join (f.join (f.reference pre) (f.join (f.reference x) (f.reference y)))
          (f.reference suf) := by
    intro x y
    rw [show pre ++ x ++ y ++ suf = (pre ++ (x ++ y)) ++ suf by simp [List.append_assoc]]
    rw [← h, ← h, ← h]
  rw [stepCtx a b, stepCtx b a, hcomm]

end TinylambOpt.ResearchProofs.StorageExecution.Common_OrderedFooters
