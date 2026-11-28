import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1a47c8085c
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
def bcStep (n : Nat) (edge : Nat → Nat → Nat) (done : Nat)
    (suffix : Array Nat) : Array Nat :=
  let start := n - done - 1
  suffix.push (((List.range (done + 1)).map (fun d =>
    edge start (start + d + 1) + suffix[done - d]?.getD 0)).min?.getD 0)

def bcBody (n : Nat) (edge : Nat → Nat → Nat) (done : Nat)
    (suffix : Array Nat) : Id (ForInStep (Array Nat)) :=
  pure (.yield (bcStep n edge done suffix))

def bcRun (n : Nat) (edge : Nat → Nat → Nat) : Nat → Nat → Array Nat → Array Nat
  | _, 0, suffix => suffix
  | done, r + 1, suffix => bcRun n edge (done + 1) r (bcStep n edge done suffix)

def blockCost (edge : Nat → Nat → Nat) (start : Nat) (bs : List (List Nat)) : Nat :=
  match bs with
  | [] => 0
  | b :: rest => edge start (start + b.length) + blockCost edge (start + b.length) rest

def segCost (f : Writer) (fee price : Nat) (xs : List Nat) (a b : Nat) : Nat :=
  fee + chosen f ((xs.drop a).take (b - a)) + price * (b - a) ^ 2

def obj (f : Writer) (fee price : Nat) (ps : List (List Nat)) : Nat :=
  charge f fee ps + price * seekWork ps

theorem min?_getD_le_mem_nat (l : List Nat) (x : Nat) (hx : x ∈ l) :
    l.min?.getD 0 ≤ x := by
  cases l with
  | nil => simp at hx
  | cons y ys =>
      have hs : (y :: ys).min? ≠ none := by
        intro hnone
        have : (y :: ys) = [] := List.min?_eq_none_iff.mp hnone
        simp at this
      rcases hmn : (y :: ys).min? with _ | M
      · simp [hmn] at hs
      · exact ((List.le_min?_iff hmn).1 (Nat.le_refl _)) x hx

theorem min?_attained (l : List Nat) (x : Nat) (hx : x ∈ l) :
    ∃ v ∈ l, v = l.min?.getD 0 := by
  cases h : l.min? with
  | none =>
      have : l = [] := List.min?_eq_none_iff.mp h
      subst this
      simp at hx
  | some v =>
      exact ⟨v, (List.min?_eq_some_iff.mp h).1, by simp⟩

theorem parts_ne_nil (xs : List Nat) : parts xs ≠ [] := by
  induction xs with
  | nil => simp [parts]
  | cons x xs ih =>
      intro h
      have hall := List.flatMap_eq_nil_iff.mp h
      cases hp : parts xs with
      | nil => exact ih hp
      | cons ps rest =>
          have hps := hall ps (by simp [hp])
          cases ps <;> simp at hps

theorem parts_exists (xs : List Nat) : ∃ ps, ps ∈ parts xs := by
  cases h : parts xs with
  | nil => exact (parts_ne_nil xs h).elim
  | cons ps rest => exact ⟨ps, by simp⟩

theorem parts_flatten (xs : List Nat) (ps : List (List Nat))
    (h : ps ∈ parts xs) : ps.flatten = xs := by
  induction xs generalizing ps with
  | nil =>
      simp [parts] at h
      simp [h]
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨ps', hps', hmem⟩
      have hflat := ih ps' hps'
      match ps', hmem with
      | [], hmem =>
          simp at hmem
          subst hmem
          simp [hflat]
      | a :: rest, hmem =>
          rw [List.flatten_cons] at hflat
          simp only [List.mem_cons, List.not_mem_nil, or_false] at hmem
          rcases hmem with rfl | rfl <;> simp [hflat]

theorem parts_append (a b : List Nat) (pa pb : List (List Nat))
    (ha : pa ∈ parts a) (hb : pb ∈ parts b) : pa ++ pb ∈ parts (a ++ b) := by
  induction a generalizing pa with
  | nil =>
      simp [parts] at ha
      subst pa
      simpa using hb
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at ha
      rcases ha with ⟨ps', hps', hmem⟩
      have hrec : ps' ++ pb ∈ parts (xs ++ b) := ih ps' hps'
      simp only [List.cons_append, parts, List.mem_flatMap]
      refine ⟨ps' ++ pb, hrec, ?_⟩
      match ps', hmem with
      | [], hmem =>
          simp at hmem
          subst hmem
          cases pb <;> simp
      | a1 :: rest, hmem =>
          simp only [List.mem_cons, List.not_mem_nil, or_false] at hmem
          rcases hmem with rfl | rfl <;> cases pb <;> simp_all

theorem nil_mem_parts_nil {xs : List Nat} (h : [] ∈ parts xs) : xs = [] := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨qs, hqs, hmem⟩
      cases qs with
      | nil => simp at hmem
      | cons a rest => simp at hmem

theorem bc_loop (n : Nat) (edge : Nat → Nat → Nat) (done r : Nat)
    (suffix : Array Nat) (hsum : done + r = n) :
    forIn (List.range' done r) suffix (bcBody n edge) =
      pure (bcRun n edge done r suffix) := by
  induction r generalizing done suffix with
  | zero => simp [bcRun]
  | succ r ih =>
      simp only [List.range'_succ, List.forIn_cons, bcBody]
      change forIn (List.range' (done + 1) r) (bcStep n edge done suffix)
        (bcBody n edge) = pure (bcRun n edge done (r + 1) suffix)
      simpa [bcRun] using ih (done + 1) (bcStep n edge done suffix) (by omega)

theorem blockCost_segCost_of_flatten (f : Writer) (fee price : Nat)
    (xs : List Nat) (start : Nat) (ps : List (List Nat))
    (hflat : ps.flatten = xs.drop start) :
    blockCost (segCost f fee price xs) start ps =
      (ps.map (fun p => fee + chosen f p + price * p.length ^ 2)).sum := by
  induction ps generalizing start xs with
  | nil => simp [blockCost]
  | cons p rest ih =>
      have hfl : p ++ rest.flatten = xs.drop start := by simpa using hflat
      have hptake : (xs.drop start).take p.length = p := by
        rw [← hfl]
        simp
      have hdrop1 : (xs.drop start).drop p.length = rest.flatten := by
        rw [← hfl]
        simp
      have hdrop : xs.drop (start + p.length) = rest.flatten := by
        simpa [List.drop_drop] using hdrop1
      simp only [blockCost, segCost, hptake, Nat.add_sub_cancel_left]
      rw [ih (start := start + p.length) (xs := xs) hdrop.symm]
      simp

theorem minObj_le (f : Writer) (fee price : Nat) (xs : List Nat) (ps : List (List Nat))
    (hps : ps ∈ parts xs) : ((parts xs).map (obj f fee price)).min?.getD 0 ≤ obj f fee price ps := by
  exact min?_getD_le_mem_nat _ _ (List.mem_map.mpr ⟨ps, hps, rfl⟩)

theorem mergeSort_head_min {α : Type} (le : α → α → Bool)
    (trans : ∀ a b c : α, le a b = true → le b c = true → le a c = true)
    (total : ∀ a b : α, (le a b || le b a) = true)
    {l : List α} {a : α} {t : List α} (h : l.mergeSort le = a :: t) :
    ∀ b ∈ l, le a b = true := by
  have hs := List.pairwise_mergeSort trans total l
  rw [h] at hs
  have hhead : ∀ b ∈ t, le a b = true := (List.pairwise_cons.mp hs).1
  intro b hb
  have hb' : b ∈ l.mergeSort le := by simpa using hb
  rw [h] at hb'
  simp only [List.mem_cons] at hb'
  rcases hb' with rfl | hbt
  · simpa using total b b
  · exact hhead b hbt

theorem plan_mem_parts (f : Writer) (fee price : Nat) (xs : List Nat) :
    plan f fee price xs ∈ parts xs := by
  let le := fun a b => decide (obj f fee price a ≤ obj f fee price b)
  change ((parts xs).mergeSort le).head?.getD [] ∈ parts xs
  cases hm : (parts xs).mergeSort le with
  | nil =>
      have hlen := List.length_mergeSort (parts xs) (le := le)
      rw [hm] at hlen
      exact (parts_ne_nil xs (List.length_eq_zero_iff.mp hlen.symm)).elim
  | cons a t =>
      change a ∈ parts xs
      have hmem : a ∈ (parts xs).mergeSort le := by
        rw [hm]
        exact List.mem_cons_self
      exact List.mem_mergeSort.mp hmem

theorem plan_min (f : Writer) (fee price : Nat) (xs : List Nat) (ps : List (List Nat))
    (hps : ps ∈ parts xs) :
    obj f fee price (plan f fee price xs) ≤ obj f fee price ps := by
  let le := fun a b => decide (obj f fee price a ≤ obj f fee price b)
  have htrans : ∀ a b c : List (List Nat), le a b = true → le b c = true → le a c = true := by
    intro a b c hab hbc
    exact decide_eq_true (Nat.le_trans (of_decide_eq_true hab) (of_decide_eq_true hbc))
  have htotal : ∀ a b : List (List Nat), (le a b || le b a) = true := by
    intro a b
    by_cases h : obj f fee price a ≤ obj f fee price b
    · simp [le, h]
    · have h' : obj f fee price b ≤ obj f fee price a := Nat.le_of_not_ge h
      simp [le, h, h']
  have hne : (parts xs).mergeSort le ≠ [] := by
    intro hm
    have hlen := List.length_mergeSort (parts xs) (le := le)
    rw [hm] at hlen
    exact parts_ne_nil xs (List.length_eq_zero_iff.mp hlen.symm)
  cases hm : (parts xs).mergeSort le with
  | nil => exact (hne hm).elim
  | cons a t =>
      have hle := mergeSort_head_min le htrans htotal hm ps hps
      have hnat : obj f fee price a ≤ obj f fee price ps := of_decide_eq_true hle
      change obj f fee price (((parts xs).mergeSort le).head?.getD []) ≤ obj f fee price ps
      rw [hm]
      exact hnat

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1a47c8085c
