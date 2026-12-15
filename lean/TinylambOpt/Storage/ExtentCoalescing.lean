import Std

/-!
# Extent coalescing for contiguous byte-addressable gather plans

Models physical read coalescing on an immutable column (`table/tlcs_file.cpp:5725-5795`):
requested row ordinals are normalized (`points xs = xs.eraseDups.mergeSort`) and
grouped into covering inclusive extents `[a, b]`. Under the contiguous disk cost
model `price fee a b = fee + (b + 1 - a)` (a fixed seek fee plus transferred
bytes), a gap of `b - a - 1` unrequested elements between consecutive requests
`a < b` is bridged iff `b - a - 1 ≤ fee`.

Proved theorems (pure constructive):
- `bridgeGap_sound`: exact break-even rule for two requests (`y - x - 1 ≤ fee`).
- `positiveGapRule_sound`: closed-form optimal cost equals
  `ks.length + (if ks.isEmpty then 0 else fee) + ∑ min fee (b - a - 1)` over
  adjacent gaps `(a, b)` of `ks = points xs`.
- `leastCost_sound`: the `O(n²)` suffix dynamic program `dp` matches exhaustive
  minimum cost `cost (price fee) (choose (price fee) xs)` for every input.
-/

namespace TinylambOpt.Storage.ExtentCoalescing

abbrev Price := Nat → Nat → Nat
abbrev Extent := Nat × Nat

/-- Normalize requested ordinals into sorted deduplicated points. -/
def points (xs : List Nat) : List Nat :=
  xs.eraseDups.mergeSort

/-- All valid partitions of sorted points into consecutive covering extents. -/
def covers : List Nat → List (List Extent)
  | [] => [[]]
  | x :: xs =>
      (covers xs).flatMap (fun ps =>
        match ps with
        | [] => [[(x, x)]]
        | (_, b) :: rest => [(x, x) :: ps, (x, b) :: rest])

def cost (f : Price) (ps : List Extent) : Nat :=
  (ps.map (fun (a, b) => f a b)).sum

/-- Exhaustive minimum-cost gather plan over `covers (points xs)`. -/
def choose (f : Price) (xs : List Nat) : List Extent :=
  ((covers (points xs)).mergeSort (fun a b => cost f a ≤ cost f b)).head?.getD []

/-- Minimum segmentation cost over `[0, n)` via suffix dynamic programming. -/
def boundaryCost (n : Nat) (edge : Nat → Nat → Nat) : Nat := Id.run do
  let mut suffix := #[0]
  for done in List.range n do
    let start := n - done - 1
    let options := (List.range (done + 1)).map fun d =>
      edge start (start + d + 1) + suffix[done - d]?.getD 0
    suffix := suffix.push (options.min?.getD 0)
  return suffix.back?.getD 0

def dp (f : Price) (ks : List Nat) : Nat :=
  let keys := ks.toArray
  boundaryCost keys.size fun a b => f (keys[a]?.getD 0) (keys[b - 1]?.getD 0)

def span (a b : Nat) : Nat := b + 1 - a

/-- Contiguous byte-addressable disk cost: fixed seek fee plus extent span. -/
def price (seekFee a b : Nat) : Nat := seekFee + span a b

def LeastCost.Goal : Prop :=
  ∀ (seekFee : Nat) (xs : List Nat),
    dp (price seekFee) (points xs) = cost (price seekFee) (choose (price seekFee) xs)

def PositiveGapRule.Goal : Prop :=
  ∀ (fee : Nat) (xs : List Nat),
    let ks := points xs
    let gaps := ks.zip (ks.drop 1)
    cost (price fee) (choose (price fee) xs) =
      ks.length + (if ks.isEmpty then 0 else fee) + (gaps.map (fun (a, b) => min fee (b - a - 1))).sum

def BridgeGap.Goal : Prop :=
  ∀ (fee x y : Nat), x < y →
    (price fee x y ≤ price fee x x + price fee y y ↔ y - x - 1 ≤ fee)

/-! ## Common `covers` / `coverMin` / `choose` characterization -/

private def coverMin (f : Price) (xs : List Nat) : Nat :=
  ((covers xs).map (cost f)).min?.getD 0

private theorem covers_nonempty (xs : List Nat) : ∃ ps, ps ∈ covers xs := by
  induction xs with
  | nil => exact ⟨[], by simp [covers]⟩
  | cons x xs ih =>
      obtain ⟨q, hq⟩ := ih
      cases q with
      | nil => exact ⟨[(x, x)], List.mem_flatMap.mpr ⟨[], hq, by simp⟩⟩
      | cons e rest => exact ⟨(x, x) :: e :: rest, List.mem_flatMap.mpr ⟨e :: rest, hq, by simp⟩⟩

private theorem covers_ne_nil (xs : List Nat) : covers xs ≠ [] := by
  obtain ⟨ps, hps⟩ := covers_nonempty xs
  intro h; simp [h] at hps

private theorem coverMin_le {f : Price} {xs : List Nat} {ps : List Extent}
    (h : ps ∈ covers xs) : coverMin f xs ≤ cost f ps := by
  obtain ⟨q, hq⟩ := covers_nonempty xs
  have hne : (covers xs).map (cost f) ≠ [] := by
    intro he; have : cost f q ∈ (covers xs).map (cost f) := List.mem_map.mpr ⟨q, hq, rfl⟩
    simp [he] at this
  unfold coverMin
  cases hm : ((covers xs).map (cost f)).min? with
  | none => exact False.elim (hne (List.min?_eq_none_iff.mp hm))
  | some n => exact (List.min?_eq_some_iff.mp hm).2 _ (List.mem_map.mpr ⟨ps, h, rfl⟩)

private theorem coverMin_attained {f : Price} {xs : List Nat} :
    ∃ ps, ps ∈ covers xs ∧ cost f ps = coverMin f xs := by
  obtain ⟨q, hq⟩ := covers_nonempty xs
  have hne : (covers xs).map (cost f) ≠ [] := by
    intro he; have : cost f q ∈ (covers xs).map (cost f) := List.mem_map.mpr ⟨q, hq, rfl⟩
    simp [he] at this
  unfold coverMin
  cases hm : ((covers xs).map (cost f)).min? with
  | none => exact False.elim (hne (List.min?_eq_none_iff.mp hm))
  | some n =>
      obtain ⟨hn, _⟩ := List.min?_eq_some_iff.mp hm
      obtain ⟨ps, hps, rfl⟩ := List.mem_map.mp hn
      exact ⟨ps, hps, rfl⟩

private theorem choose_mem_covers (f : Price) (xs : List Nat) :
    choose f xs ∈ covers (points xs) := by
  unfold choose
  let le := fun a b => decide (cost f a ≤ cost f b)
  have hperm := List.mergeSort_perm (covers (points xs)) le
  have hne' : (covers (points xs)).mergeSort le ≠ [] := by
    intro h
    have := hperm.symm.length_eq
    rw [h] at this; simp at this
    exact covers_ne_nil (points xs) this
  cases h : (covers (points xs)).mergeSort le with
  | nil => exact absurd h hne'
  | cons hd tl =>
      have hmem : hd ∈ (covers (points xs)).mergeSort le := by simp [h]
      rw [List.mem_mergeSort] at hmem
      simpa [le, h] using hmem

private theorem choose_le (f : Price) (xs : List Nat) (ps : List Extent)
    (hmem : ps ∈ covers (points xs)) : cost f (choose f xs) ≤ cost f ps := by
  unfold choose
  let le := fun a b => decide (cost f a ≤ cost f b)
  have hpair : List.Pairwise (fun a b => le a b = true) ((covers (points xs)).mergeSort le) :=
    List.pairwise_mergeSort
      (fun a b c hab hbc => by simp only [le, decide_eq_true_eq] at *; exact Nat.le_trans hab hbc)
      (fun a b => by simp only [le, Bool.or_eq_true, decide_eq_true_eq]; exact Nat.le_total _ _) _
  have hmem' : ps ∈ (covers (points xs)).mergeSort le := List.mem_mergeSort.mpr hmem
  cases h : (covers (points xs)).mergeSort le with
  | nil => simp [h] at hmem'
  | cons hd tl =>
      simp only [List.head?_cons, Option.getD_some]
      rw [h] at hmem' hpair
      rw [List.pairwise_cons] at hpair
      rcases List.mem_cons.mp hmem' with rfl | htl
      · exact Nat.le_refl _
      · simpa [le] using hpair.1 ps htl

private theorem choose_cost_eq_coverMin (f : Price) (xs : List Nat) :
    cost f (choose f xs) = coverMin f (points xs) := by
  apply Nat.le_antisymm
  · obtain ⟨ps, hps, hcost⟩ := coverMin_attained (f := f) (xs := points xs)
    rw [← hcost]; exact choose_le f xs ps hps
  · exact coverMin_le (choose_mem_covers f xs)

/-! ## Bridge gap & closed-form `PositiveGapRule` -/

theorem bridgeGap_sound : BridgeGap.Goal := by
  intro fee x y hxy
  simp only [price, span]
  omega

private theorem covers_head_spec :
    ∀ (y : Nat) (ys : List Nat), (y :: ys).Pairwise (· < ·) →
      ∀ ps ∈ covers (y :: ys), ∃ b rest, ps = (y, b) :: rest ∧ y ≤ b := by
  intro y ys
  induction ys generalizing y with
  | nil =>
      intro _ ps hps
      simp only [covers, List.flatMap_cons, List.flatMap_nil, List.append_nil,
        List.mem_singleton] at hps
      subst hps
      exact ⟨y, [], rfl, Nat.le_refl _⟩
  | cons z zs ih =>
      intro hpw ps hps
      obtain ⟨hyz_all, hpw'⟩ := List.pairwise_cons.mp hpw
      have hyz : y < z := hyz_all z List.mem_cons_self
      rw [covers, List.mem_flatMap] at hps
      obtain ⟨q, hq, hmem⟩ := hps
      obtain ⟨b, rest, rfl, hzb⟩ := ih z hpw' q hq
      simp only [List.mem_cons, List.not_mem_nil, or_false] at hmem
      rcases hmem with rfl | rfl
      · exact ⟨y, (z, b) :: rest, rfl, Nat.le_refl _⟩
      · exact ⟨b, rest, rfl, Nat.le_trans (Nat.le_of_lt hyz) hzb⟩

private theorem coverMin_cons_cons (fee x y : Nat) (ys : List Nat)
    (hpw : (x :: y :: ys).Pairwise (· < ·)) :
    coverMin (price fee) (x :: y :: ys) =
      1 + min fee (y - x - 1) + coverMin (price fee) (y :: ys) := by
  obtain ⟨hxy_all, hpw'⟩ := List.pairwise_cons.mp hpw
  have hxy : x < y := hxy_all y List.mem_cons_self
  have hstep_cost : ∀ q ∈ covers (y :: ys), ∀ b rest, q = (y, b) :: rest → y ≤ b →
      cost (price fee) ((x, x) :: q) = (1 + fee) + cost (price fee) q ∧
      cost (price fee) ((x, b) :: rest) = (1 + (y - x - 1)) + cost (price fee) q := by
    intro q _ b rest hq hyb
    subst hq
    simp only [cost, List.map_cons, List.sum_cons, price, span]
    constructor <;> omega
  apply Nat.le_antisymm
  · obtain ⟨q, hq, hqcost⟩ := coverMin_attained (f := price fee) (xs := y :: ys)
    obtain ⟨b, rest, rfl, hyb⟩ := covers_head_spec y ys hpw' q hq
    have hpair := hstep_cost _ hq b rest rfl hyb
    have hmem1 : (x, x) :: (y, b) :: rest ∈ covers (x :: y :: ys) := by
      rw [covers, List.mem_flatMap]; exact ⟨(y, b) :: rest, hq, by simp⟩
    have hmem2 : (x, b) :: rest ∈ covers (x :: y :: ys) := by
      rw [covers, List.mem_flatMap]; exact ⟨(y, b) :: rest, hq, by simp⟩
    have h1 := coverMin_le (f := price fee) hmem1
    have h2 := coverMin_le (f := price fee) hmem2
    rw [hpair.1, hqcost] at h1
    rw [hpair.2, hqcost] at h2
    omega
  · obtain ⟨ps, hps, hpscost⟩ := coverMin_attained (f := price fee) (xs := x :: y :: ys)
    rw [← hpscost]
    rw [covers, List.mem_flatMap] at hps
    obtain ⟨q, hq, hmem⟩ := hps
    obtain ⟨b, rest, rfl, hyb⟩ := covers_head_spec y ys hpw' q hq
    have hpair := hstep_cost _ hq b rest rfl hyb
    have hqle : coverMin (price fee) (y :: ys) ≤ cost (price fee) ((y, b) :: rest) :=
      coverMin_le hq
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hmem
    rcases hmem with rfl | rfl
    · rw [hpair.1]; omega
    · rw [hpair.2]; omega

private theorem coverMin_closed_form (fee : Nat) :
    ∀ ks : List Nat, ks.Pairwise (· < ·) →
      coverMin (price fee) ks =
        ks.length + (if ks.isEmpty then 0 else fee) +
          ((ks.zip (ks.drop 1)).map (fun (a, b) => min fee (b - a - 1))).sum
  | [], _ => by simp [coverMin, covers, cost]
  | [x], _ => by simp [coverMin, covers, cost, price, span]; omega
  | x :: y :: ys, hpw => by
      rw [coverMin_cons_cons fee x y ys hpw]
      have hih := coverMin_closed_form fee (y :: ys) (List.Pairwise.of_cons hpw)
      rw [hih]
      simp only [List.length_cons, List.isEmpty_cons, Bool.false_eq_true, ↓reduceIte,
        List.drop_succ_cons, List.drop_zero, List.zip_cons_cons, List.map_cons, List.sum_cons]
      omega

private theorem nodup_eraseDups (xs : List Nat) : xs.eraseDups.Nodup := by
  have key : ∀ n (l : List Nat), l.length ≤ n → l.eraseDups.Nodup := by
    intro n
    induction n with
    | zero =>
        intro l hl; cases l with
        | nil => exact List.Pairwise.nil
        | cons _ _ => simp at hl
    | succ n ih =>
        intro l hl; cases l with
        | nil => exact List.Pairwise.nil
        | cons a as =>
            rw [List.eraseDups_cons, List.nodup_cons]
            refine ⟨?_, ih _ (Nat.le_trans (List.length_filter_le _ _) (by simpa using hl))⟩
            intro hmem
            have hf := (List.mem_filter.mp ((List.mem_eraseDups).mp hmem)).2
            simp at hf
  exact key xs.length xs (Nat.le_refl _)

private theorem points_strict (xs : List Nat) : (points xs).Pairwise (· < ·) := by
  have hle : (points xs).Pairwise (· ≤ ·) := by
    have hpw := List.pairwise_mergeSort
      (le := fun a b : Nat => decide (a ≤ b))
      (fun a b c h1 h2 => by simp at *; exact Nat.le_trans h1 h2)
      (fun a b => by simp; exact Nat.le_total a b) xs.eraseDups
    exact hpw.imp (fun h => by simpa using h)
  have hnd : (points xs).Nodup :=
    (List.mergeSort_perm xs.eraseDups _).symm.nodup (nodup_eraseDups xs)
  exact (List.pairwise_and_iff.mpr ⟨hle, hnd⟩).imp (fun ⟨h1, h2⟩ => Nat.lt_of_le_of_ne h1 h2)

theorem positiveGapRule_sound : PositiveGapRule.Goal := by
  intro fee xs
  dsimp only
  rw [choose_cost_eq_coverMin]
  exact coverMin_closed_form fee (points xs) (points_strict xs)

/-! ## Dynamic program equivalence (`LeastCost`) -/

private inductive Parts : List Nat → List Extent → Prop
  | nil : Parts [] []
  | singleton (x : Nat) (xs : List Nat) (rest : List Extent) :
      Parts xs rest → Parts (x :: xs) ((x, x) :: rest)
  | bridge (x : Nat) (xs : List Nat) (d b : Nat) (rest : List Extent) :
      xs[d]? = some b → Parts (xs.drop (d + 1)) rest → Parts (x :: xs) ((x, b) :: rest)

private theorem parts_first_split {xs : List Nat} {a b : Nat} {rest : List Extent}
    (h : Parts xs ((a, b) :: rest)) :
    ∃ d, xs[d]? = some b ∧ Parts (xs.drop (d + 1)) rest := by
  cases h with
  | singleton _ _ _ hrest => exact ⟨0, by simp, hrest⟩
  | bridge _ _ d _ _ hget hrest => exact ⟨d + 1, by simpa using hget, by simpa using hrest⟩

private theorem covers_parts {xs : List Nat} {ps : List Extent}
    (h : ps ∈ covers xs) : Parts xs ps := by
  induction xs generalizing ps with
  | nil => simp only [covers, List.mem_singleton] at h; subst ps; exact .nil
  | cons x xs ih =>
      rw [covers, List.mem_flatMap] at h
      obtain ⟨q, hq, hps⟩ := h
      cases q with
      | nil =>
          simp only [List.mem_singleton] at hps; subst ps
          have hxs : xs = [] := by
            cases xs with
            | nil => rfl
            | cons _ _ =>
                rw [covers, List.mem_flatMap] at hq
                obtain ⟨q', _, hnil⟩ := hq; cases q' <;> simp_all
          subst xs; exact .singleton x [] [] .nil
      | cons e rest =>
          simp only [List.mem_cons, List.not_mem_nil, or_false] at hps
          rcases hps with rfl | rfl
          · exact .singleton x xs (e :: rest) (ih hq)
          · obtain ⟨d, hd, hrest⟩ := parts_first_split (ih hq)
            exact .bridge x xs d e.2 rest hd hrest

private theorem parts_covers {xs : List Nat} {ps : List Extent} (h : Parts xs ps) :
    ps ∈ covers xs := by
  have aux : ∀ n (xs : List Nat) (ps : List Extent), xs.length = n → Parts xs ps → ps ∈ covers xs := by
    intro n
    induction n with
    | zero => intro xs ps hlen h; cases xs with | nil => cases h; simp [covers] | cons _ _ => simp at hlen
    | succ n ih =>
        intro xs ps hlen h
        cases h with
        | nil => simp [covers]
        | singleton x xs rest hrest =>
            have hr := ih xs rest (by simp at hlen; omega) hrest
            rw [covers]; exact List.mem_flatMap.mpr ⟨rest, hr, by cases rest <;> simp⟩
        | bridge x xs d b rest hget hrest =>
            cases xs with
            | nil => simp at hget
            | cons a tail =>
                have hp : Parts (a :: tail) ((a, b) :: rest) := by
                  cases d with
                  | zero => simp at hget; subst b; exact .singleton a tail rest hrest
                  | succ d => exact .bridge a tail d b rest (by simpa using hget) hrest
                have hq := ih (a :: tail) ((a, b) :: rest) (by simp at hlen; omega) hp
                rw [covers]; exact List.mem_flatMap.mpr ⟨(a, b) :: rest, hq, by simp⟩
  exact aux xs.length xs ps rfl h

private def coverCost (f : Price) : List Nat → Nat
  | [] => 0
  | x :: rest =>
      ((List.range (rest.length + 1)).map (fun d =>
        f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d))).min?.getD 0
termination_by xs => xs.length
decreasing_by simp; omega

private theorem coverCost_eq_coverMin (f : Price) (xs : List Nat) :
    coverCost f xs = coverMin f xs := by
  induction hlen : xs.length using Nat.strongRecOn generalizing xs with
  | ind n ih =>
      cases xs with
      | nil => simp [coverCost, coverMin, covers, cost]
      | cons x rest =>
          let L := (List.range (rest.length + 1)).map (fun d =>
            f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d))
          have hLne : L ≠ [] := by simp [L]
          have hn : n = rest.length + 1 := by simpa using hlen.symm
          have ih_rest : coverCost f rest = coverMin f rest :=
            ih rest.length (by omega) rest rfl
          have ih_drop (d : Nat) : coverCost f (rest.drop d) = coverMin f (rest.drop d) :=
            ih (rest.drop d).length (by simp [List.length_drop]; omega) (rest.drop d) rfl
          have hmin_le (d : Nat) (hd : d < rest.length + 1) :
              coverCost f (x :: rest) ≤ f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d) := by
            rw [coverCost]
            cases hm : L.min? with
            | none => exact False.elim (hLne (List.min?_eq_none_iff.mp hm))
            | some _ => exact (List.min?_eq_some_iff.mp hm).2 _ (List.mem_map.mpr ⟨d, List.mem_range.mpr hd, rfl⟩)
          apply Nat.le_antisymm
          · obtain ⟨ps, hps, hcost⟩ := coverMin_attained (f := f) (xs := x :: rest)
            cases covers_parts hps with
            | singleton _ _ qs hqs =>
                have hle := hmin_le 0 (by simp)
                simp only [List.getElem?_cons_zero, Option.getD_some, List.drop_zero] at hle
                rw [ih_rest] at hle
                have h2 := Nat.add_le_add_left (coverMin_le (f := f) (parts_covers hqs)) (f x x)
                have hc : f x x + cost f qs = coverMin f (x :: rest) := by simpa [cost] using hcost
                omega
            | bridge _ _ d b qs hget hqs =>
                obtain ⟨hdlt, _⟩ := List.getElem?_eq_some_iff.mp hget
                have hle := hmin_le (d + 1) (by omega)
                simp only [List.getElem?_cons_succ, hget, Option.getD_some, ih_drop] at hle
                have h2 := Nat.add_le_add_left (coverMin_le (f := f) (parts_covers hqs)) (f x b)
                have hc : f x b + cost f qs = coverMin f (x :: rest) := by simpa [cost] using hcost
                omega
          · have hmin_att : ∃ d, d < rest.length + 1 ∧
                f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d) = coverCost f (x :: rest) := by
              rw [coverCost]
              cases hm : L.min? with
              | none => exact False.elim (hLne (List.min?_eq_none_iff.mp hm))
              | some _ =>
                  obtain ⟨d, hd, hdeq⟩ := List.mem_map.mp (List.min?_eq_some_iff.mp hm).1
                  exact ⟨d, List.mem_range.mp hd, hdeq⟩
            obtain ⟨d, hdlt, hdeq⟩ := hmin_att
            cases d with
            | zero =>
                simp only [List.getElem?_cons_zero, Option.getD_some, List.drop_zero] at hdeq
                obtain ⟨qs, hqs, hqcost⟩ := coverMin_attained (f := f) (xs := rest)
                have hmem := parts_covers (Parts.singleton x rest qs (covers_parts hqs))
                have hcov : cost f ((x, x) :: qs) = coverCost f (x :: rest) := by
                  change f x x + cost f qs = _; rw [hqcost, ← ih_rest]; exact hdeq
                rw [← hcov]; exact coverMin_le hmem
            | succ e =>
                have helt : e < rest.length := by omega
                have hget : rest[e]? = some (rest[e]?.getD x) := by
                  rw [List.getElem?_eq_getElem helt]; rfl
                obtain ⟨qs, hqs, hqcost⟩ := coverMin_attained (f := f) (xs := rest.drop (e + 1))
                have hmem := parts_covers (Parts.bridge x rest e (rest[e]?.getD x) qs hget (covers_parts hqs))
                have hcov : cost f ((x, rest[e]?.getD x) :: qs) = coverCost f (x :: rest) := by
                  change f x (rest[e]?.getD x) + cost f qs = _
                  rw [hqcost, ← ih_drop (e + 1)]; simpa using hdeq
                rw [← hcov]; exact coverMin_le hmem

private def seg (n off : Nat) (edge : Nat → Nat → Nat) : Nat :=
  match n with
  | 0 => 0
  | m + 1 =>
      ((List.range (m + 1)).map (fun d =>
        edge off (off + d + 1) + seg (m - d) (off + d + 1) edge)).min?.getD 0

private def bcStep (n : Nat) (edge : Nat → Nat → Nat) (done : Nat) (suffix : Array Nat) : Array Nat :=
  let start := n - done - 1
  suffix.push (((List.range (done + 1)).map (fun d =>
    edge start (start + d + 1) + suffix[done - d]?.getD 0)).min?.getD 0)

private def bcRun (n : Nat) (edge : Nat → Nat → Nat) : Nat → Nat → Array Nat → Array Nat
  | _, 0, suffix => suffix
  | done, r + 1, suffix => bcRun n edge (done + 1) r (bcStep n edge done suffix)

private theorem boundaryCost_eq_seg (n : Nat) (edge : Nat → Nat → Nat) :
    boundaryCost n edge = seg n 0 edge := by
  have hloop : ∀ (done r : Nat) (suffix : Array Nat),
      forIn (List.range' done r) suffix (fun d s => pure (.yield (bcStep n edge d s))) =
        (pure (bcRun n edge done r suffix) : Id (Array Nat)) := by
    intro done r
    induction r generalizing done with
    | zero => intro s; simp [bcRun]
    | succ r ih =>
        intro s
        simp only [List.range'_succ, List.forIn_cons, bcRun]
        exact ih (done + 1) (bcStep n edge done s)
  have hstep : ∀ (done : Nat) (suffix : Array Nat), done < n →
      (∀ i, i ≤ done → suffix[i]? = some (seg i (n - i) edge)) →
      bcStep n edge done suffix = suffix.push (seg (done + 1) (n - (done + 1)) edge) := by
    intro done suffix hdone hval
    unfold bcStep; rw [seg]
    apply congrArg (Array.push suffix)
    apply congrArg (fun xs : List Nat => xs.min?.getD 0)
    apply List.map_congr_left
    intro d hd
    have hd' : d ≤ done := by have := List.mem_range.mp hd; omega
    rw [hval (done - d) (by omega), Option.getD_some]
    rw [show n - done - 1 = n - (done + 1) by omega,
      show n - (done + 1) + d + 1 = n - (done - d) by omega]
  have hrun : ∀ (done r : Nat) (suffix : Array Nat), done + r = n →
      suffix.size = done + 1 →
      (∀ i, i ≤ done → suffix[i]? = some (seg i (n - i) edge)) →
      (bcRun n edge done r suffix).size = n + 1 ∧
        ∀ i, i ≤ n → (bcRun n edge done r suffix)[i]? = some (seg i (n - i) edge) := by
    intro done r
    induction r generalizing done with
    | zero =>
        intro s hsum hs hv
        have : done = n := by omega
        subst done; exact ⟨hs, hv⟩
    | succ r ih =>
        intro s hsum hs hv
        refine ih (done + 1) (bcStep n edge done s) (by omega) (by simp [bcStep, hs]) ?_
        intro i hi
        rw [hstep done s (by omega) hv, Array.getElem?_push]
        by_cases heq : i = s.size
        · simp [heq, hs]
        · rw [ite_eq_right (fun h => absurd h heq)]; exact hv i (by omega)
  unfold boundaryCost
  rw [List.range_eq_range']
  change (Id.run (do
    let s ← forIn (List.range' 0 n) #[0] (fun d s => pure (.yield (bcStep n edge d s)))
    pure (s.back?.getD 0))) = seg n 0 edge
  rw [hloop 0 n #[0]]
  change (bcRun n edge 0 n #[0]).back?.getD 0 = seg n 0 edge
  obtain ⟨hsize, hval⟩ := hrun 0 n #[0] (by omega) (by simp) (fun i hi => by simp [Nat.le_zero.mp hi, seg])
  have hb : (bcRun n edge 0 n #[0]).back? = some (seg n (n - n) edge) := by
    rw [Array.back?_eq_getElem?, hsize]; simpa using hval n (by omega)
  simp [hb]

private def edgeAt (f : Price) (ks : List Nat) (a b : Nat) : Nat :=
  f (ks[a]?.getD 0) (ks[b - 1]?.getD 0)

private theorem seg_eq_coverCost (f : Price) (ks : List Nat) (off : Nat) :
    seg (ks.drop off).length off (edgeAt f ks) = coverCost f (ks.drop off) := by
  induction hlen : (ks.drop off).length using Nat.strongRecOn generalizing ks off with
  | ind n ih =>
      cases hs : ks.drop off with
      | nil =>
          have hn0 : n = 0 := by simpa [hs] using hlen.symm
          rw [hn0]; simp [seg, coverCost]
      | cons x rest =>
          have hn : n = rest.length + 1 := by rw [← hlen]; simp [hs]
          have hxget : ks[off]? = some x := by simpa [hs] using (List.getElem?_drop (xs := ks) (i := off) (j := 0)).symm
          rw [hn, seg, coverCost]
          apply congrArg (fun xs : List Nat => xs.min?.getD 0)
          apply List.map_congr_left
          intro d hdmem
          have hdlt : d < rest.length + 1 := List.mem_range.mp hdmem
          have hgeteq : ks[off + d]? = (x :: rest)[d]? := by
            rw [← List.getElem?_drop (xs := ks) (i := off) (j := d), hs]
          have hlast : ks[off + d]?.getD 0 = (x :: rest)[d]?.getD x := by
            rw [hgeteq, List.getElem?_eq_getElem (by simpa using hdlt)]; rfl
          have hdrop : ks.drop (off + d + 1) = rest.drop d := by
            rw [Nat.add_assoc, ← List.drop_drop, hs]; rfl
          have ih' := ih (ks.drop (off + d + 1)).length (by
            rw [hdrop, hn, List.length_drop]; omega) ks (off + d + 1) rfl
          have hseg' : seg (rest.length - d) (off + d + 1) (edgeAt f ks) = coverCost f (rest.drop d) := by
            rw [hdrop, List.length_drop] at ih'; exact ih'
          have hfirst : edgeAt f ks off (off + d + 1) = f x ((x :: rest)[d]?.getD x) := by
            simp only [edgeAt, hxget, Option.getD_some, show off + d + 1 - 1 = off + d by omega, hlast]
          rw [hseg', hfirst]

theorem leastCost_any (f : Price) (xs : List Nat) :
    dp f (points xs) = cost f (choose f xs) := by
  rw [choose_cost_eq_coverMin]
  unfold dp
  rw [boundaryCost_eq_seg]
  have hedge : (fun a b => f ((points xs).toArray[a]?.getD 0) ((points xs).toArray[b - 1]?.getD 0)) =
      edgeAt f (points xs) := by funext a b; simp [edgeAt]
  rw [List.size_toArray, hedge]
  simpa using (seg_eq_coverCost f (points xs) 0).trans (coverCost_eq_coverMin f (points xs))

theorem leastCost_sound : LeastCost.Goal :=
  fun fee xs => leastCost_any (price fee) xs

#guard cost (price 7) (choose (price 7) [0, 4, 4, 20]) == 20
#guard dp (price 7) (points [0, 4, 4, 20]) == 20

end TinylambOpt.Storage.ExtentCoalescing
