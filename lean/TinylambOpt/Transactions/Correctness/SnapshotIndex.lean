import TinylambOpt.Transactions.Correctness.VarcharKeys

/-! Compound binary VARCHAR keys use the actual field encoding. The upper
bound on a nonempty proper prefix gets a trailing FF, as in EncodeEndParts.
The second model compares a physical index plus a changed-position journal
against an independent snapshot heap scan. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex
open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys (Bytes encode)

abbrev Key := List Bytes
def image (k : Key) := k.flatMap encode
def upper (arity : Nat) (k : Key) : Bytes :=
  image k ++ (if !k.isEmpty && k.length < arity then [255] else [])
def mayRead (arity : Nat) (lo hi k : Key) := decide
  ((lo = [] ∨ image lo ≤ image k) ∧ (hi = [] ∨ image k ≤ upper arity hi))
def logical (lo hi k : Key) := (lo = [] ∨ lo ≤ k.take lo.length) ∧ (hi = [] ∨ k.take hi.length ≤ hi)

/-- The encoded range test agrees with decoded inclusive tuple-prefix bounds for full-arity binary keys. -/
def InclusiveCompoundPrefixScan.Goal : Prop := ∀ arity lo hi k, k.length = arity →
  lo.length ≤ arity → hi.length ≤ arity → (mayRead arity lo hi k = true ↔ logical lo hi k)

/-- Appending binary fields to a matched proper prefix cannot push the full key past the FF sentinel. -/
def AllDescendantsBelowPrefixFence.Goal : Prop := ∀ pre rest, pre ≠ [] → rest ≠ [] →
  image pre < image (pre++rest) ∧ image (pre++rest) < upper (pre.length+rest.length) pre

/-- A column containing the empty string is a bounded point, distinct from an absent bound. -/
def EmptyVarcharIsBoundedPoint.Goal : Prop := ∀ (v : Bytes), mayRead 1 [[]] [[]] [v] = decide (v = [])

abbrev Heap := Nat → Option Key
def matchesRange (p : Key → Bool) (h : Heap) (i : Nat) := (h i).any p
def scan (ids : List Nat) (h : Heap) (p : Key → Bool) := ids.filter (matchesRange p h)
def checkedIndex (physical changed : List Nat) (h : Heap) (p : Key → Bool) :=
  scan (physical++changed).eraseDups h p

/-- If every changed position was journaled and the latest index covers current rows, a recheck recovers
the exact snapshot bag of positions, even across key moves, deletes and stale physical entries. -/
def IndexedCandidateHeapScanAgreement.Goal : Prop := ∀ ids old now p physical changed, ids.Nodup →
  (∀ i ∈ physical++changed, i ∈ ids) →
  (∀ i ∈ ids, matchesRange p now i → i ∈ physical) →
  (∀ i ∈ ids, old i ≠ now i → i ∈ changed) →
  (checkedIndex physical changed old p).Perm (scan ids old p)

/-- A changed key can enter or leave the range. Excluding both old and new keys licenses skipping the changed-position lookup. -/
def DisjointOldAndNewKeyFence.Goal : Prop := ∀ ids old now p,
  (∀ i ∈ ids, old i ≠ now i → matchesRange p old i = false ∧ matchesRange p now i = false) →
  scan ids old p = scan ids now p

/-- Compare multiplicity by row position: two different matching rows with identical keys must both survive rechecking. -/
def DuplicateKeyDistinctPositions.Goal : Prop := ∀ a b k p old physical changed,
  a ≠ b → a ∈ physical++changed → b ∈ physical++changed → old a = some k → old b = some k → p k →
  (checkedIndex physical changed old p).count a + (checkedIndex physical changed old p).count b = 2

#guard mayRead 2 [[97]] [[97]] [[97],[255,0]]
#guard !mayRead 2 [[97]] [[97]] [[97,0],[]]

end TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.SnapshotIndexCommon

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex
open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys (Bytes encode body)

theorem nodup_eraseDups : ∀ l : List Nat, l.eraseDups.Nodup
  | [] => by simp
  | x :: xs => by
      rw [List.eraseDups_cons]
      apply List.nodup_cons.mpr
      constructor
      · intro hx
        have hxbase := List.mem_eraseDups.mp hx
        have hxfalse := (List.mem_filter.mp hxbase).2
        simp at hxfalse
      · exact nodup_eraseDups (xs.filter fun b => !(b == x))
termination_by l => l.length
decreasing_by simp only [List.length_cons]; have := List.length_filter_le (fun b => !b == x) xs; omega

theorem nodup_filter : ∀ (l : List Nat) (p : Nat → Bool), l.Nodup → (l.filter p).Nodup := by
  intro l p h
  induction l with
  | nil => simp
  | cons x xs ih =>
      rw [List.filter]
      split
      · apply List.nodup_cons.mpr
        constructor
        · intro hx
          exact (List.nodup_cons.mp h).1 ((List.mem_filter.mp hx).1)
        · exact ih (List.nodup_cons.mp h).2
      · exact ih (List.nodup_cons.mp h).2

theorem lt_append_self : ∀ {α : Type} [LT α] [Std.Trichotomous (· < · : α → α → Prop)]
    (l r : List α), r ≠ [] → l < l ++ r := by
  intro α instLT instTrich l
  induction l with
  | nil =>
      intro r hr
      cases r with
      | nil => contradiction
      | cons x xs => simp
  | cons x xs ih =>
      intro r hr
      simp [List.cons_lt_cons_iff, ih r hr]

theorem append_lt_append_left : ∀ {α : Type} [LT α] [Std.Trichotomous (· < · : α → α → Prop)]
    (l a b : List α), a < b → l ++ a < l ++ b := by
  intro α instLT instTrich l
  induction l with
  | nil => intro a b h; exact h
  | cons x xs ih =>
      intro a b h
      simp [List.cons_lt_cons_iff, ih a b h]

theorem image_append (a b : Key) : image (a ++ b) = image a ++ image b := by
  simp [image, List.flatMap_append]

theorem image_nonempty : ∀ k : Key, k ≠ [] → image k ≠ [] := by
  intro k hk
  cases k with
  | nil => contradiction
  | cons x xs =>
      simp [image, encode]

theorem image_head_lt_ff : ∀ k : Key, k ≠ [] → image k < [255] := by
  intro k hk
  cases k with
  | nil => contradiction
  | cons x xs =>
      have h2255 : (2 : UInt8) < 255 := by decide
      simp [image, encode, List.cons_lt_cons_iff, h2255]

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
    rw [UInt8.ofNat_lt_iff (by decide : 0 < 256)]
    exact hpos

/-! The all-zero encoding of an empty field is the minimum among all fields. -/
theorem body_empty_le : ∀ v : Bytes, body [] ≤ body v := by
  intro v
  match v with
  | [] => simp
  | [a] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | [a, b] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | [a, b, c] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | [a, b, c, d] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | [a, b, c, d, e] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | [a, b, c, d, e, f] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | [a, b, c, d, e, f, g] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | [a, b, c, d, e, f, g, h] => simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]
  | a :: b :: c :: d :: e :: f :: g :: h :: i :: rest =>
      simp [body, List.cons_le_cons_iff, u8_zero_lt_or_eq]

theorem body_eq_empty : ∀ v : Bytes, body v = body [] ↔ v = [] := by
  intro v
  match v with
  | [] => simp
  | [a] => simp [body]
  | [a, b] => simp [body]
  | [a, b, c] => simp [body]
  | [a, b, c, d] => simp [body]
  | [a, b, c, d, e] => simp [body]
  | [a, b, c, d, e, f] => simp [body]
  | [a, b, c, d, e, f, g] => simp [body]
  | [a, b, c, d, e, f, g, h] => simp [body]
  | a :: b :: c :: d :: e :: f :: g :: h :: i :: rest => simp [body]

theorem encode_empty_le (v : Bytes) : encode [] ≤ encode v := by
  change 2 :: body [] ≤ 2 :: body v
  simp [List.cons_le_cons_iff, body_empty_le]

theorem encode_eq_empty (v : Bytes) : encode v = encode [] ↔ v = [] := by
  change 2 :: body v = 2 :: body [] ↔ v = []
  simp [body_eq_empty]

theorem count_eraseDups (a : Nat) : ∀ l : List Nat,
    l.eraseDups.count a = if a ∈ l then 1 else 0
  | [] => by simp
  | x :: xs => by
      rw [List.eraseDups_cons]
      by_cases hxa : x == a
      · have hxeq : x = a := by simpa using hxa
        subst x
        have hnotmem : a ∉ xs.filter (fun b => !(b == a)) := by
          intro hm
          have hf := (List.mem_filter.mp hm).2
          simp at hf
        have hc := count_eraseDups a (xs.filter fun b => !(b == a))
        simp [hnotmem] at hc
        rw [List.count_cons]
        simp [hc]
      · have hxne : x ≠ a := by
          intro heq
          subst x
          simp at hxa
        have haxne : a ≠ x := by intro h; exact hxne h.symm
        have hmemfilter : a ∈ xs.filter (fun b => !(b == x)) ↔ a ∈ xs := by
          simp [haxne]
        have hc := count_eraseDups a (xs.filter fun b => !(b == x))
        simp [hmemfilter] at hc
        have hcfilter : (xs.filter fun b => !(b == x)).count a = xs.count a := by
          exact List.count_filter (by simp [haxne])
        rw [List.count_cons]
        simp [hxa, haxne, hcfilter, hc]
termination_by l => l.length
decreasing_by
  all_goals
    exact Nat.lt_of_le_of_lt (List.length_filter_le _ xs) (by simp)

end TinylambOpt.ResearchProofs.DatabaseCorrectness.SnapshotIndexCommon

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex

theorem image_le_prefix (lo k : Key) (h : lo.length ≤ k.length) :
    image lo ≤ image k ↔ lo ≤ k.take lo.length := by
  induction lo generalizing k with
  | nil => simp [image]
  | cons x xs ih =>
      cases k with
      | nil => simp at h
      | cons y ys =>
          have hlen : xs.length ≤ ys.length := by
            simp only [List.length_cons] at h
            omega
          change encode x ++ image xs ≤ encode y ++ image ys ↔
            (x :: xs) ≤ (y :: ys).take (xs.length + 1)
          rw [encode_append_le_iff]
          simp only [List.take_succ_cons]
          rw [List.cons_le_cons_iff]
          rw [ih ys hlen]

theorem image_le_ff (hi k : Key) (h : hi.length ≤ k.length) :
    image k ≤ image hi ++ [255] ↔ k.take hi.length ≤ hi := by
  induction hi generalizing k with
  | nil =>
      cases k with
      | nil => simp [image]
      | cons y ys =>
          have h2255 : (2 : UInt8) < 255 := by decide
          simpa [image, encode, List.cons_le_cons_iff] using h2255
  | cons x xs ih =>
      cases k with
      | nil => simp at h
      | cons y ys =>
          have hlen : xs.length ≤ ys.length := by
            simp only [List.length_cons] at h
            omega
          change encode y ++ image ys ≤ encode x ++ image xs ++ [255] ↔
            (y :: ys).take (x :: xs).length ≤ x :: xs
          rw [List.append_assoc (encode x) (image xs) [255]]
          rw [encode_append_le_iff]
          simp only [List.length_cons, List.take_succ_cons]
          rw [List.cons_le_cons_iff]
          rw [ih ys hlen]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_AllDescendantsBelowPrefixFence

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SnapshotIndexCommon

theorem sound : AllDescendantsBelowPrefixFence.Goal := by
  intro pre rest hpre hrest
  have hlenpos : 0 < rest.length := by
    cases rest with
    | nil => contradiction
    | cons x xs => simp
  constructor
  · rw [image_append]
    exact lt_append_self (image pre) (image rest) (image_nonempty rest hrest)
  · have harity : pre.length < pre.length + rest.length := by omega
    rw [image_append]
    simp [upper, harity, hpre]
    exact image_head_lt_ff rest hrest

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_AllDescendantsBelowPrefixFence

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_DisjointOldAndNewKeyFence

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex

theorem sound : DisjointOldAndNewKeyFence.Goal := by
  intro ids
  induction ids with
  | nil => intro old now p h; simp [scan]
  | cons i is ih =>
      intro old now p h
      simp only [scan, List.filter_cons]
      have hi := h i (by simp)
      have hsame : matchesRange p old i = matchesRange p now i := by
        by_cases hneq : old i = now i
        · simp [matchesRange, hneq]
        · have hf := hi hneq
          rw [hf.1, hf.2]
      have htail := ih old now p (by intro j hj; exact h j (by simp [hj]))
      simp [scan] at htail
      simp [scan, hsame, htail]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_DisjointOldAndNewKeyFence

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_DuplicateKeyDistinctPositions

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SnapshotIndexCommon (count_eraseDups)

theorem sound : DuplicateKeyDistinctPositions.Goal := by
  intro a b k p old physical changed hne ha hb hoa hob hp
  let C := physical ++ changed
  have hcnta : (C.eraseDups).count a = 1 := by
    have h := count_eraseDups a C
    simp [C, ha] at h
    exact h
  have hcntb : (C.eraseDups).count b = 1 := by
    have h := count_eraseDups b C
    simp [C, hb] at h
    exact h
  have hpa : matchesRange p old a = true := by simp [matchesRange, hoa, hp]
  have hpb : matchesRange p old b = true := by simp [matchesRange, hob, hp]
  have hca : (checkedIndex physical changed old p).count a = 1 := by
    unfold checkedIndex scan
    rw [List.count_filter hpa]
    simpa [C] using hcnta
  have hcb : (checkedIndex physical changed old p).count b = 1 := by
    unfold checkedIndex scan
    rw [List.count_filter hpb]
    simpa [C] using hcntb
  omega

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_DuplicateKeyDistinctPositions

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_EmptyVarcharIsBoundedPoint

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex
open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys (encode)
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SnapshotIndexCommon

theorem sound : EmptyVarcharIsBoundedPoint.Goal := by
  intro v
  have hle : encode [] ≤ encode v := encode_empty_le v
  have heq : encode v = encode [] ↔ v = [] := encode_eq_empty v
  by_cases hv : v = []
  · subst v
    simp [mayRead, image, upper]
  · have hle_rev : encode v ≤ encode [] ↔ v = [] := by
      constructor
      · intro h
        exact heq.mp (List.le_antisymm h hle)
      · intro h
        subst v
        simp
    simp [mayRead, image, upper, hle, hle_rev]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_EmptyVarcharIsBoundedPoint

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_InclusiveCompoundPrefixScan

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

theorem sound : InclusiveCompoundPrefixScan.Goal := by
  intro arity lo hi k hk hlo hhi
  unfold mayRead logical
  simp only [decide_eq_true_eq]
  constructor
  · intro h
    constructor
    · by_cases hlo0 : lo = []
      · simp [hlo0]
      · have hle : image lo ≤ image k := by
          rcases h.1 with h0 | hle
          · exact False.elim (hlo0 h0)
          · exact hle
        exact Or.inr ((image_le_prefix lo k (by omega)).mp hle)
    · by_cases hhi0 : hi = []
      · simp [hhi0]
      · have hle : image k ≤ upper arity hi := by
          rcases h.2 with h0 | hle
          · exact False.elim (hhi0 h0)
          · exact hle
        by_cases hleneq : hi.length = arity
        · have hlenk : hi.length = k.length := by omega
          have hle' : image k ≤ image hi := by
            simpa [upper, hhi0, hleneq] using hle
          have hres := (image_le_prefix k hi (by omega)).mp hle'
          have htakehi : hi.take k.length = hi := take_of_length_le hi k.length (by omega)
          have hres' : k ≤ hi := by simpa [htakehi] using hres
          exact Or.inr (by simpa [take_of_length_le k hi.length (by omega)] using hres')
        · have hlene : hi.length < arity := by omega
          have hle' : image k ≤ image hi ++ [255] := by
            simpa [upper, hhi0, hlene] using hle
          exact Or.inr ((image_le_ff hi k (by omega)).mp hle')
  · intro h
    constructor
    · by_cases hlo0 : lo = []
      · simp [hlo0, image]
      · have hle0 : lo ≤ k.take lo.length := by
          rcases h.1 with h0 | hle
          · exact False.elim (hlo0 h0)
          · exact hle
        exact Or.inr ((image_le_prefix lo k (by omega)).mpr hle0)
    · by_cases hhi0 : hi = []
      · simp [hhi0]
      · have hle0 : k.take hi.length ≤ hi := by
          rcases h.2 with h0 | hle
          · exact False.elim (hhi0 h0)
          · exact hle
        by_cases hleneq : hi.length = arity
        · have hlenk : hi.length = k.length := by omega
          have hres0 : k ≤ hi := by simpa [hlenk] using hle0
          have htakehi : hi.take k.length = hi := take_of_length_le hi k.length (by omega)
          have hle' : image k ≤ image hi := (image_le_prefix k hi (by omega)).mpr (by simpa [htakehi] using hres0)
          exact Or.inr (by simpa [upper, hhi0, hleneq] using hle')
        · have hlene : hi.length < arity := by omega
          have hle' : image k ≤ image hi ++ [255] := (image_le_ff hi k (by omega)).mpr hle0
          exact Or.inr (by simpa [upper, hhi0, hlene] using hle')

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_InclusiveCompoundPrefixScan

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_IndexedCandidateHeapScanAgreement

open TinylambOpt.ResearchGoals.DatabaseCorrectness.SnapshotIndex
open TinylambOpt.ResearchProofs.DatabaseCorrectness.SnapshotIndexCommon

theorem sound : IndexedCandidateHeapScanAgreement.Goal := by
  intro ids old now p physical changed hnodup hcover hnow hchanged
  let C := physical ++ changed
  change (C.eraseDups.filter (matchesRange p old)).Perm (ids.filter (matchesRange p old))
  apply (List.perm_ext_iff_of_nodup
    (nodup_filter C.eraseDups (matchesRange p old) (nodup_eraseDups C))
    (nodup_filter ids (matchesRange p old) hnodup)).mpr
  intro a
  simp only [List.mem_filter]
  constructor
  · intro hmem
    have haC : a ∈ C := List.mem_eraseDups.mp hmem.1
    exact ⟨by simpa [C] using hcover a haC, hmem.2⟩
  · intro hmem
    have haC : a ∈ C := by
      by_cases hmn : matchesRange p now a = true
      · exact List.mem_append_left changed (hnow a hmem.1 hmn)
      · have hne : old a ≠ now a := by
          intro heq
          have hold := hmem.2
          simp [matchesRange, heq] at hold
          exact hmn hold
        exact List.mem_append_right physical (hchanged a hmem.1 hne)
    exact ⟨List.mem_eraseDups.mpr (by simpa [C] using haC), hmem.2⟩

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_SnapshotIndex_IndexedCandidateHeapScanAgreement
