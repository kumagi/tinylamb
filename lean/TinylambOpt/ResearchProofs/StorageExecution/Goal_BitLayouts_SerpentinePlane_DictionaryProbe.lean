import TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `SerpentinePlane.DictionaryProbe` — Read only lanes requested by a probe and
  translate them through a possibly short dictionary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_DictionaryProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c.V1 (atByte_little file_testBit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V2 (sum_testBit_eq_mod)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes testBit_foldl_row testBit_or_iff testBit_two_pow)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentinePlane

/-! Self-contained proof: the serpentine-plane layout is lossless, hence a
dictionary probe on the decoded lanes agrees with a probe on the source. -/






-- testBit of foldl-or over a lane: sets bit (f b) iff b in bs and cond b

-- testBit of the whole image
private theorem testBit_image (l : Layout) (w : Nat) (xs : List Nat) (p : Nat)
    (hno : ∀ i j a b, i < xs.length → j < xs.length → a < w → b < w →
      l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b) :
    (image l w xs).testBit p =
      (xs.zipIdx.any (fun (x,i) => (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p)))) := by
  unfold image
  -- foldl over zipIdx
  have hgen : ∀ (lxs : List (Nat × Nat)) (acc : Nat),
      (∀ x i, (x,i) ∈ lxs → i < xs.length) →
      (∀ i j a b, (∃ x, (x,i) ∈ lxs) → j < xs.length → a < w → b < w →
        l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b) →
      ((lxs.foldl (fun acc (x,i) => (lanes w).foldl
        (fun a b => if x.testBit b then a ||| 2^(l.bit xs.length w i b) else a) acc) acc).testBit p =
       (acc.testBit p || lxs.any (fun (x,i) => (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p))))) := by
    intro lxs
    induction lxs with
    | nil => intro acc _ _; simp
    | cons xi rest ih =>
        intro acc hmem hno'
        obtain ⟨x, i⟩ := xi
        simp only [List.foldl_cons, List.any_cons]
        have hi : i < xs.length := hmem x i (List.mem_cons_self ..)
        have hmem_rest : ∀ x' i', (x',i') ∈ rest → i' < xs.length :=
          fun x' i' hm => hmem x' i' (List.mem_cons_of_mem _ hm)
        have hno_rest : ∀ i' j a b, (∃ x, (x,i') ∈ rest) → j < xs.length → a < w → b < w →
            l.bit xs.length w i' a = l.bit xs.length w j b → i' = j ∧ a = b :=
          fun i' j a b hex hj ha hb heq => hno' i' j a b (by obtain ⟨x,hx⟩ := hex; exact ⟨x, List.mem_cons_of_mem _ hx⟩) hj ha hb heq
        -- apply ih to rest with new acc
        rw [ih _ hmem_rest hno_rest]
        -- now characterize the row foldl
        rw [testBit_foldl_row (fun b => l.bit xs.length w i b) (fun b => x.testBit b) (lanes w) acc p]
        · -- combine
          simp only [Bool.or_assoc]
        · -- injectivity within row
          intro a ha b hb heq
          have ha' : a < w := by simpa [mem_lanes] using ha
          have hb' : b < w := by simpa [mem_lanes] using hb
          exact (hno i i a b hi hi ha' hb' heq).2
  have hmem : ∀ x i, (x,i) ∈ xs.zipIdx → i < xs.length := by
    intro x i h
    have hlt := List.snd_lt_of_mem_zipIdx h
    simpa [List.length_zipIdx] using hlt
  have hno' : ∀ i j a b, (∃ x, (x,i) ∈ xs.zipIdx) → j < xs.length → a < w → b < w →
      l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b :=
    fun i j a b hex hj ha hb heq => by
      obtain ⟨x, hx⟩ := hex
      exact hno i j a b (hmem x i hx) hj ha hb heq
  rw [hgen xs.zipIdx 0 hmem hno']
  simp


private theorem testBit_image_eq (l : Layout) (w : Nat) (xs : List Nat) (i b : Nat)
    (hi : i < xs.length) (hb : b < w)
    (hno : ∀ i j a b, i < xs.length → j < xs.length → a < w → b < w →
      l.bit xs.length w i a = l.bit xs.length w j b → i = j ∧ a = b) :
    (image l w xs).testBit (l.bit xs.length w i b) = (xs[i]?.getD 0).testBit b := by
  rw [testBit_image l w xs _ hno]
  -- need: any in zipIdx of any in lanes = xs[i].testBit b
  have htrue : xs.zipIdx.any (fun (x,j) => (lanes w).any (fun c => x.testBit c && decide (l.bit xs.length w j c = l.bit xs.length w i b))) = (xs[i]?.getD 0).testBit b := by
    -- split into: exists matching (i,b) => true, and uniqueness
    rw [Bool.eq_iff_iff]
    constructor
    · intro h
      rw [List.any_eq_true] at h
      rcases h with ⟨⟨x, j⟩, hjmem, hj⟩
      rw [List.any_eq_true] at hj
      rcases hj with ⟨c, hc, hcond⟩
      simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
      have hjl : j < xs.length := by
        have := List.mem_zipIdx_iff_getElem?.mp hjmem
        exact List.getElem?_eq_some_iff.mp this |>.1
      have hc' : c < w := by simpa [mem_lanes] using hc
      have heq := hno j i c b hjl hi hc' hb hcond.2
      have hji : j = i := heq.1
      have hcb : c = b := heq.2
      subst j; subst c
      have hx : x = xs[i]?.getD 0 := by
        have hsome := List.mem_zipIdx_iff_getElem?.mp hjmem
        rw [hsome]
        simp
      rw [← hx]
      exact hcond.1
    · intro h
      rw [List.any_eq_true]
      refine ⟨(xs[i]?.getD 0, i), ?_, ?_⟩
      · rw [List.mem_zipIdx_iff_getElem?]
        simp [List.getElem?_eq_some_iff, hi]
      · rw [List.any_eq_true]
        exact ⟨b, by simp [mem_lanes, hb], by simp [h]⟩
  rw [htrue]

theorem lossless_of_nonoverlap (l : Layout)
    (hno : ∀ n w i j a b, i < n → j < n → a < w → b < w →
      l.bit n w i a = l.bit n w j b → i = j ∧ a = b)
    (hbound : ∀ n w i b, i < n → b < w → l.bit n w i b < 8 * byteCount (l.capacity n w)) :
    lossless l := by
  intro w xs i hi
  -- fetch reads bits from file
  have hfetch : fetch l xs.length w i (atByte (file l w xs)) =
      ((List.range w).map (fun b => if (xs[i]?.getD 0).testBit b then 2 ^ b else 0)).sum := by
    unfold fetch lanes
    congr 1
    apply List.map_congr_left
    intro b hb
    have hb' : b < w := by simpa [List.mem_range] using hb
    have hbit := hbound xs.length w i b hi hb'
    have hbyte : l.bit xs.length w i b / 8 < byteCount (l.capacity xs.length w) := by omega
    have hrem : l.bit xs.length w i b % 8 < 8 := Nat.mod_lt _ (by decide)
    have hread : (atByte (file l w xs) (l.bit xs.length w i b / 8)).testBit (l.bit xs.length w i b % 8) =
        (image l w xs).testBit (l.bit xs.length w i b) := by
      have hf := file_testBit l w xs (l.bit xs.length w i b / 8) (l.bit xs.length w i b % 8) hbyte hrem
      rw [hf]
      congr 1
      have := Nat.div_add_mod (l.bit xs.length w i b) 8
      omega
    change (if (atByte (file l w xs) (l.bit xs.length w i b / 8)).testBit (l.bit xs.length w i b % 8)
      then 2 ^ b else 0) = (if (xs[i]?.getD 0).testBit b then 2 ^ b else 0)
    rw [hread, testBit_image_eq l w xs i b hi hb' (hno xs.length w)]
  rw [hfetch, sum_testBit_eq_mod]

private theorem dictionaryProbe_of_lossless (l : Layout) (hl : lossless l) : dictionaryProbe l := by
  intro w xs dict keys hkeys
  apply List.map_congr_left
  intro i hi
  simp [hl w xs i (hkeys i hi)]

/-! SerpentinePlane: even planes keep the row order, odd planes reverse it. -/

private theorem hno : ∀ n w i j a b, i < n → j < n → a < w → b < w →
    layout.bit n w i a = layout.bit n w j b → i = j ∧ a = b := by
  intro n w i j a b hi hj ha hb h
  simp only [layout] at h
  have hn : 0 < n := by omega
  have hab : a = b := by
    by_cases hlt : a < b
    · have hle : (a + 1) * n ≤ b * n := Nat.mul_le_mul_right n (by omega)
      have hle' : a * n + n ≤ b * n := by simpa [Nat.add_mul, Nat.one_mul] using hle
      have hoa : (if a % 2 = 0 then i else n - 1 - i) < n := by split <;> omega
      have hob : (if b % 2 = 0 then j else n - 1 - j) < n := by split <;> omega
      have hc : a * n + (if a % 2 = 0 then i else n - 1 - i) <
          b * n + (if b % 2 = 0 then j else n - 1 - j) := by omega
      omega
    · by_cases hgt : b < a
      · have hle : (b + 1) * n ≤ a * n := Nat.mul_le_mul_right n (by omega)
        have hle' : b * n + n ≤ a * n := by simpa [Nat.add_mul, Nat.one_mul] using hle
        have hoa : (if a % 2 = 0 then i else n - 1 - i) < n := by split <;> omega
        have hob : (if b % 2 = 0 then j else n - 1 - j) < n := by split <;> omega
        have hc : b * n + (if b % 2 = 0 then j else n - 1 - j) <
            a * n + (if a % 2 = 0 then i else n - 1 - i) := by omega
        omega
      · omega
  subst hab
  constructor
  · by_cases hp : a % 2 = 0
    · simp [hp] at h
      omega
    · simp [hp] at h
      omega
  · rfl

private theorem hbound : ∀ n w i b, i < n → b < w →
    layout.bit n w i b < 8 * byteCount (layout.capacity n w) := by
  intro n w i b hi hb
  simp only [layout, byteCount]
  have hle : (b + 1) * n ≤ w * n := Nat.mul_le_mul_right n (by omega)
  have hle' : b * n + n ≤ w * n := by simpa [Nat.add_mul, Nat.one_mul] using hle
  have hwcomm : w * n = n * w := Nat.mul_comm w n
  have ho : (if b % 2 = 0 then i else n - 1 - i) < n := by split <;> omega
  have hlt : b * n + (if b % 2 = 0 then i else n - 1 - i) < n * w := by omega
  have hceil : n * w ≤ 8 * ((n * w + 7) / 8) := by omega
  omega

private theorem hlossless : lossless layout := lossless_of_nonoverlap layout hno hbound

theorem sound_DictionaryProbe : DictionaryProbe.Goal := dictionaryProbe_of_lossless layout hlossless

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_DictionaryProbe
