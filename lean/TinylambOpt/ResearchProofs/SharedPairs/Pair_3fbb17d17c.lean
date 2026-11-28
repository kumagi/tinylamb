import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes testBit_foldl_row testBit_or_iff testBit_two_pow)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem atByte_little (n k j : Nat) (hj : j < k) :
    atByte (little n k) j = (n / 256 ^ j) % 256 := by
  unfold atByte little
  have hj' : j < (List.range k).length := by simpa [List.length_range]
  simp [List.getElem?_eq_getElem (by simp [List.length_map, List.length_range, hj] : j < ((List.range k).map (fun i => (n / 256 ^ i) % 256)).length)]

theorem file_testBit (l : Layout) (w : Nat) (xs : List Nat) (j r : Nat)
    (hj : j < byteCount (l.capacity xs.length w)) (hr : r < 8) :
    (atByte (file l w xs) j).testBit r = (image l w xs).testBit (j * 8 + r) := by
  unfold file
  rw [atByte_little _ _ j hj]
  have h256 : (256 : Nat) = 2 ^ 8 := by decide
  have hp : (2 ^ 8) ^ j = 2 ^ (8 * j) := by rw [← Nat.pow_mul]
  rw [h256, hp, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow]
  have hr8 : r < 8 := hr
  simp only [hr8, decide_true, Bool.true_and]
  congr 1
  omega

theorem testBit_image (l : Layout) (w : Nat) (xs : List Nat) (p : Nat)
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

theorem testBit_image_eq (l : Layout) (w : Nat) (xs : List Nat) (i b : Nat)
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

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c
