import TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchProofs.SharedPairs.Sig_80ff2dbd9a

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `Vertical.Transcode` — Convert from this physical order to tight row-major bytes
  using lane reads.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_Vertical_Transcode
open TinylambOpt.ResearchProofs.SharedPairs.Sig_80ff2dbd9a.V1 (word_congr_mod)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c.V1 (atByte_little file_testBit testBit_image testBit_image_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V2 (sum_testBit_eq_mod)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (getD_eq_map mem_lanes testBit_foldl_row testBit_or_iff testBit_two_pow)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-! Self-contained proof that the vertical bit layout can be transcoded to
tight row-major bytes.  The vertical layout is lossless, and losslessness
implies transcoding because `pack w` only reads each value modulo `2^w`. -/


private theorem footprint_mem (l : Layout) (n w i j : Nat) (hj : j < w) :
    l.bit n w i j / 8 ∈ footprint l n w i := by
  unfold footprint
  exact List.mem_eraseDups.mpr (List.mem_map.mpr ⟨j, by simp [lanes, List.mem_range, hj], rfl⟩)

private theorem addressSet_mem (l : Layout) (n w : Nat) (rows : List Nat) {i j : Nat}
    (hi : i ∈ rows) (hj : j < w) : l.bit n w i j / 8 ∈ addressSet l n w rows := by
  unfold addressSet
  refine List.mem_eraseDups.mpr ?_
  refine List.mem_flatMap.mpr ⟨i, hi, footprint_mem l n w i j hj⟩

private theorem fetch_eq_of_agree (l : Layout) (n w i : Nat) (a b : Nat → Nat)
    (h : ∀ j, j < w → a (l.bit n w i j / 8) = b (l.bit n w i j / 8)) :
    fetch l n w i a = fetch l n w i b := by
  unfold fetch lanes
  congr 1
  apply List.map_congr_left
  intro j hj
  have hjw : j < w := by simpa [List.mem_range] using hj
  simp [h j hjw]


theorem transcode_of_lossless (l : Layout) (hl : lossless l) : transcode l := by
  intro w xs
  show pack w ((List.range xs.length).map
    (fun i => fetch l xs.length w i (atByte (file l w xs)))) = pack w xs
  have hfetch : (List.range xs.length).map (fun i => fetch l xs.length w i (atByte (file l w xs))) =
      xs.map (· % 2 ^ w) := by
    rw [← getD_eq_map xs (· % 2 ^ w)]
    apply List.map_congr_left
    intro i hi
    have hiw : i < xs.length := by simpa [List.mem_range] using hi
    exact hl w xs i hiw
  rw [hfetch]
  unfold pack
  have hw : word w (xs.map (· % 2 ^ w)) = word w xs :=
    word_congr_mod w (xs.map (· % 2 ^ w)) xs (by simp [Nat.mod_mod])
  rw [hw]
  simp

/-! ## Bit-level infrastructure -/



/-! ## General image characterization -/



-- testBit of foldl-or over a lane: sets bit (f b) iff b in bs and cond b

-- testBit of the whole image

/-! ## eraseDups helpers (missing in v4.36 Init) -/

private theorem length_eraseDups_le [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.length ≤ l.length := by
  match l with
  | [] => simp
  | a :: as =>
      rw [List.eraseDups_cons]
      simp only [List.length_cons]
      have h1 : (as.filter fun b => !b == a).eraseDups.length ≤ (as.filter fun b => !b == a).length :=
        length_eraseDups_le (as.filter fun b => !b == a)
      have h2 : (as.filter fun b => !b == a).length ≤ as.length := List.length_filter_le _ _
      omega
termination_by l.length
decreasing_by
  simp_wf
  exact Nat.lt_succ_of_le (List.length_filter_le _ _)

private theorem nodup_eraseDups [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  match l with
  | [] => simp
  | a :: as =>
      rw [List.eraseDups_cons]
      rw [List.nodup_cons]
      refine ⟨?_, nodup_eraseDups (as.filter fun b => !b == a)⟩
      intro hmem
      rw [List.mem_eraseDups] at hmem
      rw [List.mem_filter] at hmem
      have h := hmem.2
      simp at h
termination_by l.length
decreasing_by
  simp_wf
  exact Nat.lt_succ_of_le (List.length_filter_le _ _)

/-! ## Generic lossless / maskedPatch / planePredicate / pageBudget -/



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

/-! ## Vertical layout instances -/

private theorem vno : ∀ n w i j a b, i < n → j < n → a < w → b < w →
    Vertical.layout.bit n w i a = Vertical.layout.bit n w j b → i = j ∧ a = b := by
  intro n w i j a b hi hj ha hb h
  simp only [Vertical.layout] at h
  have hn : 0 < n := by omega
  have hab : a = b := by
    by_cases hlt : a < b
    · have hle : (a + 1) * n ≤ b * n := Nat.mul_le_mul_right n (by omega)
      have hle' : a * n + n ≤ b * n := by simpa [Nat.add_mul, Nat.one_mul] using hle
      have hcontra : a * n + i < b * n + j := by omega
      omega
    · by_cases hgt : b < a
      · have hle : (b + 1) * n ≤ a * n := Nat.mul_le_mul_right n (by omega)
        have hle' : b * n + n ≤ a * n := by simpa [Nat.add_mul, Nat.one_mul] using hle
        have hcontra : b * n + j < a * n + i := by omega
        omega
      · omega
  subst hab
  constructor
  · omega
  · rfl

private theorem vbound : ∀ n w i b, i < n → b < w →
    Vertical.layout.bit n w i b < 8 * byteCount (Vertical.layout.capacity n w) := by
  intro n w i b hi hb
  simp only [Vertical.layout, byteCount]
  have hle : (b + 1) * n ≤ w * n := Nat.mul_le_mul_right n (by omega)
  have hle' : b * n + n ≤ w * n := by simpa [Nat.add_mul, Nat.one_mul] using hle
  have hwcomm : w * n = n * w := Nat.mul_comm w n
  have hlt : b * n + i < n * w := by omega
  have hceil : n * w ≤ 8 * ((n * w + 7) / 8) := by omega
  omega

theorem sound_Transcode : Vertical.Transcode.Goal := by
  exact transcode_of_lossless Vertical.layout (lossless_of_nonoverlap Vertical.layout vno vbound)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_Vertical_Transcode
