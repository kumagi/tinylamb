import TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9694151a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `NetworkBitOrder.DictionaryProbe` — Read only lanes requested by a probe and
  translate them through a possibly short dictionary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_NetworkBitOrder_DictionaryProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9694151a.V1 (atByte_little file_bit image_eq_imgAcc)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (bit_sum_mod brev brev_div brev_inj brev_mod byte_testBit imgAcc imgAcc_bit rowStep rowStep_bit rowStep_testBit row_pos_ne zipIdx_foldl_eq)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.NetworkBitOrder

/-! NetworkBitOrder stores tight-stream position `p = i*w+b` at physical cell
`brev p`, reversing the bit order inside each byte. `brev` is injective, so
each `(i,b)` cell keeps its own value; reading the serialized bytes at the
reversed position therefore recovers `xs[i] % 2^w`. A dictionary lookup only
depends on that value, so probing through the physical layout agrees with
probing through the logical values. -/

















/-! Physical point reads recover the logical value of any in-range row. -/
private theorem fetch_eq_value (w : Nat) (xs : List Nat) (i : Nat) (hi : i < xs.length) :
    fetch layout xs.length w i (atByte (file layout w xs)) = xs[i]?.getD 0 % 2^w := by
  let cap := align 8 (xs.length*w)
  have hcap_mul : cap % 8 = 0 := by
    dsimp [cap, align]
    omega
  have hcap_ge : xs.length*w ≤ cap := by
    dsimp [cap, align]
    omega
  have hbytes : 8 * byteCount cap = cap := by
    dsimp [byteCount]
    omega
  have himage_bit : ∀ b, b < w →
      (atByte (file layout w xs) ((brev (i*w+b))/8)).testBit ((brev (i*w+b))%8) =
        (image layout w xs).testBit (brev (i*w+b)) := by
    intro b hb
    have h1 : i*w + b < i*w + w := Nat.add_lt_add_left hb (i*w)
    have h2 : i*w + w = (i+1)*w := by rw [Nat.succ_mul]
    have hs : (i+1) ≤ xs.length := by omega
    have h3 : (i+1)*w ≤ xs.length*w := Nat.mul_le_mul_right w hs
    have hp_lt : i*w+b < xs.length*w := by omega
    have hp_lt_cap : i*w+b < cap := by omega
    have hq_lt_cap : brev (i*w+b) < cap := by
      dsimp [brev]
      omega
    have hq : brev (i*w+b) < 8*byteCount cap := by omega
    simpa [file, layout, cap] using
      (file_bit (image layout w xs) (byteCount cap) (brev (i*w+b)) hq)
  have hsum1 :
      ((List.range w).map (fun b =>
        if (atByte (file layout w xs) ((brev (i*w+b))/8)).testBit ((brev (i*w+b))%8) then 2^b else 0)).sum =
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (brev (i*w+b)) then 2^b else 0)).sum := by
    congr 1
    apply List.map_congr_left
    intro b hbm
    have hb : b < w := by simpa using hbm
    rw [himage_bit b hb]
  have hsum2 :
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (brev (i*w+b)) then 2^b else 0)).sum =
      xs[i]?.getD 0 % 2^w := by
    rw [image_eq_imgAcc]
    have hmap :
        ((List.range w).map (fun b =>
          if (imgAcc w 0 0 xs).testBit (brev (i*w+b)) then 2^b else 0)) =
        ((List.range w).map (fun b =>
          if (xs[i]?.getD 0).testBit b then 2^b else 0)) := by
      apply List.map_congr_left
      intro b hbm
      have hb : b < w := by simpa using hbm
      have ht := imgAcc_bit w 0 0 xs i b hb
      simp at ht
      rw [ht]
    rw [hmap]
    exact bit_sum_mod (xs[i]?.getD 0) w
  simpa [fetch, layout, lanes, brev] using hsum1.trans hsum2

theorem sound_DictionaryProbe : NetworkBitOrder.DictionaryProbe.Goal := by
  intro w xs dict keys hkeys
  apply List.map_congr_left
  intro i hi
  have hfetch := fetch_eq_value w xs i (hkeys i hi)
  rw [hfetch]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_NetworkBitOrder_DictionaryProbe
