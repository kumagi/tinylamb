import TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9694151a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `NetworkBitOrder.PlanePredicate` — BIT_TEST can produce matching row IDs from a
  single physical bit per row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_NetworkBitOrder_PlanePredicate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9694151a.V1 (atByte_little file_bit image_eq_imgAcc)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (brev brev_div brev_inj brev_mod byte_testBit imgAcc imgAcc_bit rowStep rowStep_bit rowStep_testBit row_pos_ne zipIdx_foldl_eq)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.NetworkBitOrder

/-! The physical cell of tight-stream position `p = i*w+b` is `brev p`, the
bit-reversal of `p` inside its byte. `brev` is an involution on byte cells, so
reading the physical bit at `brev p` from the serialized image recovers
exactly the bit that the writer put there for `(i,b)`. -/
















theorem sound_PlanePredicate : NetworkBitOrder.PlanePredicate.Goal := by
  intro w xs b hb
  unfold planeRows
  dsimp [layout, brev]
  unfold file
  apply List.filter_congr
  intro i hi
  simp only [List.mem_range] at hi
  let cap := align 8 (xs.length*w)
  have hcap_mod : cap % 8 = 0 := by
    dsimp [cap, align]
    omega
  have hcap_ge : xs.length*w ≤ cap := by
    dsimp [cap, align]
    omega
  have hbytes : 8 * byteCount cap = cap := by
    dsimp [byteCount]
    omega
  have hp_lt : i*w + b < xs.length*w := by
    have hi' : i + 1 ≤ xs.length := Nat.succ_le_of_lt hi
    have hmul : (i+1)*w ≤ xs.length*w := Nat.mul_le_mul_right w hi'
    have hp_le : i*w + b < (i+1)*w := by
      rw [Nat.succ_mul]
      omega
    omega
  have hp_lt_cap : i*w + b < cap := Nat.lt_of_lt_of_le hp_lt hcap_ge
  have hq_lt_cap : brev (i*w+b) < cap := by
    dsimp [brev]
    omega
  have hq : brev (i*w+b) < 8 * byteCount cap := by omega
  change (atByte (little (image layout w xs) (byteCount cap)) (brev (i*w+b)/8)).testBit
      (brev (i*w+b)%8) = (xs[i]?.getD 0).testBit b
  rw [file_bit (image layout w xs) (byteCount cap) (brev (i*w+b)) hq]
  rw [image_eq_imgAcc]
  have ht := imgAcc_bit w 0 0 xs i b hb
  simp at ht
  rw [ht]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_NetworkBitOrder_PlanePredicate
