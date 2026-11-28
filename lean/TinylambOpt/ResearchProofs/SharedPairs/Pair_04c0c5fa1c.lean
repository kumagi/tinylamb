import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_04c0c5fa1c
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.RollingFingerprint

namespace V1
def modulus : Nat := 65521

def fpPow (xs : List Nat) : Nat := 257 ^ xs.length % modulus

def fpHash (xs : List Nat) : Nat := xs.foldl (fun h x => (257 * h + x) % modulus) 0

def rawHash (xs : List Nat) : Nat := xs.foldl (fun h x => 257 * h + x) 0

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

theorem raw_append (a b : List Nat) :
    rawHash (a ++ b) = rawHash a * 257 ^ b.length + rawHash b := by
  rw [show rawHash (a ++ b) = b.foldl (fun h x => 257 * h + x) (rawHash a) by
    simp [rawHash, List.foldl_append]]
  exact raw_fold (rawHash a) b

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

theorem fpPow_append (a b : List Nat) : fpPow (a ++ b) = fpPow a * fpPow b % modulus := by
  simp [fpPow, List.length_append, Nat.pow_add, Nat.mul_mod]

theorem fpHash_append (a b : List Nat) :
    fpHash (a ++ b) = (fpHash a * fpPow b + fpHash b) % modulus := by
  rw [fpHash_eq_raw_mod, fpHash_eq_raw_mod, fpHash_eq_raw_mod, fpPow, raw_append]
  simp only [Nat.add_mod, Nat.mul_mod, Nat.mod_mod]

theorem stitch_agg : stitch agg := by
  intro a b
  simp only [agg]
  change (fpPow a * fpPow b % modulus, (fpHash a * fpPow b + fpHash b) % modulus) =
    (fpPow (a ++ b), fpHash (a ++ b))
  exact Prod.ext (fpPow_append a b).symm (fpHash_append a b).symm

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_04c0c5fa1c
