import TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bd314b81f9
open TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents

namespace V1
theorem take_append_prefix (xs ys : List Nat) (c : Nat) :
    (xs.take c) ++ (ys.take (c - xs.length)) = (xs ++ ys).take c := by
  induction xs generalizing c with
  | nil => simp
  | cons x xs ih =>
      cases c with
      | zero => simp
      | succ c =>
          simp [ih]

theorem drop_take_append (xs ys : List Nat) (s c : Nat) :
    (xs.drop s).take c ++ (ys.drop (s - xs.length)).take (c - (xs.length - s)) =
      ((xs ++ ys).drop s).take c := by
  induction xs generalizing s c with
  | nil => simp
  | cons x xs ih =>
      cases s with
      | zero =>
          simpa using take_append_prefix (x :: xs) ys c
      | succ s =>
          simpa [Nat.succ_sub_succ_eq_sub] using ih s c

theorem scatter_slice_aux (chunks : List (List Nat)) (base start len : Nat) :
    let bases := (chunks.map List.length).scanl (·+·) base
    ((bases.zip chunks).flatMap (fun (p, bs) =>
      (bs.drop (start - p)).take (start + len - max p start))) =
      (chunks.flatten.drop (start - base)).take (start + len - max base start) := by
  induction chunks generalizing base with
  | nil => simp
  | cons chunk rest ih =>
      simp only [List.map_cons, List.scanl_cons, List.zip_cons_cons, List.flatMap_cons,
        List.flatten_cons]
      rw [ih (base + chunk.length)]
      have hs : start - (base + chunk.length) = (start - base) - chunk.length := by omega
      have hc : start + len - max (base + chunk.length) start =
          (start + len - max base start) - (chunk.length - (start - base)) := by omega
      rw [hs, hc]
      exact drop_take_append chunk rest.flatten (start - base) (start + len - max base start)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bd314b81f9
