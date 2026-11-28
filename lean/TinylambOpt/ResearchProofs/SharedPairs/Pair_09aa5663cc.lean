import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_09aa5663cc
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => let p := gen n; p ++ p.flatMap (fun xs => [0 :: xs, 1 :: xs, 2 :: xs, 3 :: xs])

def pages (n : Nat) : List (List (List Nat)) :=
  let ls := gen n
  [[]] ++ ls.map (fun a => [a]) ++ ls.flatMap (fun a => ls.map (fun b => [a, b]))

def minFrom (start : Int) : List Int → Int
  | [] => start
  | x :: xs => min start (minFrom (start + x) xs)

end V1

namespace V2
end V2

end TinylambOpt.ResearchProofs.SharedPairs.Pair_09aa5663cc
