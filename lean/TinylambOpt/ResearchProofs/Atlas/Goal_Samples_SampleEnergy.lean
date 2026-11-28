import TinylambOpt.ResearchProofs.SharedPairs.Pair_e55ff38f15
import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

/-!
A query can use a synopsis to avoid inspecting some input only when the claimed bounds
hold for the underlying data.

Proved

- `Samples.SampleEnergy` — `∀ xs k, 2 ≤ k → k ≤ xs.length → let q := (xs.map (·^2)).sum
  ((sums xs k).map (·^2)).sum = (choose (xs.length-1) (k-1):Int)*q + (choose
  (xs.length-2) (k-2):Int)*(xs.sum^2-q)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Samples_SampleEnergy
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e55ff38f15.V1 (choose_diag choose_eq_zero_of_lt choose_split perm_append_singleton_cons perm_sum_int samples_energy_cons samples_energy_one samples_energy_total samples_length samples_nil_of_length_lt samples_self samples_sum_total sum_map_add_const sum_map_square_add sums_cons sums_one_perm)

open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Samples

/-! Exhaustive small-input sanity check (values in [-2,2], length <= 3,
    k = 2 or 3): the pilot SUM second moment identity holds on every case. -/

def enum (n : Nat) : List (List Int) :=
  (List.range (5 ^ n)).map (fun c =>
    (List.range n).map (fun i => ((c / 5 ^ i) % 5 : Nat) - 2))

def checkCase (xs : List Int) (k : Nat) : Bool :=
  let q := (xs.map (fun x => x ^ 2)).sum
  ((sums xs k).map (fun z => z ^ 2)).sum =
    (choose (xs.length - 1) (k - 1) : Int) * q +
      (choose (xs.length - 2) (k - 2) : Int) * (xs.sum ^ 2 - q)

example : (enum 3).all (fun xs =>
    (List.range (xs.length + 1)).all (fun k => k < 2 || checkCase xs k)) := by
  native_decide

















theorem sound_SampleEnergy : SampleEnergy.Goal := by
  intro xs k hk hlen
  exact samples_energy_total xs k hk hlen

end TinylambOpt.ResearchProofs.Atlas.Goal_Samples_SampleEnergy
