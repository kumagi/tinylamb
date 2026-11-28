import TinylambOpt.ResearchGoals.S3Durability.ParallelReplay

/-!
Proofs for partitioned replay. A single-partition record leaves every other
partition alone, so each partition's final value depends only on its own
records in log order. Barriers split the log into runs, and each run is
replayed by the workers.
-/

namespace TinylambOpt.ResearchProofs.S3Durability.ParallelReplay

open TinylambOpt.ResearchGoals.S3Durability.ParallelReplay

theorem partitioned_replay : PartitionedReplay.Goal := by
  unfold PartitionedReplay.Goal
  intro P S _ st rs p
  induction rs generalizing st with
  | nil => simp [replay, worker]
  | cons r rs ih =>
    have h1 : replay st (r :: rs) p = replay (step st r) rs p := by
      simp [replay, List.foldl_cons]
    rw [h1, ih (step st r)]
    by_cases hp : r.part = p
    · simp [worker, step, hp]
    · have hp' : ¬ p = r.part := fun h => hp h.symm
      simp [worker, step, hp, hp']

/-- The workers on a run compute sequential replay of that run. -/
theorem runWorkers_eq {P S : Type} [DecidableEq P] (st : State P S)
    (rs : List (Rec P S)) : runWorkers st rs = replay st rs := by
  have h := partitioned_replay
  unfold PartitionedReplay.Goal at h
  funext p
  simp only [runWorkers]
  exact (h P S st rs p).symm

/-- Parallel replay with a pending run equals sequential replay of the run
followed by the rest of the log. -/
theorem parallel_replay_run {P S : Type} [DecidableEq P] :
    ∀ (es : List (Entry P S)) (st : State P S) (run : List (Rec P S)),
      parallelReplay st run es = replayLog (replay st run) es := by
  intro es
  induction es with
  | nil => intro st run; simp [parallelReplay, replayLog, runWorkers_eq]
  | cons e es ih =>
    intro st run
    cases e with
    | single r =>
      simp only [parallelReplay]
      rw [ih st (run ++ [r])]
      simp [replayLog, applyEntry, replay, List.foldl_append]
    | barrier f =>
      simp only [parallelReplay]
      rw [ih (f (runWorkers st run)) [], runWorkers_eq]
      simp [replayLog, applyEntry, replay]

theorem parallel_replay : ParallelReplayEq.Goal := by
  unfold ParallelReplayEq.Goal
  intro P S _ st es
  have h := parallel_replay_run es st []
  simpa [replay] using h

end TinylambOpt.ResearchProofs.S3Durability.ParallelReplay
