/-!
Partitioned WAL replay for opening a branch (`docs/s3-branching.md`, section
7.3). Records that change a single partition (a page, or a key shard of one
LSM tree) are applied by separate workers, each in log order. A barrier
record (page allocation, tree destruction, a columnar install) may change any
partition and is applied alone, after every worker has drained. These goals
state, for any number of partitions and records, that both procedures give
the same state as applying the whole log in order.
-/

namespace TinylambOpt.ResearchGoals.S3Durability.ParallelReplay

/-- A database state split into partitions. -/
abbrev State (P S : Type) := P → S

/-- A record that changes one partition. -/
structure Rec (P S : Type) where
  part : P
  apply : S → S

/-- A log entry: a single-partition record, or a barrier that may change any
partition. -/
inductive Entry (P S : Type) where
  | single (r : Rec P S)
  | barrier (f : State P S → State P S)

variable {P S : Type} [DecidableEq P]

/-- Apply one single-partition record. -/
def step (st : State P S) (r : Rec P S) : State P S :=
  fun p => if p = r.part then r.apply (st p) else st p

/-- Sequential replay of single-partition records in log order. -/
def replay (st : State P S) (rs : List (Rec P S)) : State P S :=
  rs.foldl step st

/-- Apply one log entry. -/
def applyEntry (st : State P S) : Entry P S → State P S
  | .single r => step st r
  | .barrier f => f st

/-- Sequential replay of a whole log in order. -/
def replayLog (st : State P S) (es : List (Entry P S)) : State P S :=
  es.foldl applyEntry st

/-- What the worker of partition `p` computes from its starting value `s`:
its own records, in log order. -/
def worker (p : P) (s : S) (rs : List (Rec P S)) : S :=
  (rs.filter (fun r => decide (r.part = p))).foldl (fun acc r => r.apply acc) s

/-- Every worker runs on a run of single-partition records. -/
def runWorkers (st : State P S) (rs : List (Rec P S)) : State P S :=
  fun p => worker p (st p) rs

/-- Parallel replay: collect single-partition records into a pending run; at a
barrier, let the workers finish the run, then apply the barrier alone. -/
def parallelReplay : State P S → List (Rec P S) → List (Entry P S) → State P S
  | st, run, [] => runWorkers st run
  | st, run, .single r :: es => parallelReplay st (run ++ [r]) es
  | st, run, .barrier f :: es => parallelReplay (f (runWorkers st run)) [] es

namespace PartitionedReplay
/-- Per-partition workers give, in every partition, the state of sequential
replay. -/
def Goal : Prop :=
  ∀ (P S : Type) [DecidableEq P] (st : State P S) (rs : List (Rec P S)) (p : P),
    replay st rs p = worker p (st p) rs
end PartitionedReplay

namespace ParallelReplayEq
/-- Parallel replay with barriers gives the state of sequential replay of the
whole log. -/
def Goal : Prop :=
  ∀ (P S : Type) [DecidableEq P] (st : State P S) (es : List (Entry P S)),
    parallelReplay st [] es = replayLog st es
end ParallelReplayEq

end TinylambOpt.ResearchGoals.S3Durability.ParallelReplay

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
