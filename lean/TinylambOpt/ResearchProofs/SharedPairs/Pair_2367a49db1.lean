import TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2367a49db1
open TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback

namespace V1
def flushBlocked (s : Slot) (t : Image) (wal : Nat) : Bool :=
  t.incarnation != s.live.incarnation || wal < t.wal ||
    s.disk.any (fun d => d.incarnation == t.incarnation && t.revision < d.revision)

theorem finish_blocked (s : Slot) (t : Image) (wal : Nat) (h : flushBlocked s t wal = true) :
    finish s t wal = s := by
  unfold finish flushBlocked at *
  simp [h]

theorem finish_allowed (s : Slot) (t : Image) (wal : Nat) (h : flushBlocked s t wal = false) :
    finish s t wal = {s with disk := some t, dirty := s.live != t} := by
  unfold finish flushBlocked at *
  simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2367a49db1
