module

public import CoreSafety

@[expose] public section

namespace Skiff.ClientContract

structure Entry (Command : Type) where
  term : Nat
  command : Command

/-- A successful reply identifies the admitted command in the committed log
and returns the result of running it after precisely the preceding commands.
`before` is the contiguous application history at the reply point. The
callback model is deterministic and describes a successful execution. -/
theorem success_matches_committed_command {Command Result : Type}
    {admitted committed before after : List (Entry Command)}
    {requested applied : Entry Command} {reply : Result}
    (run : List Command → Command → Result)
    (admission : admitted[before.length]? = some requested)
    (identity : CoreSafety.EntryIdentity Entry.term admitted committed)
    (applyCommitted : before ++ applied :: after <+: committed)
    (matchedTerm : requested.term = applied.term)
    (callback : reply = run (before.map Entry.command) applied.command) :
    before ++ [requested] <+: committed ∧
      reply = run (before.map Entry.command) requested.command := by
  have atOffset : committed[before.length]? = some applied := by
    obtain ⟨remaining, rfl⟩ := applyCommitted
    simp [List.append_assoc]
  have same := identity before.length requested applied admission atOffset matchedTerm
  subst applied
  have throughRequest : before ++ [requested] <+: before ++ requested :: after :=
    ⟨after, by simp [List.append_assoc]⟩
  exact ⟨throughRequest.trans applyCommitted, callback⟩

/-- The caller observes the reply channel separately from the worker.
`proposing` begins when the worker checks the deadline, before core admission. -/
inductive RequestProgress where
  | queued
  | proposing
  | admitted
  | committed
  | discarded

inductive WorkerStep : RequestProgress → RequestProgress → Prop where
  | checkDeadline (expired : Bool) :
      WorkerStep .queued (if expired then .discarded else .proposing)
  | admit : WorkerStep .proposing .admitted
  | commit : WorkerStep .admitted .committed

inductive WaitResult (Result : Type) where
  | reply (value : Result)
  | outcomeUnknown

-- `recv_timeout` observes a reply if one is received; ending the wait does
-- not send any instruction to the worker or change its current progress.
def finishWait {Result : Type} (progress : RequestProgress) (reply : Option Result) :
    WaitResult Result × RequestProgress :=
  (reply.elim .outcomeUnknown .reply, progress)

theorem timeout_does_not_cancel {Result : Type} (progress : RequestProgress) :
    finishWait (Result := Result) progress none = (.outcomeUnknown, progress) :=
  rfl

/-- The same timeout is compatible with expiry in the queue, admission or
commit after the wait, or an already committed request whose reply was
not received. -/
theorem timeout_leaves_commit_unknown :
    WorkerStep ((finishWait (Result := Unit) .queued none).2) .discarded ∧
    WorkerStep ((finishWait (Result := Unit) .proposing none).2) .admitted ∧
    WorkerStep ((finishWait (Result := Unit) .admitted none).2) .committed ∧
    (finishWait (Result := Unit) .committed none).1 = .outcomeUnknown :=
  ⟨WorkerStep.checkDeadline true, WorkerStep.admit, WorkerStep.commit, rfl⟩

end Skiff.ClientContract
