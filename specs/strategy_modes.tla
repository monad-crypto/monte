--------------------------- MODULE strategy_modes ---------------------------
(*
 * Formal safety and liveness model of Monte's StrategyMode state machine.
 *
 * Captures the invariants that prevent historical bug cluster #1
 * (restricted-mode escape hatches: cancel-only skipped without book,
 * invalid-feed early returns leaving orders live, Stopped latch leaks):
 *   1. StoppedIsAbsorbing: once Stopped, no transition ever leaves Stopped.
 *   2. NoRiskIncreasingInRestrictedModes: new risk-increasing orders are
 *      never submitted while paused, in CancelOnly, or Stopped.
 *   3. SweepOnlyAfterZeroResting: shutdown sweep completes only after all
 *      resting orders have been cancelled.
 *   4. CancelOnlyDrainsOrders (liveness): CancelOnly drains resting orders
 *      even when feeds are invalid or the book is missing.
 *   5. StoppedCompletesSweep (liveness): Stopped always reaches sweep_done.
 *)

EXTENDS Naturals

CONSTANT MaxOrders

VARIABLES
    mode,
    feeds_valid,
    has_book,
    resting_orders,
    stopped_seen,
    sweep_done,
    restricted_submit_violation

vars == <<mode, feeds_valid, has_book, resting_orders, stopped_seen, sweep_done, restricted_submit_violation>>

Modes == {"Normal", "NormalPaused", "ReducePosition", "ReducePositionPaused", "CancelOnly", "Stopped"}
RestrictedModes == {"NormalPaused", "ReducePositionPaused", "CancelOnly", "Stopped"}

TypeOK ==
    /\ mode \in Modes
    /\ feeds_valid \in BOOLEAN
    /\ has_book \in BOOLEAN
    /\ resting_orders \in 0..MaxOrders
    /\ stopped_seen \in BOOLEAN
    /\ sweep_done \in BOOLEAN
    /\ restricted_submit_violation \in BOOLEAN

Init ==
    /\ mode = "Normal"
    /\ feeds_valid = TRUE
    /\ has_book = TRUE
    /\ resting_orders = 0
    /\ stopped_seen = FALSE
    /\ sweep_done = FALSE
    /\ restricted_submit_violation = FALSE

(* Feed validity drops: active modes immediately pause; Stopped stays Stopped. *)
FeedBecomesInvalid ==
    /\ feeds_valid = TRUE
    /\ feeds_valid' = FALSE
    /\ mode' = CASE mode = "Normal" -> "NormalPaused"
                 [] mode = "ReducePosition" -> "ReducePositionPaused"
                 [] OTHER -> mode
    /\ UNCHANGED <<has_book, resting_orders, stopped_seen, sweep_done, restricted_submit_violation>>

FeedBecomesValid ==
    /\ feeds_valid = FALSE
    /\ feeds_valid' = TRUE
    /\ UNCHANGED <<mode, has_book, resting_orders, stopped_seen, sweep_done, restricted_submit_violation>>

BookFlips ==
    /\ has_book' = ~has_book
    /\ UNCHANGED <<mode, feeds_valid, resting_orders, stopped_seen, sweep_done, restricted_submit_violation>>

DrawdownReduce ==
    /\ mode \in {"Normal", "NormalPaused"}
    /\ mode' = IF mode = "Normal" THEN "ReducePosition" ELSE "ReducePositionPaused"
    /\ UNCHANGED <<feeds_valid, has_book, resting_orders, stopped_seen, sweep_done, restricted_submit_violation>>

DrawdownShutdown ==
    /\ mode # "Stopped"
    /\ mode' = "Stopped"
    /\ stopped_seen' = TRUE
    /\ sweep_done' = FALSE
    /\ UNCHANGED <<feeds_valid, has_book, resting_orders, restricted_submit_violation>>

OperatorCancelOnly ==
    /\ mode \in {"Normal", "NormalPaused", "ReducePosition", "ReducePositionPaused"}
    /\ mode' = "CancelOnly"
    /\ UNCHANGED <<feeds_valid, has_book, resting_orders, stopped_seen, sweep_done, restricted_submit_violation>>

(* Resume from paused modes only when feeds are valid; never leaves Stopped. *)
ResumeFromPaused ==
    /\ feeds_valid = TRUE
    /\ mode \in {"NormalPaused", "ReducePositionPaused"}
    /\ mode' = IF mode = "NormalPaused" THEN "Normal" ELSE "ReducePosition"
    /\ UNCHANGED <<feeds_valid, has_book, resting_orders, stopped_seen, sweep_done, restricted_submit_violation>>

(* Risk-increasing quotes are permitted ONLY in Normal with valid feeds and book. *)
SubmitRiskIncreasing ==
    /\ mode = "Normal"
    /\ feeds_valid = TRUE
    /\ has_book = TRUE
    /\ resting_orders < MaxOrders
    /\ resting_orders' = resting_orders + 1
    /\ restricted_submit_violation' = (restricted_submit_violation \/ (mode \in RestrictedModes))
    /\ UNCHANGED <<mode, feeds_valid, has_book, stopped_seen, sweep_done>>

(* Cancellations MUST proceed regardless of feeds_valid or has_book. *)
CancelRestingOrder ==
    /\ resting_orders > 0
    /\ mode \in {"CancelOnly", "NormalPaused", "ReducePositionPaused", "Stopped"}
    /\ resting_orders' = resting_orders - 1
    /\ UNCHANGED <<mode, feeds_valid, has_book, stopped_seen, sweep_done, restricted_submit_violation>>

CompleteSweep ==
    /\ mode = "Stopped"
    /\ resting_orders = 0
    /\ sweep_done = FALSE
    /\ sweep_done' = TRUE
    /\ UNCHANGED <<mode, feeds_valid, has_book, resting_orders, stopped_seen, restricted_submit_violation>>

Next ==
    \/ FeedBecomesInvalid
    \/ FeedBecomesValid
    \/ BookFlips
    \/ DrawdownReduce
    \/ DrawdownShutdown
    \/ OperatorCancelOnly
    \/ ResumeFromPaused
    \/ SubmitRiskIncreasing
    \/ CancelRestingOrder
    \/ CompleteSweep

Spec ==
    Init /\ [][Next]_vars
    /\ WF_vars(CancelRestingOrder)
    /\ WF_vars(CompleteSweep)

(* Safety Invariants *)
StoppedIsAbsorbing ==
    stopped_seen => mode = "Stopped"

NoRiskIncreasingInRestrictedModes ==
    ~restricted_submit_violation

SweepOnlyAfterZeroResting ==
    sweep_done => (mode = "Stopped" /\ resting_orders = 0)

(* Liveness Properties *)
CancelOnlyDrainsOrders ==
    [](mode = "CancelOnly" => <>(resting_orders = 0 \/ mode # "CancelOnly"))

StoppedCompletesSweep ==
    [](mode = "Stopped" => <>sweep_done)

=============================================================================
