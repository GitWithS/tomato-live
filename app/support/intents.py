"""Deterministic intent classification (Milestone 4a; ADR-0012). English, whole words, lowercased.

The FIRST rule that matches wins, in this order:
  1 OUT_OF_SCOPE       actions we cannot take (refund, complaint, change address, coupon, menu, poem...)
  2 CANCELLATION       cancel, cancelled, canceled, cancellation
  3 DISPATCH_PROGRESS  a rider word AND a progress word (no, not, yet, still, searching, find, attempts...)
  4 RIDER_ASSIGNMENT   a rider word (rider, driver, delivery partner, assigned, who is delivering...)
  5 PAYMENT            pay, paid, payment, charged
  6 DELAY_REASON       delay words only (late, delay, slow, stuck, taking so long, still waiting)
  7 DELIVERY_TIME      when, eta, how long, arrive, arrival, what time
  8 ORDER_STATUS       where, status, update, track - and anything that matched nothing (a general summary)

"why" is deliberately NOT a keyword: "why?" alone is a status question, and the rest of the sentence decides
("why was it cancelled" -> CANCELLATION, "why no rider yet" -> DISPATCH_PROGRESS, "why is it late" -> DELAY).

Separately from the intent, the classifier records whether the question asks WHEN (eta) and/or WHY LATE
(delay cause); the planner uses that to say plainly what it cannot answer yet.
"""

import re
from dataclasses import dataclass

OUT_OF_SCOPE = "OUT_OF_SCOPE"
CANCELLATION = "CANCELLATION"
DISPATCH_PROGRESS = "DISPATCH_PROGRESS"
RIDER_ASSIGNMENT = "RIDER_ASSIGNMENT"
PAYMENT = "PAYMENT"
DELAY_REASON = "DELAY_REASON"
DELIVERY_TIME = "DELIVERY_TIME"
ORDER_STATUS = "ORDER_STATUS"

INTENTS = (
    OUT_OF_SCOPE,
    CANCELLATION,
    DISPATCH_PROGRESS,
    RIDER_ASSIGNMENT,
    PAYMENT,
    DELAY_REASON,
    DELIVERY_TIME,
    ORDER_STATUS,
)


def _words(*terms: str) -> re.Pattern[str]:
    return re.compile(r"\b(?:" + "|".join(re.escape(t).replace(r"\ ", r"\s+") for t in terms) + r")\b")


OUT_OF_SCOPE_TERMS = _words(
    "refund", "refunds", "complaint", "complain", "coupon", "discount", "menu", "address", "change my",
    "change the", "poem", "joke", "story", "recipe", "write",
)  # fmt: skip
CANCEL_TERMS = _words("cancel", "cancelled", "canceled", "cancellation", "cancelling", "canceling")
RIDER_TERMS = _words(
    "rider", "riders", "driver", "drivers", "courier", "delivery partner", "delivery person", "delivery boy",
    "assigned", "assign", "who is delivering", "who's delivering",
)  # fmt: skip
PROGRESS_TERMS = _words(
    "no", "not", "yet", "still", "searching", "search", "find", "found", "finding", "attempt", "attempts",
    "how many", "nobody", "no one", "anyone",
)  # fmt: skip
PAYMENT_TERMS = _words("pay", "paid", "payment", "payments", "charged", "charge")
DELAY_TERMS = _words(
    "late",
    "delay",
    "delayed",
    "delays",
    "slow",
    "stuck",
    "taking so long",
    "taking long",
    "still waiting",
    "so long",
)
TIME_TERMS = _words("when", "eta", "how long", "arrive", "arrives", "arriving", "arrival", "what time")


@dataclass(frozen=True)
class Classification:
    intent: str
    asks_eta: bool  # the question asks when the order will arrive
    asks_delay_cause: bool  # the question asks why the order is late


def classify(question: str) -> Classification:
    q = question.lower()
    asks_eta = bool(TIME_TERMS.search(q))
    asks_cause = bool(DELAY_TERMS.search(q))
    rider = bool(RIDER_TERMS.search(q))
    if OUT_OF_SCOPE_TERMS.search(q):
        intent = OUT_OF_SCOPE
    elif CANCEL_TERMS.search(q):
        intent = CANCELLATION
    elif rider and PROGRESS_TERMS.search(q):
        intent = DISPATCH_PROGRESS
    elif rider:
        intent = RIDER_ASSIGNMENT
    elif PAYMENT_TERMS.search(q):
        intent = PAYMENT
    elif asks_cause:
        intent = DELAY_REASON
    elif asks_eta:
        intent = DELIVERY_TIME
    else:
        intent = ORDER_STATUS
    return Classification(intent=intent, asks_eta=asks_eta, asks_delay_cause=asks_cause)
