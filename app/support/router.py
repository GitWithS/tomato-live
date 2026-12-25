"""POST /api/support/ask: grounded answers about one order (ADR-0006, ADR-0012)."""

from fastapi import APIRouter, Depends, Request

from app.auth.deps import current_principal
from app.auth.tokens import Principal
from app.support.schemas import AskRequest, AskResponse
from app.support.service import answer_question

router = APIRouter(prefix="/api/support", tags=["support"])


@router.post(
    "/ask",
    response_model=AskResponse,
    responses={404: {"description": "No such order, or the caller is not a party to it"}},
)
async def ask(
    body: AskRequest, request: Request, principal: Principal = Depends(current_principal)
) -> AskResponse:
    """Answer a question about ONE order (its customer, restaurant, assigned rider, or an admin may ask).

    Every tool reads only `order_id`, in one read-only snapshot. The server writes the whole answer from
    evidence; `evidence` lists every fact the answer rests on. `unavailable` names what the question asked
    for that cannot be answered yet (an ETA, a delay cause) - these are never guessed. The question itself is
    neither echoed nor stored. With GEMINI_API_KEY set, Gemini chooses the templates after genuinely calling
    the tools (`source: llm`); otherwise, or on any failure, the answer is deterministic (`fallback_reason`).
    """
    return await answer_question(
        request.app.state.engine,
        body.order_id,
        body.question,
        principal,
        llm=request.app.state.support_llm,
    )
