"""Handoffs (AT1): a document written from a chat - goal, state, decisions, what did not
work, open items, next steps, references, the user's requests and a starting message - so a
new chat (or the user, weeks later) can go on without it.

* `text` - the transcript, the machine facts, the prompts (v2, decision 2747), the parts of
  a long chat and the machine check after writing (AX9); no I/O.
* `service` - `HandoffService`: the requests, the steps between runs (`side_work`, 2766),
  where a finished one is stored (a project file, or a note in the Notes folder of
  handoffs - 2769) and the project's numbers (AX3).
"""

from delve.handoffs.service import (
    FOLDER_ID,
    FOLDER_NAME,
    HandoffError,
    HandoffService,
    handoff_detail,
    handoff_out,
)

__all__ = [
    "FOLDER_ID",
    "FOLDER_NAME",
    "HandoffError",
    "HandoffService",
    "handoff_detail",
    "handoff_out",
]
