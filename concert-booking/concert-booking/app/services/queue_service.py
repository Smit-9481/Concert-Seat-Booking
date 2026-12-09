import time
import uuid
from dataclasses import dataclass
from typing import Dict, Optional


@dataclass(slots=True)
class QueueEntry:
    token: str
    user_id: str
    show_id: str
    position: int
    bot_score: float
    created_at: float
    admitted: bool = False


class VirtualWaitingRoom:
    """
    Surge protection gate for 500k users in 10 minutes:
      - Issues queue tokens with priority penalty for high bot-risk scores
      - Admits users at a bounded token-bucket rate (e.g., 4,000/sec, max 5,000 active)
    """

    def __init__(
        self,
        enabled: bool = True,
        admission_rate_per_sec: int = 4000,
        max_active: int = 5000,
    ) -> None:
        self.enabled = enabled
        self.admission_rate_per_sec = admission_rate_per_sec
        self.max_active = max_active
        self._entries: Dict[str, QueueEntry] = {}
        self._user_tokens: Dict[tuple[str, str], str] = {}
        self._active_users: Dict[str, float] = {}
        self._counter: int = 0

    def enqueue(self, show_id: str, user_id: str, bot_score: float = 0.0) -> QueueEntry:
        key = (show_id, user_id)
        if key in self._user_tokens:
            existing = self._entries[self._user_tokens[key]]
            self._evaluate_admission(existing)
            return existing

        self._counter += 1
        # Bot penalty pushes suspected scalpers deeper in the admission queue without hard-blocking
        penalty_offset = int(bot_score * 5000)
        token = f"qt_{uuid.uuid4().hex[:16]}"
        entry = QueueEntry(
            token=token,
            user_id=user_id,
            show_id=show_id,
            position=self._counter + penalty_offset,
            bot_score=bot_score,
            created_at=time.time(),
            admitted=False,
        )
        self._entries[token] = entry
        self._user_tokens[key] = token
        self._evaluate_admission(entry)
        return entry

    def _prune_inactive(self) -> None:
        cutoff = time.time() - 300.0
        stale = [uid for uid, ts in self._active_users.items() if ts < cutoff]
        for uid in stale:
            del self._active_users[uid]

    def _evaluate_admission(self, entry: QueueEntry) -> None:
        if not self.enabled:
            entry.admitted = True
            return
        if entry.admitted:
            self._active_users[entry.user_id] = time.time()
            return

        self._prune_inactive()
        elapsed = max(0.05, time.time() - entry.created_at)
        admitted_budget = int(elapsed * self.admission_rate_per_sec) + self.max_active
        if entry.position <= admitted_budget and len(self._active_users) < self.max_active:
            entry.admitted = True
            self._active_users[entry.user_id] = time.time()

    def check_token(self, token: str) -> Optional[QueueEntry]:
        entry = self._entries.get(token)
        if entry is None:
            return None
        self._evaluate_admission(entry)
        return entry

    def is_user_admitted(self, show_id: str, user_id: str, queue_token: Optional[str] = None) -> bool:
        if not self.enabled:
            return True
        if queue_token:
            entry = self.check_token(queue_token)
            if entry and entry.show_id == show_id and entry.user_id == user_id and entry.admitted:
                return True
        tok = self._user_tokens.get((show_id, user_id))
        if tok:
            entry = self.check_token(tok)
            return bool(entry and entry.admitted)
        return False
