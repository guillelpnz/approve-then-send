"""Let an agent prepare posts without letting it publish them unseen or twice.

One table, one file, standard library only.

A post is sent when all of these hold:
  * a person approved the exact revision that is about to go out;
  * this worker claimed it, in the same query that checked the approval;
  * no earlier attempt has an unknown result.
"""

import sqlite3
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS posts (
    id                INTEGER PRIMARY KEY,
    content           TEXT    NOT NULL,
    revision          INTEGER NOT NULL DEFAULT 1,
    approved_revision INTEGER,
    approved_by       TEXT,
    state             TEXT    NOT NULL DEFAULT 'waiting'
        CHECK (state IN ('waiting', 'sending', 'published', 'failed', 'review')),
    attempt_id        TEXT,
    lease_until       REAL,
    remote_id         TEXT,
    note              TEXT
)
"""


class Rejected(Exception):
    """The network said no, so nothing was published.

    A transport must raise this only when it is certain. Any other exception
    is treated as "we do not know what happened".
    """


class NotAllowed(Exception):
    """The post is not in a state, or at a revision, that allows this."""


@dataclass(frozen=True)
class Post:
    id: int
    content: str
    revision: int
    approved_revision: int | None
    approved_by: str | None
    state: str
    attempt_id: str | None
    lease_until: float | None
    remote_id: str | None
    note: str | None


# Receives the content and the attempt ID, and returns the network's own ID.
Transport = Callable[[str, str], str]


class Outbox:
    def __init__(
        self,
        path: str,
        lease_seconds: float = 300,
        clock: Callable[[], float] = time.time,
    ):
        # Autocommit: every statement below is its own transaction.
        self._db = sqlite3.connect(path, isolation_level=None, timeout=10)
        self._db.row_factory = sqlite3.Row
        self._db.execute(SCHEMA)
        self._lease_seconds = lease_seconds
        self._clock = clock

    def close(self) -> None:
        self._db.close()

    def get(self, post_id: int) -> Post:
        row = self._db.execute("SELECT * FROM posts WHERE id = ?", (post_id,)).fetchone()
        if row is None:
            raise KeyError(post_id)
        return Post(**dict(row))

    # Preparing. Safe to give to an agent.

    def draft(self, content: str) -> Post:
        cursor = self._db.execute("INSERT INTO posts (content) VALUES (?)", (content,))
        return self.get(cursor.lastrowid)

    def edit(self, post_id: int, content: str) -> Post:
        """Create a new revision. The old approval no longer matches it."""
        self._change(
            post_id,
            """UPDATE posts
               SET    content = :content, revision = revision + 1, state = 'waiting', note = NULL
               WHERE  id = :id AND state IN ('waiting', 'failed')""",
            content=content,
        )
        return self.get(post_id)

    # Deciding. Only for a person.

    def approve(self, post_id: int, revision: int, by: str) -> Post:
        """Approve the revision the person was looking at, not the latest one."""
        self._change(
            post_id,
            """UPDATE posts
               SET    approved_revision = :revision, approved_by = :by
               WHERE  id = :id AND revision = :revision AND state = 'waiting'""",
            revision=revision,
            by=by,
        )
        return self.get(post_id)

    def resolve(self, post_id: int, published: bool, by: str) -> Post:
        """Record what a person found after checking an unconfirmed attempt."""
        self._change(
            post_id,
            """UPDATE posts
               SET    state = :state, note = :note
               WHERE  id = :id AND state = 'review'""",
            state="published" if published else "failed",
            note=f"checked by {by}",
        )
        return self.get(post_id)

    # Sending. Run by a worker.

    def send(self, post_id: int, revision: int, transport: Transport) -> Post:
        """Claim the post and send it. Raises NotAllowed if it cannot be claimed."""
        attempt_id = uuid.uuid4().hex
        content = self._claim(post_id, revision, attempt_id)
        try:
            remote_id = transport(content, attempt_id)
        except Rejected as error:
            self._finish(post_id, attempt_id, "failed", note=str(error))
        except Exception as error:  # A timeout, a lost reply: it may be public.
            self._finish(post_id, attempt_id, "review", note=repr(error))
        else:
            self._finish(post_id, attempt_id, "published", remote_id=remote_id)
        return self.get(post_id)

    def retry(self, post_id: int) -> Post:
        """Allow another attempt, only after a confirmed failure."""
        self._change(
            post_id,
            "UPDATE posts SET state = 'waiting', note = NULL WHERE id = :id AND state = 'failed'",
        )
        return self.get(post_id)

    def recover(self) -> int:
        """Move the posts of workers that died halfway to review.

        They are not sent again: the worker may have died after the network
        accepted the post. Returns how many were moved.
        """
        return self._db.execute(
            """UPDATE posts
               SET    state = 'review', note = 'the worker did not finish'
               WHERE  state = 'sending' AND lease_until <= ?""",
            (self._clock(),),
        ).rowcount

    def _claim(self, post_id: int, revision: int, attempt_id: str) -> str:
        # Checking and claiming are one statement, so nothing can change in
        # between. The attempt ID is stored before the network is called.
        now = self._clock()
        rows = self._db.execute(
            """UPDATE posts
               SET    state = 'sending', attempt_id = :attempt, lease_until = :lease
               WHERE  id = :id
                 AND  state = 'waiting'
                 AND  revision = :revision
                 AND  approved_revision = revision
               RETURNING content""",
            {
                "id": post_id,
                "revision": revision,
                "attempt": attempt_id,
                "lease": now + self._lease_seconds,
            },
        ).fetchall()
        if not rows:
            raise NotAllowed(self._explain(post_id))
        return rows[0]["content"]

    def _finish(
        self,
        post_id: int,
        attempt_id: str,
        state: str,
        remote_id: str | None = None,
        note: str | None = None,
    ) -> None:
        # A slow worker may answer after recover() moved its post to review.
        # Its answer still counts, but only for its own attempt.
        self._db.execute(
            """UPDATE posts
               SET    state = :state, remote_id = :remote_id, note = :note
               WHERE  id = :id AND attempt_id = :attempt AND state IN ('sending', 'review')""",
            {
                "id": post_id,
                "attempt": attempt_id,
                "state": state,
                "remote_id": remote_id,
                "note": note,
            },
        )

    def _change(self, post_id: int, query: str, **values: object) -> None:
        if self._db.execute(query, {"id": post_id, **values}).rowcount == 0:
            raise NotAllowed(self._explain(post_id))

    def _explain(self, post_id: int) -> str:
        post = self.get(post_id)
        return (
            f"post {post.id} is '{post.state}' at revision {post.revision}, "
            f"approved revision: {post.approved_revision}"
        )


class AgentTools:
    """The only methods to expose to an agent. It cannot approve or send."""

    def __init__(self, outbox: Outbox):
        self._outbox = outbox

    def draft(self, content: str) -> Post:
        return self._outbox.draft(content)

    def edit(self, post_id: int, content: str) -> Post:
        return self._outbox.edit(post_id, content)

    def status(self, post_id: int) -> Post:
        return self._outbox.get(post_id)
