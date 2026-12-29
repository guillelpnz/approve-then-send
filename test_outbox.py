import multiprocessing
import os
import tempfile
import threading
import unittest
from pathlib import Path

from outbox import AgentTools, NotAllowed, Outbox, Rejected


class Network:
    """A fake social network that remembers what it received."""

    def __init__(self, error: Exception | None = None):
        self.received: list[str] = []
        self.error = error

    def __call__(self, content: str, attempt_id: str) -> str:
        self.received.append(content)
        if self.error:
            raise self.error
        return f"remote-{len(self.received)}"


def die_after_sending(path: str, post_id: int) -> None:
    def transport(content: str, attempt_id: str) -> str:
        os._exit(1)

    Outbox(path).send(post_id, 1, transport)


class OutboxTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = str(Path(folder.name) / "outbox.db")
        self.now = 1000.0
        self.outbox = self.open()

    def open(self) -> Outbox:
        outbox = Outbox(self.path, lease_seconds=60, clock=lambda: self.now)
        self.addCleanup(outbox.close)
        return outbox

    def approved(self, content: str = "hello") -> int:
        post = self.outbox.draft(content)
        self.outbox.approve(post.id, post.revision, by="ana")
        return post.id

    # Approval

    def test_an_approved_post_is_sent(self):
        network = Network()
        post = self.outbox.send(self.approved(), 1, network)
        self.assertEqual((post.state, post.remote_id), ("published", "remote-1"))
        self.assertEqual(network.received, ["hello"])

    def test_nothing_goes_out_without_approval(self):
        network = Network()
        post = self.outbox.draft("hello")
        with self.assertRaises(NotAllowed):
            self.outbox.send(post.id, 1, network)
        self.assertEqual(network.received, [])

    def test_an_edit_cancels_the_approval(self):
        network = Network()
        post_id = self.approved()
        self.outbox.edit(post_id, "something else")
        for revision in (1, 2):
            with self.assertRaises(NotAllowed):
                self.outbox.send(post_id, revision, network)
        self.assertEqual(network.received, [])

    def test_a_person_cannot_approve_a_revision_that_has_changed(self):
        post = self.outbox.draft("hello")
        self.outbox.edit(post.id, "something else")
        with self.assertRaises(NotAllowed):
            self.outbox.approve(post.id, post.revision, by="ana")

    def test_a_worker_with_an_old_revision_backs_off(self):
        network = Network()
        post_id = self.approved()
        self.outbox.edit(post_id, "new text")
        self.outbox.approve(post_id, 2, by="ana")
        with self.assertRaises(NotAllowed):
            self.outbox.send(post_id, 1, network)
        self.assertEqual(network.received, [])

    def test_the_agent_has_no_way_to_approve_or_send(self):
        tools = {name for name in dir(AgentTools) if not name.startswith("_")}
        self.assertEqual(tools, {"draft", "edit", "status"})

    # Sending once

    def test_only_one_of_many_workers_sends(self):
        network = Network()
        post_id = self.approved()
        barrier = threading.Barrier(8)
        results = []

        def work():
            outbox = Outbox(self.path)
            barrier.wait()
            try:
                results.append(outbox.send(post_id, 1, network).state)
            except NotAllowed:
                results.append("backed off")
            finally:
                outbox.close()

        workers = [threading.Thread(target=work) for _ in range(8)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()

        self.assertEqual(sorted(results), ["backed off"] * 7 + ["published"])
        self.assertEqual(network.received, ["hello"])

    def test_a_post_cannot_change_while_it_is_being_sent(self):
        post_id = self.approved()
        other = self.open()

        def transport(content: str, attempt_id: str) -> str:
            with self.assertRaises(NotAllowed):
                other.edit(post_id, "changed halfway")
            return "remote-1"

        self.assertEqual(self.outbox.send(post_id, 1, transport).state, "published")

    def test_the_attempt_is_stored_before_calling_the_network(self):
        post_id = self.approved()
        other = self.open()
        seen = []

        def transport(content: str, attempt_id: str) -> str:
            seen.append(other.get(post_id).attempt_id == attempt_id)
            return "remote-1"

        self.outbox.send(post_id, 1, transport)
        self.assertEqual(seen, [True])

    # Not knowing is not failing

    def test_a_confirmed_failure_can_be_retried(self):
        post_id = self.approved()
        post = self.outbox.send(post_id, 1, Network(error=Rejected("too long")))
        self.assertEqual((post.state, post.note), ("failed", "too long"))
        self.outbox.retry(post_id)
        self.assertEqual(self.outbox.send(post_id, 1, Network()).state, "published")

    def test_a_lost_reply_goes_to_review_and_is_not_sent_again(self):
        network = Network(error=TimeoutError())
        post_id = self.approved()
        self.assertEqual(self.outbox.send(post_id, 1, network).state, "review")
        with self.assertRaises(NotAllowed):
            self.outbox.retry(post_id)
        with self.assertRaises(NotAllowed):
            self.outbox.edit(post_id, "try again")
        with self.assertRaises(NotAllowed):
            self.outbox.send(post_id, 1, network)
        self.assertEqual(network.received, ["hello"])

    def test_a_person_settles_an_unconfirmed_attempt(self):
        for published, state in ((True, "published"), (False, "failed")):
            with self.subTest(state=state):
                post_id = self.approved()
                self.outbox.send(post_id, 1, Network(error=TimeoutError()))
                post = self.outbox.resolve(post_id, published, by="ana")
                self.assertEqual(post.state, state)

    def test_a_worker_that_dies_halfway_leaves_the_post_for_review(self):
        post_id = self.approved()
        worker = multiprocessing.get_context("spawn").Process(
            target=die_after_sending, args=(self.path, post_id)
        )
        worker.start()
        worker.join()
        self.assertEqual(worker.exitcode, 1)
        self.assertEqual(self.outbox.get(post_id).state, "sending")

        self.now = self.outbox.get(post_id).lease_until - 1
        self.assertEqual(self.outbox.recover(), 0)
        self.now += 1
        self.assertEqual(self.outbox.recover(), 1)
        self.assertEqual(self.outbox.get(post_id).state, "review")

    def test_a_slow_worker_can_still_confirm_its_own_attempt(self):
        post_id = self.approved()
        other = self.open()

        def transport(content: str, attempt_id: str) -> str:
            self.now += 61
            other.recover()
            self.assertEqual(other.get(post_id).state, "review")
            return "remote-1"

        self.assertEqual(self.outbox.send(post_id, 1, transport).state, "published")

    def test_a_slow_worker_cannot_overwrite_a_newer_attempt(self):
        post_id = self.approved()
        other = self.open()

        def slow(content: str, attempt_id: str) -> str:
            self.now += 61
            other.recover()
            other.resolve(post_id, published=False, by="ana")
            other.retry(post_id)
            other.send(post_id, 1, Network(error=TimeoutError()))
            raise Rejected("late answer")

        self.assertEqual(self.outbox.send(post_id, 1, slow).state, "review")


if __name__ == "__main__":
    unittest.main()
