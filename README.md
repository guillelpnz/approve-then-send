# approve-then-send

A small Python example of how to let an AI agent prepare posts without letting it publish something nobody has seen, or publish it twice.

It is one file with no dependencies: [`outbox.py`](outbox.py). You need Python 3.11 or later.

```bash
python demo.py
python -m unittest -v
```

## The rules

**A person approves an exact revision.** Editing the text creates a new revision, and the old approval stops matching. `AgentTools` has the only methods an agent should get: `draft`, `edit` and `status`.

**One query checks the approval and claims the post.** If two workers arrive together, only one changes the row. If the text changed a moment earlier, neither does.

```sql
UPDATE posts
SET    state = 'sending', attempt_id = :attempt, lease_until = :lease
WHERE  id = :id
  AND  state = 'waiting'
  AND  revision = :revision
  AND  approved_revision = revision
RETURNING content
```

**Not knowing is not failing.** A timeout does not tell you whether the post went out. Each attempt ends in one of three ways:

| Result | What happened | What you can do |
|---|---|---|
| `published` | The network confirmed it | Nothing else |
| `failed` | The network said no | Retry |
| `review` | No clear answer, or the worker died halfway | A person checks. Retrying is refused |

## What it does not do

- It cannot tell whether a post is public after a lost reply. It stops and asks a person. If your network accepts an idempotency key, pass it the `attempt_id`.
- Some posts will wait for a person even though they did go out. That is the price of not sending duplicates.
- `AgentTools` limits what you expose to the agent. It is not a security boundary: an agent that can run code or open the database can skip it.
- The lease must be longer than your network timeout, and something has to call `recover()` from time to time.

## Where it comes from

I use these rules in Creator Publisher Studio, a product I built to schedule videos on Instagram, YouTube and TikTok. Studio is written in TypeScript and its code is private. This is a separate, smaller version written to explain the idea. The [case study](https://lupidev.com/caso-studio) tells the full story.

## License

[MIT](LICENSE)
