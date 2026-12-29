"""Run it with: python demo.py"""

from outbox import AgentTools, NotAllowed, Outbox

outbox = Outbox(":memory:")
agent = AgentTools(outbox)
public_posts: list[str] = []


def working_network(content: str, attempt_id: str) -> str:
    public_posts.append(content)
    return f"remote-{len(public_posts)}"


def network_that_loses_the_reply(content: str, attempt_id: str) -> str:
    public_posts.append(content)
    raise TimeoutError("no reply")


def attempt(label: str, action) -> None:
    try:
        print(f"{label}: {action().state}")
    except NotAllowed as error:
        print(f"{label}: refused ({error})")


print("1. The agent edits a post after a person approved it")
post = agent.draft("New video on Friday")
outbox.approve(post.id, post.revision, by="ana")
agent.edit(post.id, "New video on Thursday")
attempt("   send", lambda: outbox.send(post.id, 2, working_network))
outbox.approve(post.id, 2, by="ana")
attempt("   send after approving revision 2", lambda: outbox.send(post.id, 2, working_network))

print("2. The network publishes the post, but its reply is lost")
post = agent.draft("Behind the scenes")
outbox.approve(post.id, post.revision, by="ana")
attempt("   send", lambda: outbox.send(post.id, 1, network_that_loses_the_reply))
attempt("   retry", lambda: outbox.retry(post.id))
attempt("   a person checks", lambda: outbox.resolve(post.id, published=True, by="ana"))

print(f"Public posts: {public_posts}")
