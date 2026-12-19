# qa_triage

Triage the failed jobs of a Ceph [teuthology](https://github.com/ceph/teuthology) QA
run: find the ones that are already-known problems, and hand the rest to a person
with the evidence gathered and a draft tracker comment ready.

It lives in a repository of its own,
[aainscow/qa-triage](https://github.com/aainscow/qa-triage), with the library of
what it has learned, which everyone who uses it adds to. That repository is
private: its owner adds people as collaborators. A read-only snapshot of it, under the
same license as Ceph's code, is public:
[aainscow/qa-triage-public](https://github.com/aainscow/qa-triage-public).

`qa_triage.sh` here clones it into `qa-triage/`, which git ignores, the first time,
brings it up to date each time after, and runs it, with this ceph clone for the
source checkouts and the fix check:

```
$ src/script/qa_triage/qa_triage.sh https://pulpito.ceph.com/<run>/
```

It clones over ssh, with your GitHub key. Where that fails, as on a host whose ssh
key for GitHub is a deploy key, it clones over https with gh's sign-in, if gh is
signed in (`gh auth login`), for its own git commands only. Where GitHub takes no
ssh key from the host and gh is installed but not signed in, it stops and asks you
to run `gh auth login` first, as qa_triage could neither stay up to date nor share
what you teach it. `QA_TRIAGE_REPO=https://github.com/aainscow/qa-triage.git` clones over https from the
start. Over https without gh, git asks for a password: give it a classic token with the
`repo` scope, with a short expiry. GitHub's fine-grained tokens cannot reach a
repository you are a collaborator on, so its page for making one does not offer this
one. Clone this repository, not a fork of it: qa_triage brings itself up to date from
the repository it was cloned from, and shares what you teach it there, so a fork would
get neither updates nor what others teach it, and nobody else would get what you teach
it. Its README, `qa-triage/README.md` once it is cloned, says the rest.
