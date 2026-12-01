"""The error of a read that the node could not answer. It lives in a module of its own because the runtime imports the administrative endpoint and the
endpoint has to catch it."""


class NoAnswer(Exception):
    """A read that the node could not answer: it is busy, it took too long or it has stopped. It is not the answer "there is no such thing"."""
