"""Bullseye Serving API entrypoint."""

from serving.app import create_app


def get_app():
    return create_app()


__all__ = ["create_app", "get_app"]
