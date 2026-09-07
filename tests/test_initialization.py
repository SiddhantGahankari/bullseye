"""Sanity checks for environment and package initialization."""


def test_package_import():
    import config
    import features
    import ingestion
    import streaming

    assert all([config, features, ingestion, streaming])
