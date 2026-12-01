from importlib.metadata import version

import procurement


def test_package_is_installed_with_matching_version():
    # The version is declared in pyproject.toml and in the package; they must not drift.
    assert procurement.__version__ == version("procurement")
