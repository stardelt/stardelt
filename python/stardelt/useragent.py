"""One user agent for every HTTP call the CLI and the API client make."""

import requests


def user_agent():
    import stardelt

    return f"stardelt-cli/{stardelt.__version__} (+https://stardelt.io)"


def session():
    """A ``requests.Session`` that sends the stardelt user agent."""
    http = requests.Session()
    http.headers["User-Agent"] = user_agent()
    return http
