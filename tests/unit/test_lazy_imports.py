"""Services must only be imported when they are used (issue #175).

Each check runs in a fresh interpreter, because this test process has already
imported every service.
"""

import subprocess
import sys

import pytest

LOADED = """
import sys
loaded = {m for m in sys.modules if m.startswith("mpesakit")}
"""


def run(code: str) -> None:
    """Run code in a fresh interpreter, failing if it raises."""
    subprocess.run([sys.executable, "-c", code], check=True)


@pytest.mark.parametrize("client", ["MpesaClient", "AsyncMpesaClient"])
def test_creating_a_client_imports_no_services(client):
    """Creating a client loads no service modules."""
    run(
        f"from mpesakit import {client}\n{client}('key', 'secret')\n"
        + LOADED
        + "assert not {m for m in loaded if m.startswith('mpesakit.services')}\n"
        + "assert 'mpesakit.mpesa_express' not in loaded\n"
    )


@pytest.mark.parametrize("client", ["MpesaClient", "AsyncMpesaClient"])
def test_using_a_service_imports_only_that_service(client):
    """Using one service loads only that facade."""
    run(
        f"from mpesakit import {client}\n"
        f"c = {client}('key', 'secret')\n"
        "assert c.express is c.express\n"
        "assert c.stk_push == c.express.push\n"
        "assert c.stk_query == c.express.query\n"
        + LOADED
        + "services = {m for m in loaded if m.startswith('mpesakit.services.')}\n"
        + "assert services == {'mpesakit.services.express'}, services\n"
    )


@pytest.mark.parametrize("client", ["MpesaClient", "AsyncMpesaClient"])
def test_every_service_can_be_built(client):
    """Every service attribute builds once and is reused."""
    run(
        f"from mpesakit import {client}\n"
        f"c = {client}('key', 'secret')\n"
        "for name in ('express', 'b2c', 'b2b', 'transactions', 'tax', 'balance',\n"
        "             'reversal', 'bill', 'dynamic_qr', 'c2b', 'ratiba', 'imsi',\n"
        "             'swap', 'bonga'):\n"
        "    assert getattr(c, name) is getattr(c, name)\n"
    )


def test_services_package_exports_still_import():
    """The public names of mpesakit.services still import."""
    run(
        "import mpesakit.services as s\n"
        "assert s.express.StkPushService is s.StkPushService\n"
        "from mpesakit.services import *\n"
        "assert all(hasattr(s, name) for name in s.__all__)\n"
        "assert not hasattr(s, 'NoSuchService')\n"
    )
