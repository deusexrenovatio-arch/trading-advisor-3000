import hashlib
import io
import ssl
from datetime import date
from types import SimpleNamespace
from urllib import request
from urllib.error import HTTPError

import pytest

from trading_advisor_3000.product_plane.data_plane.moex import iss_tls
from trading_advisor_3000.product_plane.data_plane.moex.iss_client import MoexISSClient


class _EmptyHistoryPage(io.BytesIO):
    headers = {"Content-Type": "application/json"}

    def __init__(self) -> None:
        super().__init__(b'{"history":{"columns":[],"data":[]}}')


def test_public_iss_uses_verified_origin_scoped_trust(monkeypatch):
    used = []
    default_certs = set(ssl.create_default_context().get_ca_certs(binary_form=True))

    def build_opener(*handlers):
        tls = next(h for h in handlers if isinstance(h, request.HTTPSHandler))
        redirects = next(h for h in handlers if isinstance(h, request.HTTPRedirectHandler))
        assert tls._context.verify_mode == ssl.CERT_REQUIRED
        assert tls._context.check_hostname
        loaded_certs = set(tls._context.get_ca_certs(binary_form=True))
        assert default_certs <= loaded_certs
        assert any(
            hashlib.sha256(cert).hexdigest()
            == "d26d2d0231b7c39f92cc738512ba54103519e4405d68b5bd703e9788ca8ecf31"
            for cert in loaded_certs
        )

        def open_page(req, *, timeout):
            used.append(("ISS", req.full_url))
            for target in (
                "http://iss.moex.com/iss/",
                "https://other.example/iss/",
                "https://iss.moex.com:444/iss/",
            ):
                with pytest.raises(HTTPError):
                    redirects.redirect_request(req, None, 302, "Found", {}, target)
            same = redirects.redirect_request(
                req, None, 302, "Found", {}, "https://iss.moex.com/iss/"
            )
            assert same.full_url == "https://iss.moex.com/iss/"
            return _EmptyHistoryPage()

        return SimpleNamespace(open=open_page)

    def system_urlopen(req, *, timeout):
        used.append(("system", req.full_url))
        return _EmptyHistoryPage()

    monkeypatch.setattr(request, "build_opener", build_opener)
    monkeypatch.setattr(request, "urlopen", system_urlopen)
    for base_url in (
        "https://iss.moex.com",
        "https://iss.moex.com:443",
        "https://iss.moex.com.other.example",
        "https://iss.moex.com:444",
    ):
        MoexISSClient(base_url=base_url).fetch_history_board_securities(
            engine="futures", market="forts", board="RFUD", trade_date=date(2026, 4, 1)
        )

    assert [mode for mode, _ in used] == ["ISS", "ISS", "system", "system"]


def test_iss_rejects_replaced_trust_anchor(tmp_path, monkeypatch):
    pem = tmp_path / "russian_trusted_root_ca.pem"
    pem.write_text(ssl.DER_cert_to_PEM_cert(b"not the pinned certificate"), encoding="ascii")
    monkeypatch.setattr(iss_tls, "files", lambda _package: tmp_path)

    with pytest.raises(ValueError, match="does not match its SHA-256"):
        iss_tls._iss_tls_context.__wrapped__()
