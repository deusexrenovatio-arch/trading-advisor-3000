"""Keep the exchange's additional TLS trust scoped to its public ISS origin."""

import hashlib
import ssl
from functools import cache
from importlib.resources import files
from urllib import parse, request
from urllib.error import HTTPError

# Russian Trusted Root CA from https://www.gosuslugi.ru/crt, recommended by MOEX.
_ISS_CA_SHA256 = "d26d2d0231b7c39f92cc738512ba54103519e4405d68b5bd703e9788ca8ecf31"


def _is_public_iss_https(url: str) -> bool:
    origin = parse.urlsplit(url)
    return origin.scheme == "https" and origin.netloc.lower() in {
        "iss.moex.com",
        "iss.moex.com:443",
    }


class _IssRedirectHandler(request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not _is_public_iss_https(newurl):
            raise HTTPError(
                req.full_url, code, "Redirect outside the MOEX ISS HTTPS origin", headers, fp
            )
        return super().redirect_request(req, fp, code, msg, headers, newurl)


@cache
def _iss_tls_context() -> ssl.SSLContext:
    pem = files(__package__).joinpath("russian_trusted_root_ca.pem").read_text(encoding="ascii")
    certificate = ssl.PEM_cert_to_DER_cert(pem)
    if hashlib.sha256(certificate).hexdigest() != _ISS_CA_SHA256:
        raise ValueError("The bundled MOEX ISS trust anchor does not match its SHA-256")
    context = ssl.create_default_context()
    context.load_verify_locations(cadata=certificate)
    return context


def open_iss_request(req: request.Request, *, timeout: float):
    if not _is_public_iss_https(req.full_url):
        return request.urlopen(req, timeout=timeout)
    opener = request.build_opener(
        _IssRedirectHandler(), request.HTTPSHandler(context=_iss_tls_context())
    )
    return opener.open(req, timeout=timeout)
