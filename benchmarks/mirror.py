"""
A mirror of the Iowa Data Hub in your own computer.

    uv run python benchmarks/mirror.py

A benchmark against the real API would measure your internet connection, and it is different every
day. This server has the same paths as the API. The first time you ask for a file it downloads it,
and after that it sends you the copy in your disk. Every pipeline gets the same bytes at the same
speed, and Iowa sends each file only once.
"""
import shutil
import ssl
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import urlopen

API = "https://idh-be.iowa.gov"
ADDRESS = "localhost:8443"
FILES = Path(__file__).parent / "work" / "mirror"
CERTIFICATE = FILES / "certificate.pem"
PRIVATE_KEY = FILES / "private_key.pem"

# The files somebody has asked for since the server started
served = set()


def create_certificate():
    """
    The pipelines ask for https, so our server needs a certificate. We sign it ourselves, and the
    benchmark tells the pipelines to trust it.
    """
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "3650",
            "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
            "-addext", "basicConstraints=critical,CA:FALSE",
            "-keyout", PRIVATE_KEY, "-out", CERTIFICATE,
        ],
        check=True, capture_output=True,
    )


def local_copy(path):
    """
    Returns the file of a path of the API. If we don't have it yet, we download it.
    """
    file = FILES / path.strip("/").replace("/", "_")
    if not file.exists():
        unfinished = file.with_name(file.name + ".tmp")
        with urlopen(API + path) as response, unfinished.open("wb") as output:
            shutil.copyfileobj(response, output)
        unfinished.rename(file)
    return file


class Mirror(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            file = local_copy(self.path)
        except OSError as error:
            self.send_error(502, str(error))
            return
        served.add(file)
        self.send_response(200)
        self.send_header("Content-Length", str(file.stat().st_size))
        self.end_headers()
        with file.open("rb") as content:
            shutil.copyfileobj(content, self.wfile, 1024 * 1024)

    def log_message(self, *args):
        """By default the server prints a line per request. We don't need them."""


def create_server():
    FILES.mkdir(parents=True, exist_ok=True)
    if not CERTIFICATE.exists():
        create_certificate()
    host, port = ADDRESS.split(":")
    server = ThreadingHTTPServer((host, int(port)), Mirror)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(CERTIFICATE, PRIVATE_KEY)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    return server


if __name__ == "__main__":
    print(f"Mirror of {API} at https://{ADDRESS}")
    create_server().serve_forever()
