"""Waits for a server that a test has started."""
import http.client, socket, ssl, time


def ready(port, process, ca=None, seconds=60):
    """Comes back once /readyz says 200 and the next port, the one for gRPC, takes connections.
    Ends the test when the server ends or the time is over. With a CA file it asks over TLS."""
    end = time.time() + seconds
    while time.time() < end:
        if process.poll() is not None:
            raise SystemExit(f"the server on port {port} ended with {process.returncode}")
        c = http.client.HTTPSConnection("127.0.0.1", port, timeout=2, context=ssl.create_default_context(cafile=ca)) if ca else http.client.HTTPConnection("127.0.0.1", port, timeout=2)
        try:
            c.request("GET", "/readyz")
            if c.getresponse().status == 200:
                return socket.create_connection(("127.0.0.1", port + 1), 2).close()
        except (OSError, http.client.HTTPException):
            pass
        finally:
            c.close()
        time.sleep(0.05)
    raise SystemExit(f"the server on port {port} was not ready after {seconds} s")
