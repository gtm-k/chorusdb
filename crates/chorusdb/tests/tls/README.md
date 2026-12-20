# Certificates for tests only

These four files let the tests run an `https://` server on this machine
and check that ChorusDB reads from it, and refuses one it should not
trust. **They protect nothing.** The private key here is public: never
trust `ca.pem` outside a test, and never use `server.key` for a real
server.

| File | What it is |
|---|---|
| `ca.pem` | The certificate of a certificate authority made for these tests. Its private key was thrown away after it signed `server.pem`, so it cannot sign anything else. |
| `server.pem` | A certificate that authority signed for the name `localhost`, for use as a server. |
| `server.key` | The private key that goes with `server.pem`. |
| `other-ca.pem` | The certificate of a second authority that signed nothing: a reader that trusts only this one must refuse the test server. Its private key was thrown away too. |

All are valid from 2026-12-20 for 100 years, so that the tests do not
start failing on a date.

## How they were made

With the `openssl` command line tool (3.0), elliptic-curve keys (P-256):

```bash
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -config ca.cnf -key ca.key -sha256 -days 36500 -out ca.pem
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out server.key
openssl req -new -key server.key -subj "/CN=localhost" -out server.csr
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
  -days 36500 -sha256 -extfile leaf.ext -out server.pem
rm ca.key
```

`ca.cnf` gave the authority its name and marked it as one
(`basicConstraints = critical,CA:TRUE`, `keyUsage = critical,keyCertSign,cRLSign`).
`leaf.ext` held:

```text
subjectAltName = DNS:localhost
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = serverAuth
```

`other-ca.pem` was made like `ca.pem`, with another name and another key.
