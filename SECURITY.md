# Security

## Alpha boundary

The CLI starts the adapter command supplied by the caller and exchanges JSON
over standard input and output. It does not sandbox that process. Running an
untrusted adapter is therefore equivalent to running untrusted code.

OCOR v0.1 makes no claim about authentication, authorization, network
transport security, remote execution, multi-tenant isolation, durable storage,
or deployment safety. Do not place secrets in requests, reports, examples, or
diagnostics.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting for this repository. Do not open
a public issue containing sensitive vulnerability details.
