# @intx/crypto

Web Crypto-backed cryptographic provider. Ed25519 key generation,
import, sign, and verify; canonicalisation of text and byte
payloads; SHA-256 hashing; SSH and PGP detached signature formats;
ASCII armoring; AEAD encryption; and the credential cipher.

`aeadEncrypt` and `aeadDecrypt` use AES-256-GCM with additional
authenticated data. The ciphertext is a versioned
`enc:aead:<keyid>:<base64>` string, and `isCiphertext` identifies it.
`AEAD_KEY_BYTES` is the required key length.

`createEnvKeyCredentialCipher` builds the `CredentialCipher` that
encrypts stored credential secrets with a configured key.
`createNoopCredentialCipher` builds a cipher that stores secrets as
plaintext, for tests and local development only. `apps/hub` and
`apps/sidecar` build the env-key cipher.

`@intx/crypto/keys` exposes Ed25519 key generation, import, public-key
derivation, signing, and verification without loading the SSH or PGP modules.

The exported `Ed25519Crypto` implements the `CryptoProvider` contract
that the mail and storage layers depend on. Consumed by
`@intx/mime` (detached PGP signatures on outbound mail),
`@intx/hub-sessions` (SSH commit signatures on hub-side repos),
`@intx/db` (principal keys and token hashes), `@intx/hub-api`
(token hashes and signatures on hub-sent mail), and
`@intx/workflow-host` (per-child keys and IPC signatures).

```ts
import { generateKeyPair, createEd25519Crypto } from "@intx/crypto";

const keyPair = await generateKeyPair();
const provider = createEd25519Crypto(keyPair);

const signature = await provider.sign(new TextEncoder().encode("hello"));
```
