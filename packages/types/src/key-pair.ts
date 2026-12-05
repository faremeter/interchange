// ---------------------------------------------------------------------------
// Cryptographic Identity (ARCHITECTURE.md § Cryptographic Identity,
//                         IMPLEMENTATION.md § Cryptographic Identity: Key Formats)
// ---------------------------------------------------------------------------

/**
 * An Ed25519 key pair as raw bytes. The private key is 32 bytes; the public
 * key is the corresponding 32-byte compressed point.
 *
 * Key material is represented as Uint8Array throughout so it stays
 * runtime-agnostic (Bun, Node, browser) and never accidentally leaks through
 * JSON serialization.
 */
export type KeyPair = {
  privateKey: Uint8Array;
  publicKey: Uint8Array;
};

/**
 * A key-bound cryptographic provider. Each instance is constructed with a
 * specific agent's Ed25519 key pair and holds the private key internally.
 *
 * `sign` uses the instance's own private key — no key parameter is accepted.
 * `verify` accepts a public key parameter so the holder can verify messages
 * from arbitrary senders without constructing a new provider instance.
 *
 * The in-memory transport stores one CryptoProvider per registered agent and
 * calls `crypto.sign(content)` during `send()` without passing keys around.
 *
 * Key formats (IMPLEMENTATION.md):
 * - Ed25519 in SSH format — control plane interactions
 * - Ed25519 in PGP format — message-level signatures over SMTP/IMAP
 * - Ed25519 in X.509 format — TLS mutual auth certificates
 *
 * `getPublicKey` returns the raw public key bytes so callers can publish
 * them to the control plane or embed them in discovery metadata.
 */
export interface CryptoProvider {
  /**
   * Sign `content` with the instance's private key. Returns the Ed25519
   * detached signature as raw bytes.
   */
  sign(content: Uint8Array): Promise<Uint8Array>;

  /**
   * Sign `payload` with the instance's private key using the SSH signature
   * envelope (sshsig). Returns an ASCII-armored SSH SIGNATURE block suitable
   * for the `gpgsig` header of a git commit or any other site that consumes
   * `git verify-commit`-compatible signatures. The framing differs from
   * `sign`'s raw output; callers that need either format should pick the
   * matching method rather than reframing the result themselves.
   */
  signSSH(payload: string): Promise<string>;

  /**
   * Verify that `signature` over `content` was produced by `publicKey`.
   * Returns true if the signature is valid; false otherwise.
   */
  verify(
    content: Uint8Array,
    signature: Uint8Array,
    publicKey: Uint8Array,
  ): Promise<boolean>;

  /** The public key for this instance, as raw bytes. */
  getPublicKey(): Uint8Array;
}

/**
 * Generate a fresh Ed25519 key pair. The returned pair is used to construct
 * a CryptoProvider instance.
 */
export type GenerateKeyPair = () => Promise<KeyPair>;
