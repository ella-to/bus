package bus

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"slices"
	"sync/atomic"

	"ella.to/crypto"
	"golang.org/x/crypto/nacl/secretbox"
)

// An encrypted record is
//
//	recordMagic || salt || block...
//
// where every block is up to blockSize bytes sealed with AES-256-GCM under a
// key derived from the secret key and the salt. Blocks authenticate their
// position (see blockAD), so a record that was cut short or reordered does not
// open.
//
// Random GCM nonces are only safe for about 2^32 blocks per key, too few for
// a log that lives as long as its secret key. The salt gives every process,
// and every maxBlocksPerKey blocks, a key of its own, while records that share
// a salt share one key derivation.
const (
	recordMagic     = "bus2"
	recordSaltSize  = 16
	recordHeader    = len(recordMagic) + recordSaltSize
	recordKeyInfo   = "ella.to/bus v2 record"
	maxBlocksPerKey = 1 << 24
)

// Records written up to v0.6.5 have no header: every block is a 24-byte nonce
// followed by a NaCl secretbox (XSalsa20-Poly1305) under the secret key.
const (
	legacyNonceSize = 24
	legacyOverhead  = legacyNonceSize + secretbox.Overhead
)

// Encryption encrypts the records of an events log. It is safe for concurrent
// use.
type Encryption struct {
	secretKey [32]byte
	blockSize int
	sealKey   atomic.Pointer[recordKey] // key of the records being written
	openKey   atomic.Pointer[recordKey] // key of the last record read
}

type recordKey struct {
	salt   [recordSaltSize]byte
	aead   cipher.AEAD  // kept because expanding an AES key costs more than sealing a small event
	blocks atomic.Int64 // blocks sealed with aead
}

func (e *Encryption) deriveKey(salt [recordSaltSize]byte) (*recordKey, error) {
	key, err := crypto.HKDF(e.secretKey[:], salt[:], recordKeyInfo, 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &recordKey{salt: salt, aead: aead}, nil
}

// blockAD appends the data authenticated with a block: its number in the
// record and whether it is the last one.
func blockAD(dst []byte, number int, last bool) []byte {
	v := uint64(number) << 1
	if last {
		v |= 1
	}
	return binary.BigEndian.AppendUint64(dst, v)
}

// keyForSealing returns a key that may seal the given number of blocks.
// Goroutines that replace a used up key at the same time may each get their
// own, which is fine: the salt in the record tells which one was used.
func (e *Encryption) keyForSealing(blocks int) (*recordKey, error) {
	if k := e.sealKey.Load(); k != nil && k.blocks.Add(int64(blocks)) <= maxBlocksPerKey {
		return k, nil
	}
	var salt [recordSaltSize]byte
	_, _ = rand.Read(salt[:]) // never fails
	k, err := e.deriveKey(salt)
	if err != nil {
		return nil, err
	}
	k.blocks.Store(int64(blocks))
	e.sealKey.Store(k)
	return k, nil
}

func (e *Encryption) keyForOpening(salt [recordSaltSize]byte) (*recordKey, error) {
	if k := e.openKey.Load(); k != nil && k.salt == salt {
		return k, nil
	}
	k, err := e.deriveKey(salt)
	if err != nil {
		return nil, err
	}
	e.openKey.Store(k)
	return k, nil
}

// Encode returns the encryption of everything in r, as EncodeRecord does.
func (e *Encryption) Encode(r io.Reader) (io.Reader, error) {
	return transformAll(r, e.EncodeRecord)
}

// Decode returns the decryption of everything in r, as DecodeRecord does.
func (e *Encryption) Decode(r io.Reader) (io.Reader, error) {
	return transformAll(r, e.DecodeRecord)
}

func transformAll(r io.Reader, fn func(dst, src []byte) ([]byte, error)) (io.Reader, error) {
	src, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	out, err := fn(nil, src)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(out), nil
}

// EncodeRecord appends the encryption of src to dst.
func (e *Encryption) EncodeRecord(dst, src []byte) ([]byte, error) {
	blocks := max(1, (len(src)+e.blockSize-1)/e.blockSize)
	k, err := e.keyForSealing(blocks)
	if err != nil {
		return nil, err
	}
	dst = slices.Grow(dst, recordHeader+len(src)+blocks*crypto.EncryptionOverhead)
	dst = append(dst, recordMagic...)
	dst = append(dst, k.salt[:]...)
	ad := make([]byte, 0, 8)
	for i := range blocks {
		n := min(e.blockSize, len(src))
		dst = k.aead.Seal(dst, nil, src[:n], blockAD(ad, i, i == blocks-1))
		src = src[n:]
	}
	return dst, nil
}

// DecodeRecord appends the decryption of src, produced by EncodeRecord or
// Encode of this or any earlier version, to dst.
func (e *Encryption) DecodeRecord(dst, src []byte) ([]byte, error) {
	if len(src) < recordHeader || string(src[:len(recordMagic)]) != recordMagic {
		return e.decodeLegacy(dst, src)
	}
	out, err := e.decodeBlocks(dst, src)
	if err != nil {
		// the random nonce of a legacy record can start with recordMagic too
		if legacy, lerr := e.decodeLegacy(dst, src); lerr == nil {
			return legacy, nil
		}
		return nil, err
	}
	return out, nil
}

func (e *Encryption) decodeBlocks(dst, src []byte) ([]byte, error) {
	k, err := e.keyForOpening([recordSaltSize]byte(src[len(recordMagic):recordHeader]))
	if err != nil {
		return nil, err
	}
	src = src[recordHeader:]
	dst = slices.Grow(dst, len(src))
	ad := make([]byte, 0, 8)
	for i := 0; ; i++ {
		n := min(e.blockSize+crypto.EncryptionOverhead, len(src))
		last := n == len(src)
		if dst, err = k.aead.Open(dst, nil, src[:n], blockAD(ad, i, last)); err != nil {
			return nil, crypto.ErrDecryptMsg
		}
		if last {
			return dst, nil
		}
		src = src[n:]
	}
}

func (e *Encryption) decodeLegacy(dst, src []byte) ([]byte, error) {
	dst = slices.Grow(dst, len(src))
	for block := range slices.Chunk(src, e.blockSize+legacyOverhead) {
		if len(block) < legacyOverhead {
			return nil, io.ErrUnexpectedEOF
		}
		var ok bool
		nonce := [legacyNonceSize]byte(block[:legacyNonceSize])
		if dst, ok = secretbox.Open(dst, block[legacyNonceSize:], &nonce, &e.secretKey); !ok {
			return nil, crypto.ErrDecryptMsg
		}
	}
	return dst, nil
}

// NewEncryption returns an Encryption that seals records in blocks of
// blockSize bytes, which must be positive.
func NewEncryption(secretKey string, blockSize int) *Encryption {
	return &Encryption{
		secretKey: sha256.Sum256([]byte(secretKey)),
		blockSize: blockSize,
	}
}
