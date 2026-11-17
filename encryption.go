package bus

import (
	"crypto/sha256"
	"io"

	"ella.to/crypto"
)

type Encryption struct {
	secretKey [32]byte
	blockSize int
}

func (e *Encryption) Encode(r io.Reader) (io.Reader, error) {
	pr, pw := io.Pipe()

	go func() {
		_, err := crypto.EncryptStream(e.secretKey, e.blockSize, pw, r)
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		_ = pw.Close()
	}()

	return pr, nil
}

func (e *Encryption) Decode(r io.Reader) (io.Reader, error) {
	pr, pw := io.Pipe()

	go func() {
		_, err := crypto.DecryptStream(e.secretKey, e.blockSize, pw, r)
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		_ = pw.Close()
	}()

	return pr, nil
}

// EncodeRecord appends the encryption of src to dst. The output is identical
// to Encode: src is split into blockSize chunks, each sealed independently.
func (e *Encryption) EncodeRecord(dst, src []byte) ([]byte, error) {
	for len(src) > 0 {
		n := min(e.blockSize, len(src))
		block, err := crypto.Encrypt(e.secretKey, src[:n])
		if err != nil {
			return nil, err
		}
		dst = append(dst, block...)
		src = src[n:]
	}
	return dst, nil
}

// DecodeRecord appends the decryption of src, produced by EncodeRecord or
// Encode, to dst.
func (e *Encryption) DecodeRecord(dst, src []byte) ([]byte, error) {
	blockSize := e.blockSize + crypto.EncryptionOverhead
	for len(src) > 0 {
		n := min(blockSize, len(src))
		block, err := crypto.Decrypt(e.secretKey, src[:n])
		if err != nil {
			return nil, err
		}
		dst = append(dst, block...)
		src = src[n:]
	}
	return dst, nil
}

func NewEncryption(secretKey string, blockSize int) *Encryption {
	return &Encryption{
		secretKey: sha256.Sum256([]byte(secretKey)),
		blockSize: blockSize,
	}
}
