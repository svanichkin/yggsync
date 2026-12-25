package cases

import (
	"crypto/ed25519"
	"crypto/sha256"
	"math/rand/v2"

	"github.com/svanichkin/yggsync"
)

// keyOf is the key sourcetest.NodeIn gives a node of that name.
func keyOf(name string) ed25519.PrivateKey {
	seed := sha256.Sum256([]byte(name))
	return ed25519.NewKeyFromSeed(seed[:])
}

func addressOf(name string) string {
	return yggsync.AddressOf(keyOf(name).Public().(ed25519.PublicKey))
}

func random(n int) string {
	b := make([]byte, n)
	for r, i := rand.NewChaCha8([32]byte{1}), 0; i < n; i++ {
		b[i] = byte(r.Uint64())
	}
	return string(b)
}
