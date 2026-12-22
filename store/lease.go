package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// Lease wraps ErrLease in the error that the key's present value causes.
var ErrLease = errors.New("the key holds another value than a lease")

// Lease gives a key's lease to an owner until now plus a duration, when the key is absent, its
// lease expired by now, or the owner holds it. Otherwise it returns the holder's expiry. The value
// under the key is the expiry in nanoseconds since the Unix epoch, 8 bytes, and then the owner.
func (transaction *Transaction) Lease(key, owner []byte, duration time.Duration, now time.Time) (expiry time.Time, taken bool, err error) {
	value, _, found, err := transaction.Get(key)
	if err != nil {
		return time.Time{}, false, err
	}
	if found {
		if len(value) < 8 {
			return time.Time{}, false, fmt.Errorf("the value of %q is %d bytes: %w", key, len(value), ErrLease)
		}
		if held := time.Unix(0, int64(binary.BigEndian.Uint64(value))); held.After(now) && !bytes.Equal(value[8:], owner) {
			return held, false, nil
		}
	}
	expiry = now.Add(duration)
	transaction.Put(key, append(binary.BigEndian.AppendUint64(nil, uint64(expiry.UnixNano())), owner...))
	return expiry, true, nil
}
