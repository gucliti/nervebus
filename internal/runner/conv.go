package runner

// nonNegU64 converts a retry limit for comparison with server counters; a negative value
// becomes 0 instead of wrapping to a huge number.
func nonNegU64(n int) uint64 {
	if n < 0 {
		return 0
	}
	return uint64(n)
}
